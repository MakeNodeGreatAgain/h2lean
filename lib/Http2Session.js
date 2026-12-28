'use strict';

// Http2Session: role-neutral helpers shared by both hand-written connection state machines. Free
// functions, constants and module-level result slots moved here from
// lib/server/Http2ServerSession.js (the client used to import them: code with no role in it); by
// analogy with lib/Http2Stream.js both sessions import here. Shared fields and methods live on this
// base; subclasses keep role state and order around super() so V8 shapes of items 41/42 stay
// intact. Here too: inbound delivery (parse loop, straddling frames, header assembly, DATA
// hand-over -- server preface, try/catch dispatch, header validation, PUSH_PROMISE are hooks),
// outbound writes (staging, pool take, commit, batch write, callback) and peer-SETTINGS skeleton
// (server END_STREAM markers, push requeue, close gate; client deferred bodies, ACK queue are
// hooks). Teardown, GOAWAY, flow-control credit, divergent purge/window-update stay in subclasses:
// server reads the preface, client writes it. Slots stay module-level, allocation-free: fill and
// consumption are synchronous on one thread, so one cell serves every session.

const { EventEmitter } = require('node:events');
const net = require('node:net');
const { latin1 } = require('./hpack');
const { pieceEquals, pieceSlice } = require('./pieces');
const { errorOf, validateTimeout } = require('./Http2Stream');
const { nullProto, SINGLE_VALUE_FIELDS, KSensitiveHeaders } = require('./headers');
const fastTick = require('./fast-tick');
const fastImmediate = require('./fast-immediate');
const { setFastTimeout, clearFastTimeout } = require('./fast-timer');
const FlatList = require('./flat-list');
const f = require('./frames');
const { preshapeEvents } = require('./utils');
const {
  HEADER_LEN, F_PADDED, F_PRIORITY, F_END_HEADERS, F_END_STREAM, F_ACK, DATA, HEADERS,
  RST_STREAM, PUSH_PROMISE, PING, SETTINGS, CONTINUATION, PROTOCOL_ERROR, FRAME_SIZE_ERROR,
  INTERNAL_ERROR
} = f;
const fh = f.fh;
const { readHeader, writeHeader } = f;

// Socket ownership mark, shared with the client (node: socket[kBoundSession] in the one
// Http2Session base constructor both kinds run through). A socket binds to exactly one session;
// performServerHandshake on an already-bound socket throws ERR_HTTP2_SOCKET_BOUND.
const kBoundSession = Symbol('h2lean.boundSession');
// node: internal/url getURLOrigin returns the serialised origin for an absolute URL, throws
// ERR_INVALID_URL otherwise. `new URL(...).origin` matches (measured: 'not a url', '/foo' throw
// ERR_INVALID_URL; a data: URL yields 'null').
function urlOrigin(input) {
  return new URL(input).origin;
}

// ORIGIN/ALTSVC error shape: ERR_HTTP2_* are TypeErrors; ERR_INVALID_ARG_TYPE and ERR_OUT_OF_RANGE
// keep their codes. The code is the observable; fixed-string messages match node.
function extError(code, msg) {
  const err = new TypeError(msg);
  err.code = code;
  return err;
}
// ERR_HTTP2_INVALID_SESSION: plain Error in node's internal/errors.js, not TypeError like the
// argument validators, so it needs its own constructor, not extError. Both halves throw this exact
// code and message.
function invalidSession() {
  const err = new Error('The session has been destroyed');
  err.code = 'ERR_HTTP2_INVALID_SESSION';
  return err;
}
// node's ERR_HTTP2_PING_CANCEL (internal/errors.js), plain Error: a ping whose pong never arrives
// is cancelled at session end, callback still called. Measured: destroy() with a ping outstanding
// leaves it unfired on the sync path and process.nextTick, fires with this error by setImmediate.
function pingCancelled() {
  const err = new Error('HTTP2 ping cancelled');
  err.code = 'ERR_HTTP2_PING_CANCEL';
  return err;
}
// Port of node's determineSpecificType (internal/errors.js). ERR_INVALID_ARG_TYPE says what the
// value IS, not `Received object`: `Received an instance of Array`, `Received type bigint (1n)`,
// `Received null`, `Received function namedFn`. Keep -0 distinct from 0 via reciprocal (String(-0)
// is '0'); a null-prototype object has no usable constructor name, so util.inspect at depth -1
// yields '[Object: null prototype] {}'.
const { inspect } = require('node:util');
function received(value) {
  if (value === null) {
    return 'null';
  }
  if (value === undefined) {
    return 'undefined';
  }
  switch (typeof value) {
    case 'bigint':
      return `type bigint (${value}n)`;
    case 'number':
      if (value === 0) {
        return 1 / value === -Infinity ? 'type number (-0)' : 'type number (0)';
      } else if (value !== value) {
        return 'type number (NaN)';
      } else if (value === Infinity) {
        return 'type number (Infinity)';
      } else if (value === -Infinity) {
        return 'type number (-Infinity)';
      }
      return `type number (${value})`;
    case 'boolean':
      return value ? 'type boolean (true)' : 'type boolean (false)';
    case 'symbol':
      return `type symbol (${String(value)})`;
    case 'function':
      return `function ${value.name}`;
    case 'string': {
      const cut = value.length > 28 ? `${value.slice(0, 25)}...` : value;
      return cut.includes("'") ? `type string (${inspect(cut)})` : `type string ('${cut}')`;
    }
    default: {
      const name = value.constructor?.name;
      if (typeof name === 'string' && name !== '') {
        return `an instance of ${name}`;
      }
      return `${inspect(value, { depth: -1 })}`;
    }
  }
}

// node's ERR_OUT_OF_RANGE received-value half (internal/errors.js): integers beyond 2**32 get '_'
// separators via addNumericalSeparator (ported literally, right-to-left, leading group short);
// everything else through util.inspect, which keeps -0 as '-0'. Measured: 2**32 prints undivided,
// 2**40 as 1_099_511_627_776.
function addNumericalSeparator(val) {
  let res = '';
  let i = val.length;
  const start = val[0] === '-' ? 1 : 0;
  for (; i >= start + 4; i -= 3) {
    res = `_${val.slice(i - 3, i)}${res}`;
  }
  return `${val.slice(0, i)}${res}`;
}

function outOfRangeValue(value) {
  if (Number.isInteger(value) && Math.abs(value) > 2 ** 32) {
    return addNumericalSeparator(String(value));
  }
  return inspect(value);
}
// node's ping prologue (internal/http2/core.js), node's order. Returns [payload, cb], not payload
// alone: ping(cb) moves cb to the callback slot; a payload-only reader would keep undefined and
// hand the pong to nothing. A function in the payload slot IS the callback. Only truthy payload
// checked: 0, '', null, false, NaN skipped -- `if (payload)`, not `!== undefined` (live node).
// isArrayBufferView refuses a string/bare ArrayBuffer that Buffer.from() accepts; a view must be
// byteLength 8, a short copy would send uninitialised pool bytes. Callback mandatory, unlike
// settings()'s `if (callback)`; ping(buf8) throws. ERR_HTTP2_PING_LENGTH is a RangeError,
// ERR_INVALID_ARG_TYPE a TypeError (internal/errors.js): not one extError constructor.
function checkPing(payload, cb) {
  if (typeof payload === 'function') {
    cb = payload;
    payload = undefined;
  }
  if (payload) {
    if (!ArrayBuffer.isView(payload)) {
      throw extError('ERR_INVALID_ARG_TYPE',
        'The "payload" argument must be an instance of Buffer, TypedArray, or DataView. '
        + `Received ${received(payload)}`);
    }
    if (payload.byteLength !== 8) {
      const err = new RangeError('HTTP2 ping payload must be 8 bytes');
      err.code = 'ERR_HTTP2_PING_LENGTH';
      throw err;
    }
  }
  if (typeof cb !== 'function') {
    throw extError('ERR_INVALID_ARG_TYPE',
      `The "callback" argument must be of type function. Received ${received(cb)}`);
  }
  return [payload, cb];
}
// validateSettings ranges (internal/http2/core.js): kMaxInt 2**32-1, kMaxInitialWindowSize 2**31-1,
// kMaxFrameSize 2**24-1, kMaxStreams 2**32-1. maxFrameSize alone has a non-zero floor: RFC 9113
// 6.5.2, SETTINGS_MAX_FRAME_SIZE 16384..16777215.
const SETTINGS_RANGE = {
  headerTableSize: [0, 0xffffffff],
  initialWindowSize: [0, 0x7fffffff],
  maxFrameSize: [16384, 0xffffff],
  maxConcurrentStreams: [0, 0xffffffff],
  maxHeaderListSize: [0, 0xffffffff],
  maxHeaderSize: [0, 0xffffffff]
};

// node caps customSettings and remoteCustomSettings at this many entries (internal/http2/ util.js
// MAX_ADDITIONAL_SETTINGS); the error is a plain Error, not TypeError (internal/ errors.js defines
// it with no base-class argument).
const MAX_ADDITIONAL_SETTINGS = 10;

function tooManyCustomSettings() {
  const err = new Error('Number of custom settings exceeds MAX_ADDITIONAL_SETTINGS');
  err.code = 'ERR_HTTP2_TOO_MANY_CUSTOM_SETTINGS';
  return err;
}

// node's settings-slot enum (internal/http2/util.js IDX_SETTINGS, 0..6), NOT wire-id order: an id
// below the flags slot folds into the NAMED setting at that enum index -- custom id 4
// (MAX_CONCURRENT_STREAMS) -> wire id 3, custom id 5 -> wire id 6. Measured: {5: 20000} puts
// 6=20000 on the wire; after ACK maxHeaderListSize 20000, no customSettings key in localSettings.
// Map is indexed by custom id, carries the setting plus wire id; ids >= 7 travel as-is.
const CUSTOM_FOLD = [
  ['headerTableSize', 1], // 0: enum HEADER_TABLE_SIZE
  ['enablePush', 2], // 1: enum ENABLE_PUSH
  ['initialWindowSize', 4], // 2: enum INITIAL_WINDOW_SIZE
  ['maxFrameSize', 5], // 3: enum MAX_FRAME_SIZE
  ['maxConcurrentStreams', 3], // 4: enum MAX_CONCURRENT_STREAMS
  ['maxHeaderListSize', 6], // 5: enum MAX_HEADER_LIST_SIZE
  ['enableConnectProtocol', 8] // 6: enum ENABLE_CONNECT_PROTOCOL
];

// ERR_HTTP2_INVALID_SETTING_VALUE has two constructors: core.js's assertWithinRange throws the
// RangeError variant, enablePush/enableConnectProtocol the plain TypeError one
// (internal/http2/util.js). Live node 26, both halves: {maxFrameSize: 1} is RangeError with .min
// 16384, .max 16777215; {enablePush: 1} is TypeError with .actual and no .min. Same message, naming
// only setting and value -- not ERR_OUT_OF_RANGE's, which quotes the range.
function invalidSetting(name, value, min, max) {
  const err = min === undefined
    ? new TypeError(`Invalid value for setting "${name}": ${value}`)
    : new RangeError(`Invalid value for setting "${name}": ${value}`);
  err.code = 'ERR_HTTP2_INVALID_SETTING_VALUE';
  err.actual = value;
  if (min !== undefined) {
    err.min = min;
    err.max = max;
  }
  return err;
}

// validateSettings customSettings block (core.js), BEFORE named ranges. assertIsObject(
// 'customSettings', 'Number'): capitalised type prints "must be an instance of Number" (lowercase
// 'Object' is "must be of type object"); count is Object.entries, own keys only. Each entry uses
// assertWithinRange on Number(key)/Number(value): NaN passes both (typeof 'number', comparisons
// false), refused by the packer instead. Out-of-range string id/value throws the same
// ERR_HTTP2_INVALID_SETTING_VALUE RangeError, named 'customSettings:id'/'customSettings:value'.
// Raw '5' passes, skipped by the packer.
function checkCustomSettings(customSettings) {
  if (customSettings === undefined) {
    return;
  }
  if (customSettings === null || typeof customSettings !== 'object' ||
      Array.isArray(customSettings)) {
    throw extError('ERR_INVALID_ARG_TYPE',
      'The "customSettings" argument must be an instance of Number. ' +
      `Received ${received(customSettings)}`);
  }
  const entries = Object.entries(customSettings);
  if (entries.length > MAX_ADDITIONAL_SETTINGS) {
    throw tooManyCustomSettings();
  }
  for (const [key, value] of entries) {
    const id = Number(key);
    if (id < 0 || id > 0xffff) {
      throw invalidSetting('customSettings:id', id, 0, 0xffff);
    }
    const v = Number(value);
    if (v < 0 || v > 0xffffffff) {
      throw invalidSetting('customSettings:value', v, 0, 0xffffffff);
    }
  }
}

// assertIsObject + validateSettings in node's order. undefined is legal (empty SETTINGS), but
// null, string, array are ERR_INVALID_ARG_TYPE; a Buffer passes and submits nothing (measured).
// customSettings checked before named ranges; unknown keys ignored, not refused. Non-integer in
// range passes (`< min || > max`, so 16384.5 and NaN legal; NaN comparisons false).
function checkSettings(settings) {
  if (settings === undefined) {
    return;
  }
  if (settings === null || typeof settings !== 'object' || Array.isArray(settings)) {
    throw extError('ERR_INVALID_ARG_TYPE',
      `The "settings" argument must be of type object. Received ${received(settings)}`);
  }
  checkCustomSettings(settings.customSettings);
  for (const name of Object.keys(SETTINGS_RANGE)) {
    const value = settings[name];
    if (value === undefined) {
      continue;
    }
    const [min, max] = SETTINGS_RANGE[name];
    if (typeof value !== 'number' || value < min || value > max) {
      throw invalidSetting(name, value, min, max);
    }
  }
  for (const name of ['enablePush', 'enableConnectProtocol']) {
    if (settings[name] !== undefined && typeof settings[name] !== 'boolean') {
      throw invalidSetting(name, settings[name]);
    }
  }
}

// Named half of a submission. updateSettingsBuffer writes a slot only for `typeof === 'number'`
// (or the two boolean flags) and resolves the maxHeaderSize alias first, warning when they
// differ. The alias wins; a set the call did not name leaves it alone -- the option bag never
// merges with the alias path's defaults, so default maxHeaderSize (65535 in node v26
// getDefaultSettings) cannot overwrite the caller's maxHeaderListSize initially (measured: 6=48
// from {maxHeaderListSize: 48}, 174-entry-octet block refused). `advertised` narrows to names
// asked for (an advertised number promises the peer); settings() submits whatever it names.
function submissionValues(settings, advertised) {
  const values = {};
  if (settings === undefined) {
    return values;
  }
  let listSize = settings.maxHeaderListSize;
  // Alias moves an application-NAMED maxHeaderSize only; a merged defaults bag (server.settings,
  // getDefaultSettings maxHeaderSize 65535 on node v26) would otherwise overwrite the caller's
  // maxHeaderListSize through it.
  if (typeof settings.maxHeaderSize === 'number' &&
      (advertised === undefined || advertised.has('maxHeaderSize'))) {
    if (settings.maxHeaderSize !== listSize) {
      process.emitWarning('settings.maxHeaderSize overwrite settings.maxHeaderListSize');
    }
    listSize = settings.maxHeaderSize;
  }
  for (const name of Object.keys(ID_BY_SETTING)) {
    if (advertised !== undefined && !advertised.has(name)) {
      continue;
    }
    const value = name === 'maxHeaderListSize' ? listSize : settings[name];
    if (value !== undefined) {
      values[name] = value;
    }
  }
  return values;
}

// One submission, node's updateSettingsBuffer + C++ Http2Settings::Init. `values` named,
// alias-resolved; `customSettings` raw. Id below the flags slot folds into the NAMED setting at its
// enum index (CUSTOM_FOLD) like node's switch; a named value in the same call overwrites the fold
// (customs first, named second). Non-integer id 0..6 is node's `default`: {customSettings: {'0.5':
// 1}} packs as wire id 0 -- fold only when CUSTOM_FOLD[id] exists. Ids >= 7 form the custom section
// in for-in order, each once: node's scan overwrites a repeated id in place, keeping the first
// position. Packer checks live here, not checkCustomSettings: node lets {customSettings: {0: 5}}
// through validateSettings (0 in range), refuses at build -- server dies at accept with the
// uncaught RangeError, connect() throws from setupHandle (measured). Non-number raw value passes
// (Number('5') in range), skipped by the `typeof val === 'number'` gate; numeric keys past
// MAX_ADDITIONAL_SETTINGS throw ERR_HTTP2_TOO_MANY_CUSTOM_SETTINGS via prototype keys only
// (validateSettings counts own keys). Returns { body, ackValues, rest, folded }: body, payload;
// ackValues, flat [name, value, ...] the ACK applies to localSettings (fold as getSettings reports
// -- `!!slot`, raw !== 0); rest, flat [id, value, ...] custom list; folded, slots whose final value
// came from a fold (a named value removes it), for getPackedSettings' nghttp2 validity test;
// sessions ignore it.
function buildSubmission(values, customSettings) {
  const slots = new Map(); // name -> [wireId, wireValue, ackValue]
  const customs = new Map(); // section id -> value, insertion order = for-in order
  const folded = new Map(); // slot name -> raw fold value still in effect
  if (customSettings !== undefined && typeof customSettings === 'object' &&
      !Array.isArray(customSettings)) {
    for (const key in customSettings) {
      const raw = customSettings[key];
      if (typeof raw !== 'number') {
        continue;
      }
      const id = Number(key);
      if (Number.isNaN(id) || id <= 0 || id > 0xffff) {
        throw invalidSetting('Range Error', id, 0, 0xffff);
      }
      if (Number.isNaN(raw) || raw <= 0 || raw > 0xffffffff) {
        throw invalidSetting('Range Error', raw, 0, 0xffffffff);
      }
      if (CUSTOM_FOLD[id] !== undefined) {
        const [name, wireId] = CUSTOM_FOLD[id];
        slots.set(name, [wireId, raw,
          name === 'enablePush' || name === 'enableConnectProtocol' ? raw !== 0 : raw, name]);
        folded.set(name, raw);
      } else {
        if (!customs.has(id) && customs.size >= MAX_ADDITIONAL_SETTINGS) {
          throw tooManyCustomSettings();
        }
        customs.set(id, raw);
      }
    }
  }
  for (const name of Object.keys(ID_BY_SETTING)) {
    const value = values[name];
    if (value === undefined) {
      continue;
    }
    const wire = typeof value === 'boolean' ? (value ? 1 : 0) : value;
    slots.set(name, [ID_BY_SETTING[name], wire, value, name]);
    folded.delete(name); // the named value overwrote the fold
  }
  const named = [...slots.values()].sort((a, b) => a[0] - b[0]);
  const body = Buffer.allocUnsafe((named.length + customs.size) * 6);
  const ackValues = [];
  let at = 0;
  for (const [wireId, wire, ack, name] of named) {
    body.writeUInt16BE(wireId, at);
    body.writeUInt32BE(wire >>> 0, at + 2);
    at += 6;
    ackValues.push(name, ack);
  }
  const rest = [];
  for (const [id, raw] of customs) {
    body.writeUInt16BE(id, at);
    body.writeUInt32BE(raw >>> 0, at + 2);
    at += 6;
    rest.push(id, raw);
  }
  return { body, ackValues, rest, folded };
}

// node's accumulated custom view: node_http2.cc UpdateLocalCustomSettings at Http2Settings::Send --
// wire id >= 7 joins a per-session list, a repeated id overwrites in place, past
// MAX_ADDITIONAL_SETTINGS a NEW id is dropped silently. addCustomSettingsToObj reads that list, so
// localSettings ACCUMULATES across calls while each frame carries only its own entries (measured:
// wire [1001=43] then [1002=44]; view {1001:43} then {1001:43,1002:44}; empty third call changed
// neither). Ascending by id (C++ std::map).
function accumulateCustom(rest, map) {
  for (let i = 0; i < rest.length; i += 2) {
    if (!map.has(rest[i]) && map.size >= MAX_ADDITIONAL_SETTINGS) {
      continue;
    }
    map.set(rest[i], rest[i + 1]);
  }
}

// The string-keyed view of one accumulated custom list, ascending by id the way
// addCustomSettingsToObj reads node's std::map back.
function customView(map) {
  const view = {};
  for (const id of [...map.keys()].sort((a, b) => a - b)) {
    view[id] = map.get(id);
  }
  return view;
}
// remoteCustomSettingsToBuffer (internal/http2/util.js) runs at setupHandle -- per connection on
// the server, at socket-connect on the client -- not option validation: ['x'] builds, the error
// lands in setup (live node client: 'error' with ERR_HTTP2_INVALID_SETTING_VALUE, no 'connect';
// server: throw escapes connectionListener, process dies -- node never catches it there). 0 is
// legal HERE (unlike a customSettings submission): this list only declares which ids the app
// wants to SEE; node's predicate refuses NaN and strings where it does.
function checkRemoteCustomEntries(list) {
  if (list === undefined) {
    return;
  }
  for (let i = 0; i < list.length; i++) {
    const id = list[i];
    if (!(typeof id === 'number' && id <= 0xffff && id >= 0)) {
      throw invalidSetting('Range Error', id, 0, 0xffff);
    }
  }
}
// Decode ALTSVC. Tolerant: node discards malformed ALTSVC and keeps the connection (measured: a
// 1-octet type-10 frame leaves node serving the next request), same for a length overrunning the
// frame. Returns null ("ignore") or {sid supplied by caller, origin, alt} as latin1 strings.
function parseAltSvc(buf, start, len) {
  if (len < 2) {
    return null;
  }
  const originLen = buf.readUInt16BE(start);
  if (2 + originLen > len) {
    return null;
  }
  const origin = latin1(buf, start + 2, start + 2 + originLen);
  const alt = latin1(buf, start + 2 + originLen, start + len);
  return { origin, alt };
}

// Decode a received ORIGIN payload into the array of origin strings, or null when the length
// prefixes do not tile the frame (malformed -> discard, never fatal, as node measured).
function parseOrigins(buf, start, len) {
  const origins = [];
  let off = 0;
  while (off + 2 <= len) {
    const olen = buf.readUInt16BE(start + off);
    off += 2;
    if (off + olen > len) {
      return null;
    }
    origins.push(latin1(buf, start + off, start + off + olen));
    off += olen;
  }
  return origins;
}
// Operating values when the application says nothing, from node's getDefaultSettings() so guard
// numbers match node's. NOT advertised by default: _advertised decides what enters a SETTINGS frame
// (an advertised value is a promise to the peer, not a local choice).
const OUR_DEFAULTS = { ...require('node:http2').getDefaultSettings() };

// What node has in effect before peer SETTINGS. Read live: doc/api/http2.md quotes different
// numbers for initialWindowSize and maxHeaderListSize than the running binary; peers observe the
// running values.
const PEER_DEFAULTS = {
  headerTableSize: 4096,
  enablePush: true,
  initialWindowSize: 65535,
  maxFrameSize: 16384,
  maxConcurrentStreams: 4294967295,
  maxHeaderListSize: 4294967295,
  maxHeaderSize: 4294967295,
  enableConnectProtocol: false
};

// SETTINGS ids from http2.constants.NGHTTP2_SETTINGS_*. Numbering NOT the usual name order: 3 is
// maxConcurrentStreams, 4 is initialWindowSize.
const SETTINGS_BY_ID = {
  1: 'headerTableSize',
  2: 'enablePush',
  3: 'maxConcurrentStreams',
  4: 'initialWindowSize',
  5: 'maxFrameSize',
  6: 'maxHeaderListSize',
  8: 'enableConnectProtocol'
};

const ID_BY_SETTING = Object.fromEntries(
  Object.entries(SETTINGS_BY_ID).map(([id, name]) => [name, Number(id)]));
const MAX_SHAPES = 128;

// Default outbound header-block bound: NGHTTP2_MAX_HEADERSLEN (nghttp2_frame.h), installed by
// nghttp2_session_new, overridable per session via `maxSendHeaderBlockLength`. nghttp2 compares an
// *estimate*, not the encoded length (lib/headers.js encodeAt), and refuses at prep time, after the
// JS call that submitted it returned.
const MAX_SEND_BLOCK = 65536;
// HEADERS carries a 5-octet priority spec in the estimate (session_estimate_headers_payload(...,
// NGHTTP2_PRIORITY_SPECLEN), nghttp2_session.c); PUSH_PROMISE passes 0. Measured v26.12.1 with
// {'test-trailer': 'X'.repeat(n)}: estimate 41+n; bound 200 serves n=159, refuses n=160; default
// serves n=65495, refuses n=65496.
const PRIORITY_SPECLEN = 5;

// node's strictSingleValueFields (validateSessionOptions, internal/http2/core.js): undefined is
// true, non-boolean is ERR_INVALID_ARG_TYPE at createServer/connect. Gates the strict single-value
// rule both ways: outbound blocks (lib/headers.js parse) and the client's request list
// (lib/client/Http2ClientSession.js). Inbound first-wins on a repeated field is NOT optional --
// node's toHeaderObject always reads that way (SINGLE_VALUE_FIELDS, lib/headers.js).
function strictSingleValueFields(opts) {
  const v = opts.strictSingleValueFields === undefined ? true : opts.strictSingleValueFields;
  if (typeof v !== 'boolean') {
    const err = new TypeError('The "options.strictSingleValueFields" property must be of '
      + `type boolean. Received ${received(v)}`);
    err.code = 'ERR_INVALID_ARG_TYPE';
    throw err;
  }
  return v;
}
// FNV-1a over header-block octets; Math.imul keeps the accumulator 32-bit. Whole and split hash
// walks, unsigned conversion in callers, shared sync cell: #95 in OPTIMIZATION.md.
const ONE_BLOCK = [null];
function hashBlock(buf) {
  ONE_BLOCK[0] = buf;
  return hashPieces(ONE_BLOCK, 0, buf.length);
}

// Verify a shape-cache hit against the block; manual compare up to 32 octets: #80 in
// OPTIMIZATION.md.
function sameBlock(a, b) {
  if (a.length !== b.length) {
    return false;
  }
  if (a.length > 32) {
    return a.equals(b);
  }
  for (let i = 0; i < a.length; i++) {
    if (a[i] !== b[i]) {
      return false;
    }
  }
  return true;
}

// Same hash over the views a split block arrived in (no buffer of its own); the cache key is the
// hash of the block's octets. Unsigned conversion in callers, as hashBlock notes.
function hashPieces(pieces, start, end) {
  let h = 0x811c9dc5;
  let off = 0;
  for (let i = 0; i < pieces.length; i++) {
    const p = pieces[i];
    const pend = off + p.length;
    if (pend > start && off < end) {
      const a = start > off ? start - off : 0;
      const b = end < pend ? end - off : p.length;
      for (let k = a; k < b; k++) {
        h = Math.imul(h ^ p[k], 0x01000193);
      }
    }
    off = pend;
    if (off >= end) {
      break;
    }
  }
  return h;
}

// Result slots of the sessions' shape-cache lookup, filled by decodeShape. Module-level,
// allocation-free: fill and consumption are synchronous on one thread, so one cell serves every
// session; both roles' _processBlock read it immediately after the call.
const BLOCK = { fields: null, fcount: 0, flags: null, hit: null, slot: 0 };

// node's proxySocketHandler (internal/http2/core.js): `session.socket` is a Proxy over the
// SESSION, not the socket: setTimeout/ref/unref/destroy re-bound to it; raw-socket mutations
// throw ERR_HTTP2_NO_SOCKET_MANIPULATION; the rest fall through to `_socket`, throwing
// ERR_HTTP2_SOCKET_UNBOUND after close drops it. Docs name only emit/end/pause/read/resume/ write
// as refused; the binary also refuses setEncoding/setKeepAlive/setNoDelay -- nine here.
const proxySocketHandler = {
  get(session, prop) {
    switch (prop) {
      case 'setTimeout':
      case 'ref':
      case 'unref':
      case 'destroy':
        return session[prop].bind(session);
      case 'emit':
      case 'end':
      case 'pause':
      case 'read':
      case 'resume':
      case 'write':
      case 'setEncoding':
      case 'setKeepAlive':
      case 'setNoDelay':
        throw errorOf('ERR_HTTP2_NO_SOCKET_MANIPULATION',
          'HTTP/2 sockets should not be directly manipulated (e.g. read and written)');
      default: {
        const socket = session._socket;
        if (socket === undefined || session._socketUnbound) {
          throw errorOf('ERR_HTTP2_SOCKET_UNBOUND',
            'The socket has been disconnected from the Http2Session');
        }
        const value = socket[prop];
        return typeof value === 'function' ? value.bind(socket) : value;
      }
    }
  },
  getPrototypeOf(session) {
    const socket = session._socket;
    if (socket === undefined || session._socketUnbound) {
      throw errorOf('ERR_HTTP2_SOCKET_UNBOUND',
        'The socket has been disconnected from the Http2Session');
    }
    return Reflect.getPrototypeOf(socket);
  },
  set(session, prop, value) {
    switch (prop) {
      case 'setTimeout':
      case 'ref':
      case 'unref':
      case 'destroy':
        session[prop] = value;
        return true;
      case 'emit':
      case 'end':
      case 'pause':
      case 'read':
      case 'resume':
      case 'write':
      case 'setEncoding':
      case 'setKeepAlive':
      case 'setNoDelay':
        throw errorOf('ERR_HTTP2_NO_SOCKET_MANIPULATION',
          'HTTP/2 sockets should not be directly manipulated (e.g. read and written)');
      default: {
        const socket = session._socket;
        if (socket === undefined || session._socketUnbound) {
          throw errorOf('ERR_HTTP2_SOCKET_UNBOUND',
            'The socket has been disconnected from the Http2Session');
        }
        socket[prop] = value;
        return true;
      }
    }
  }
};

// Max bytes queued for the socket while a write is outstanding. Absolute, not derived from the
// staging size (that would feed itself). Syscall/memory ceiling trade and the 16 MB/session
// blow-up without it: #34 in OPTIMIZATION.md.
const MAX_OUT_BATCH = 256 * 1024;

// Smallest payload queued by reference instead of copied into staging. Break-even 4 KB: #15 in
// OPTIMIZATION.md. One frame at the default maxFrameSize 16 384 is above it either way; a staged
// copy above the cutoff loses at every measured size (#97).
const BODY_MIN = 4096;

// First size of the staging buffer; doubled per frame that does not fit, so a batch of header
// blocks costs one allocation and one copy of each block.
const STAGE_MIN = 8192;

// Process-wide inbound decode scratch: one FlatList for every session in both state machines.
// Safe: fill and consumption are synchronous in one _processBlock, socket reads cannot reenter,
// and consumers outliving the call copy (shape cache a slice, raw list a slice, header object
// fresh strings). 64 items = 32 field lines, above every request; larger blocks grow once, end()
// schedules the end-of-turn shrink.
const FLAT = new FlatList(64);

// SETTINGS entries per frame. CVE-2020-11080: 2 400 entries (14 400 bytes; SETTINGS exempt from
// max frame size, see _allowFrame), every entry parsed. nghttp2 1.41 limited it; node measured 32
// accepted, 33 -> GOAWAY(ENHANCE_YOUR_CALM) with debug 'SETTINGS: too many setting entries'.
const MAX_SETTINGS_ENTRIES = 32;

// CONTINUATION frames per header block. CVE-2024-28182: unbounded CONTINUATIONs are unbounded
// work; nghttp2 kept decoding after a reset for HPACK sync. nghttp2 NGHTTP2_DEFAULT_MAX_
// CONTINUATIONS = 8 (lib/nghttp2_session.h, v1.70.0); node measured 8 served, 9 ->
// GOAWAY(INTERNAL_ERROR). 8 x 16 KB of headers at the default frame size.
const MAX_CONTINUATIONS = 8;

// node's outstanding-ping cap (initializeOptions, internal/http2/util.js); both state machines
// mirror it.
const DEFAULT_MAX_OUTSTANDING_PINGS = 10;

// Outbound-ACK flood guard (CVE-2019-9512/9514), on both roles. nghttp2 queues one PING or
// SETTINGS ACK per inbound frame and refuses the inbound frame that would raise the queue to
// NGHTTP2_DEFAULT_MAX_OBQ_FLOOD_ITEM (lib/nghttp2_session.c, nghttp2_session_add_ping /
// nghttp2_session_add_settings; the early inbound check is in session_on_frame_received).
// Live node 26: 999 ACKs in one read pass, the 1000th closes with GOAWAY(INTERNAL_ERROR),
// empty debug and ERR_HTTP2_ERROR "Flooding was detected ..." with errno -904
// (NGHTTP2_ERR_FLOODED, lib/includes/nghttp2/nghttp2.h) on server and client.
const MAX_OUTSTANDING_ACKS = 1000;
const NGHTTP2_ERR_FLOODED = -904;
const ACK_FLOOD_MSG = 'Flooding was detected in this HTTP/2 session, and it must be closed';

// Rapid-reset budget, one bucket per connection on BOTH roles: one token per inbound
// RST_STREAM, GOAWAY(INTERNAL_ERROR) when a reset arrives with nothing left. CVE-2023-44487
// ("HTTP/2 Rapid Reset") is open-and-reset in a loop: each stream costs an allocation and a
// teardown while the peer pays one 13-octet frame; the concurrency limit does not bind. The
// numbers are nghttp2's (v1.57.0 mitigation; lib/nghttp2_session.c v1.70.0
// session_update_stream_reset_ratelim(), NGHTTP2_DEFAULT_STREAM_RESET_BURST = 1000 and _RATE
// = 33 from lib/nghttp2_session.h): bucket starts full, gains 33 tokens per elapsed integer
// second (a burst inside one second does not refill), empty drain -> GOAWAY(INTERNAL_ERROR).
// Server: live node v26.15.0 serves 1000 resets and closes on the 1001st with
// GOAWAY(last=<highest stream received>, code=2). Client: node has NO inbound reset budget --
// measured 3000 RST_STREAM(CANCEL) in 16 ms with no GOAWAY, error or close -- so the client
// bucket is a deliberate divergence, not a copied node limit (DIVERGENCES.md 43, RFC 7540 6.4
// prescribes no reset rate; SECURITY.md lists it). Outbound resets this side sends are not
// charged: only frames arriving through _onRst are.
const RST_BURST = 1000;
const RST_RATE = 33; // tokens per second

// nghttp2's "glitch" bucket, on BOTH roles: frames RFC 9113 5.5 makes us discard must not be
// free. nghttp2 1.71's session_update_glitch_ratelim (lib/nghttp2_session.c) drains one token for
// each deprecated PRIORITY frame and each unknown extension type; the defaults are
// NGHTTP2_DEFAULT_GLITCH_BURST = 10000 and _RATE = 330 (lib/nghttp2_session.h:106-107), refilled
// per ELAPSED INTEGER SECOND (nghttp2_ratelim_update, nghttp2_time_now_sec returns uint64
// seconds). The empty drain terminates the session with ENHANCE_YOUR_CALM. Measured on live node
// v26.15.0 with tools/probe-glitch.js: the 10001st discarded frame inside one clock second draws
// GOAWAY(last=0, code=11) with empty debug, ERR_HTTP2_ERROR "Protocol error" (errno -505) and
// error->close on the session, while no local 'goaway' event is emitted (sending GOAWAY is not
// receipt). This is nghttp2 parity, not a new h2lean limit; the existing invalid-frame cap counts
// a different class (frames refused, not validly ignored).
const GLITCH_BURST = 10000;
const GLITCH_RATE = 330; // tokens per integer second

// Cap on the pool of completed staging buffers: what one session retains for reuse is bounded
// independently of how many batches it sends. Same number on both sides.
const MAX_STAGE_POOL = 32;

// Unbounded-work-per-peer limits (SECURITY §8B): node bounds each, h2lean must too, so a
// peer's budget against node is its budget here.
// Defaults are read off nghttp2 / node's util.js:
//   maxSessionInvalidFrames  — 1000 (kSessionMaxInvalidFrames, core.js:1155)
//   maxSessionRejectedStreams — 100 (kSessionMaxRejectedStreams, core.js:1161)
//   maxOutstandingPings      — 10 (initializeOptions, util.js)
//   maxOutstandingSettings   — 10 (nghttp2's pending-ACK budget; util.js clamps
//                             an explicit value to at least 1)
const DEFAULT_MAX_INVALID_FRAMES = 1000;

// nghttp2 refuses a SETTINGS submit at ten un-ACKed frames; node destroys the session (core.js
// submitSettings: false from handle.settings() -> destroy(ERR_HTTP2_MAX_PENDING_SETTINGS_ACK)).
// Live node 26 client, peer never ACKs: first SETTINGS + nine settings() calls go out (ten frames),
// the tenth submits nothing and destroys; the next throws ERR_HTTP2_INVALID_SESSION.
const DEFAULT_MAX_PENDING_SETTINGS_ACK = 10;
// node's initializeOptions clamps an explicit option to at least 1 (util.js:274-277).
const MIN_PENDING_SETTINGS_ACK = 1;

// RFC 7540 6.9.2 / 6.5.2: default stream flow-control window. Server writes SETTINGS before
// reading ours, so a stream is sized by OUR advertised value if landed, else this default; client
// cannot tell, so credit is planned against the smaller -- see _creditConnection().
const DEFAULT_WINDOW = 65535;

// maxSessionMemory is expressed in decimal megabytes by node's JS layer
// (util.js:279, MathMax(1, ...)) and multiplied by 1 000 000 by the C++ layer
// (node_http2.cc:210), whose default is 10 000 000 (node_http2.h:40). Shared by both
// roles: the server refuses a stream whose held bytes cross it, the client resets one
// whose unread response DATA does (Http2ClientSession._unreadBytes).
const DEFAULT_MAX_SESSION_MEMORY = 10 * 1000 * 1000;

// CVE-2019-9511 (GHSA-89fc-749h-w2fj): a peer that credits one octet at a time makes a large
// answer leave as 1-byte DATA frames, one wake and one flush each. Measured against live
// v26.15.0 node and h2lean: 100 WINDOW_UPDATE(+1) -> 101 DATA frames of one octet, no GOAWAY or
// RST on either stack; nghttp2's nghttp2_session_next_data_read is min(window, maxFrameSize)
// with no lower floor. RFC 9113 5.2.1/6.9 do not require a floor or a rate limit, so this is a
// deliberate divergence (DIVERGENCES.md 42). The wake step is HALF of the peer's
// SETTINGS_MAX_FRAME_SIZE (RFC 9113 5.2.1, 2^14 by default -> 8192): the same half-window step
// already used for connection credit, and two wakes then fill one largest legal DATA frame.
// Credit is still accounted octet by octet in _sendWin; only the wake is held back. A stream
// under the step is woken on the next expiry of lib/fast-timer.js's shared clock, so a peer
// that credits a few octets at a time cannot stall it forever.
const WAKE_LIVE_MS = 499; // the clock resolves in ~1 s (two 499 ms ticks)

// Invalid-frame budget death: node's OnInvalidFrame sets custom_recv_error_code_ =
// "ERR_HTTP2_TOO_MANY_INVALID_FRAMES" (node_http2.cc), message from internal/errors. Live node 26
// server: sessionError and the killing frame's stream error both carry it.
const TOO_MANY_INVALID_FRAMES = 'Too many invalid HTTP/2 frames';

// Tags the 9-octet head of an owned pair (body >= BODY_MIN, by reference): _frame tags its
// allocation so _purgeQueued can tell a pair head from a 9-octet staged chunk without guessing from
// length.
const kOwnedHead = Symbol('ownedHead');

// Walk a staged region into frames. All staged bytes -- _frame's copy path, in-place header
// blocks (_writeBlockAt on the server) -- are whole 9-octet-headed frames, so boundaries exist;
// the write path records none, the walk runs only on purge. A region that does not walk (only the
// client preface can land unframed; it leaves in its own write at _start) returns null and stays
// untouched -- old behaviour, never corruption. readHeader()'s FH_* slots are global and shared
// (another connection's readHeader would overwrite them), so the walk keeps locals. Flat
// quadruples, one [len, type, flags, sid] per frame.
function walkStagedFrames(buf, end, maxFrameSize) {
  const frames = [];
  let off = 0;
  while (off < end) {
    if (off + HEADER_LEN > end) {
      return null;
    }
    const len = (buf[off] << 16) | (buf[off + 1] << 8) | buf[off + 2];
    const type = buf[off + 3];
    if (len > maxFrameSize || type > CONTINUATION) {
      return null; // nothing this session stages is longer, or of a later type
    }
    frames.push(len, type, buf[off + 4], buf.readUInt32BE(off + 5) & 0x7fffffff);
    off += HEADER_LEN + len;
    if (off > end) {
      return null;
    }
  }
  return frames;
}

// Purgeable: a stream's DATA, header blocks, RST_STREAM, PUSH_PROMISE. Credit WINDOW_UPDATEs,
// SETTINGS, PING, GOAWAY are session-level and stay when the stream is gone. A CONTINUATION names
// its HEADERS' stream, so a per-frame decision cannot split a block (RFC 9113 4.3).
function purgeableType(type) {
  return type === DATA || type === HEADERS || type === CONTINUATION
    || type === RST_STREAM || type === PUSH_PROMISE;
}

// Decides each frame of a walked region: 1 drops it, 0 keeps it.
function purgePlan(frames, dead) {
  const n = frames.length >> 2;
  const plan = new Uint8Array(n);
  for (let i = 0; i < n; i++) {
    if (purgeableType(frames[(i << 2) + 1]) && dead.has(frames[(i << 2) + 3])) {
      plan[i] = 1;
    }
  }
  return plan;
}

class Http2Session extends EventEmitter {
  constructor(socket, options) {
    super();
    preshapeEvents(this);
    const opts = options || {};
    // Same ownership mark both sessions take (node's one Http2Session base constructor): a socket
    // bound to any session, client or server, cannot be bound again, so performServerHandshake on a
    // client's socket throws too.
    if (socket[kBoundSession] !== undefined) {
      const err = new Error('The socket is already bound to an Http2Session');
      err.code = 'ERR_HTTP2_SOCKET_BOUND';
      throw err;
    }
    socket[kBoundSession] = this;
    this._socket = socket;
    // Opt-in: read socket bytes into one slab, hand out borrowed views. null keeps node's stable
    // per-read buffers and the public "issued buffers stay valid" invariant (AGENTS.md 5). A Buffer
    // is the slab, resolved once by the front door; the same Buffer may serve several sessions
    // because parsing is synchronous in one read callback. Governs session-scoped borrows (split
    // HEADERS accumulation); the stream's borrowBuffers governs DATA delivery.
    this._ephemeralBuffers = Buffer.isBuffer(opts.ephemeralBuffers)
      ? opts.ephemeralBuffers : null;
    // One route for every deferred callback: node's tick queue (default) or lib/fast-tick.js's
    // shared pump (`batchNextTick: true`). Mixing routes inside one session reorders a pump
    // generation against native entries; streams and compat objects copy this reference (#47).
    this._tick = fastTick.resolve(opts);
    // The one routed immediate -- the deferred auto-close of an unread upload -- uses this route:
    // node's setImmediate by default, or lib/fast-immediate.js's pump (`batchImmediates: true`).
    // Independent of _tick; streams copy the reference so a generation never reorders against its
    // own native entry (#63).
    this._immediate = fastImmediate.resolve(opts);
    // The public `socket` accessor builds node's safe Proxy lazily and caches it here; close sets
    // it to undefined so `session.socket` reads gone afterwards, as node does.
    this._proxySocket = null;
    this.closed = false;
    this.destroyed = false;
    this.pendingSettingsAck = true;
    // node seeds originSet lazily from the TLS socket's servername/remoteAddress and adds received
    // ORIGIN frames (encrypted only). Starts undefined; getter builds on first read, as core.js
    // initOriginSet does.
    this._originSet = undefined;
    // paddingStrategy is per-session (internal/http2/util.js:259), every outbound HEADERS/DATA.
    // maxSessionMemory passes through either front door to C++, but a client's streams come from
    // request(): live node 26, 1 MB budget, 3000 unanswered requests, none refused, no session
    // error. Both roles now charge JS bytes actually held against it: the server bounds bodies
    // parked while the peer withholds credit (_unreadBytes there too), the client bounds
    // response DATA parked unread (Http2ClientSession._unreadBytes) as a backstop when an
    // operator advertises windows larger than this budget.
    this._padding = opts.paddingStrategy === f.PADDING_ALIGNED ? f.PADDING_ALIGNED
      : opts.paddingStrategy === f.PADDING_MAX ? f.PADDING_MAX : f.PADDING_NONE;
    // Custom entries this side SUBMITTED (accumulated for the view) and the declared/received pair
    // the peer's customs surface through (see _applySettings). Filled by the role-specific setup
    // path, where node's setupHandle runs.
    this._customEntries = new Map();
    this._remoteCustomIds = new Set(opts.remoteCustomSettings || []);
    this._remoteCustomValues = new Map();
    // SETTINGS submits awaiting ACK and their callbacks, oldest first. Public pendingSettingsAck
    // stays boolean; node's getter is `pendingAck > 0` (core.js), so the counter keeps it accurate
    // with more than one submit outstanding.
    this._settingsPending = 0;
    this._settingsAcks = [];
    // node's initializeOptions clamps an explicit maxOutstandingSettings to at least 1; the C++
    // SETTINGS submit returns false once that many frames await an ACK, and core.js turns the
    // refusal into this destroy.
    this._maxSettingsAck = typeof opts.maxOutstandingSettings === 'number'
      ? Math.max(MIN_PENDING_SETTINGS_ACK, opts.maxOutstandingSettings)
      : DEFAULT_MAX_PENDING_SETTINGS_ACK;
    this.remoteSettings = { ...PEER_DEFAULTS };
    // Outbound header-block bound: both front doors take node's option and coercion --
    // updateOptionsBuffer gates on `typeof === 'number'` alone, writes a Uint32 slot
    // (internal/http2/util.js:249), so a non-number is ignored and 200.9 behaves as 200.
    this._maxSendBlock = typeof opts.maxSendHeaderBlockLength === 'number'
      ? opts.maxSendHeaderBlockLength >>> 0 : MAX_SEND_BLOCK;
    // maxSessionInvalidFrames: one session-lifetime budget on both halves (node_http2.cc
    // invalid_frame_count_, default 1000). Server counts HTTP-messaging refusals, client counted
    // protocol frames; first limit+1 refused per stream, next closes the connection.
    this._maxInvalidFrames = typeof opts.maxSessionInvalidFrames === 'number'
      ? opts.maxSessionInvalidFrames : DEFAULT_MAX_INVALID_FRAMES;
    // Rapid-reset budget (RST_BURST/RST_RATE above): the budget is one peer's behaviour on
    // one connection. The second is fixed at construction so a catch-up grant can only ever
    // cover this connection's existence. Both roles get the same state; the fatal is a hook.
    this._rstTokens = RST_BURST;
    this._rstSec = (Date.now() / 1000) | 0;
    // Glitch bucket: same role-neutral state, same lazy second sampling as the reset budget.
    this._glitchTokens = GLITCH_BURST;
    this._glitchSec = (Date.now() / 1000) | 0;
    this._streams = new Map();
    this._blocks = new WeakMap();
    // One content-memo cell for unfrozen outbound header maps, shared by the
    // server block path (lib/headers.js) and client request path
    // (lib/client/Http2ClientSession.js). Fixed size, no per-request growth.
    this._memo = { src: null, keys: [], values: [], probeKeys: [], probeValues: [],
      parsed: null, bytes: null, epoch: -1, stamp: -2, status: 0, date: undefined,
      bound: 0, onceCount: -1, trailer: false, sendDate: false, info: false,
      request: false, strict: false, misses: 0, pending: false,
      hit: false, disabled: false };
    // node's strictSingleValueFields option (validateSessionOptions, default true,
    // internal/http2/core.js): gates the strict-single-value rule on the field list.
    this._strictSingle = strictSingleValueFields(opts);
    // Only an explicit boolean false relaxes the receive-side whitespace check; every other value
    // keeps it on (internal/http2/util.js option 12).
    this._strictWhitespace = opts.strictFieldWhitespaceValidation !== false;
    // h2lean-only option: fraction of the LIVE window that triggers an inbound credit
    // update (default 0.5 = node's half-window cadence, 1 = full-window updates).
    // Thresholds/caps are cached per level and recomputed only when a window changes;
    // the emission path reads plain numbers.
    this._creditMult = opts.creditUpdateThreshold === undefined
      ? 0.5 : opts.creditUpdateThreshold;
    // Send-side windows: our budget to write, governed by the peer's window. Both start at 65535
    // and move with the peer's SETTINGS delta and its WINDOW_UPDATEs.
    this._connSendWin = PEER_DEFAULTS.initialWindowSize;
    this._prevInitialWin = PEER_DEFAULTS.initialWindowSize;
    // Receive-side mirror: CONNECTION-window octets whose credit is not yet announced.
    // Released through the shared half-window cadence (#32); each role owns its
    // arrival/consumption accounting, write side (_windowUpdate) and stream debt
    // bookkeeping (_creditStream).
    this._connRecvUsed = 0;
    // Inbound parsing: frames read straight from the chunk node gave us; a straddling frame is kept
    // as the views it arrived in. Only the nine octets of a split frame header are copied, waiting
    // here until the header is complete.
    this._fragHdr = Buffer.allocUnsafe(HEADER_LEN);
    this._frag = 0; // bytes of a straddling frame
    this._fragTarget = null;
    // Straddling DATA is NOT assembled: each read's slice is delivered in that read's callback, no
    // piece array outlives it. Node does the same (payload cut in two: two chunks,
    // tools/probe-chunking.js). PADDED is the one case where views are not the payload: first octet
    // pad length, last padding (RFC 9113 6.1); region [1, len - pad), padding never reaches the app,
    // no copy. The header lives
    // HERE, not in frames.js's FH_TYPE/FH_FLAGS/FH_SID -- module slots shared by every session, and
    // a straddling frame is dispatched in a LATER _onData() call: another connection's readHeader()
    // replaces them, delivering a frame no one sent. Measured 8 sessions x 64 streams of 256 kB
    // (bench/micro/probe-client-framedrop.js): DATA as WINDOW_UPDATE/0, one 16 384-octet frame
    // missing per stream, HPACK COMPRESSION_ERROR, connection destroyed.
    this._fragType = 0;
    this._fragFlags = 0;
    this._fragSid = 0;
    // Straddling-payload state, reset by _startFragFrame: delivered range [from, to), credit
    // stream, whether pad-length is pending, HEADERS prefix copied, bounded control scratch.
    this._fragFrom = 0;
    this._fragTo = 0;
    this._fragStream = null;
    this._fragNeedPad = false;
    this._fragPrefixSeen = 0;
    this._fragCtrl = null;
    // CONTINUATION assembly: whole frames in one buffer (_hdr), split frames as views (_hdrPieces).
    // _hdr above STAGE_MIN returns to the pool one setImmediate after the block (#96), taken from
    // there first; _hdrShrinkQueued arms it, _finishHeaders re-arms.
    this._hdr = null;
    this._hdrPieces = null;
    this._hdrLen = 0;
    this._hdrShrinkQueued = false;
    this._hdrSid = -1;
    this._hdrFlags = 0; // the HEADERS frame's flags, surfaced on 'response'/'push'
    this._hdrCont = 0;
    // A HEADERS payload's first octets -- pad length and priority block -- are at most six; a
    // payload that arrived in pieces has no buffer to read them from, so they are copied into this
    // scratch.
    this._hdrPrefix = Buffer.allocUnsafe(6);
    // Length of the header block inside a HEADERS payload after the pad length and priority block
    // are taken off. Shared by the whole-frame and split paths.
    this._hdrFrag = 0;

    // Outbound: frames serialised into one staging buffer per batch, queued by reference only when
    // the payload beats the memcpy (BODY_MIN, #15); see _frame/_need/_commit/_writePending,
    // mirroring the other role's queue.
    this._outQ = [];
    this._stage = null;
    this._stageLen = 0; // bytes of _stage not yet queued
    this._stageCap = STAGE_MIN; // size of the next staging buffer
    // Ceiling of one staging batch (`maxOutBatch`, default MAX_OUT_BATCH). The ceiling bounds
    // outbound staging retained while a peer stops reading (SECURITY.md's MAX_OUT_BATCH row);
    // a larger batch trades more worst-case held bytes for fewer wakeups on very large bodies.
    // Floor 16384 -- one RFC 9113 §5.2.1 max frame -- so staging never degenerates below a
    // frame; values below the floor clamp to it. A frame larger than the ceiling still gets
    // its own buffer (_need doubles the pre-clamp cap); the ceiling only bounds batch growth.
    this._maxOutBatch = Number.isFinite(opts.maxOutBatch)
      ? Math.max(16384, Math.floor(opts.maxOutBatch)) : MAX_OUT_BATCH;
    this._reuseBuffers = opts.reuseBuffers !== false;
    // Pool per connection on the client (no server object), owned by the server on the other side;
    // performServerHandshake carries its own. #69 measures the memory it buys. `false` keeps
    // allocate-per-batch (`_pool === null`).
    this._pool = this._reuseBuffers
      ? (opts.stagingPool === undefined ? [] : opts.stagingPool) : null;
    // net/TLS copies (or encrypts) at flush, so its write callback is a real ownership boundary: a
    // completed stage can be written into again. A generic stream (stream.duplexPair, custom
    // createConnection, caller-wrapped accepted socket) can push that buffer to its peer and hold
    // it until the peer reads -- callback fires mid-parse and a reused stage rewrites promised
    // bytes. Measured on paused-duplexPair in test/server-handshake.test.js:
    // GOAWAY(COMPRESSION_ERROR). Those keep allocate-per-batch; TLSSocket is a net.Socket, so one
    // check covers both.
    this._canPool = this._pool !== null && socket instanceof net.Socket;
    // _pending collects the full stage buffers of a batch; _returning is the batch whose write
    // callback is still owed, so only one list is in flight at a time.
    this._pending = [];
    this._returning = null;
    this._outLen = 0; // bytes the socket has not been given
    this._writing = false; // one batch in flight per connection
    this._flushScheduled = false;
    this._open = true;
    // One entry per ping awaiting pong, oldest first: node answers from a queue, not by matching
    // octets (raw peer acking only the second of two pings -- the FIRST callback fires, with the
    // second ping's octets). Payload matching would hand octets to the wrong callback and, for two
    // identical payloads, lose one outright.
    this._pingQ = [];
    // Peer-work guard (SECURITY §8B): node caps unanswered pings at maxOutstandingPings (default
    // 10). Full queue is NOT an error: callback fires synchronously with ERR_HTTP2_PING_CANCEL,
    // ping() returns false, refused ping never reaches the wire (measured v26.12.1).
    this._maxPingQ = typeof opts.maxOutstandingPings === 'number'
      ? opts.maxOutstandingPings : DEFAULT_MAX_OUTSTANDING_PINGS;
    // PING/SETTINGS ACKs queued but not yet handed to the socket. _frame counts them in;
    // _takeWriteBatch clears them out with the batch, as nghttp2 decrements when it packs
    // each ACK for the write (session_send in lib/nghttp2_session.c). The inbound PING and
    // SETTINGS handlers refuse a frame that arrives with the queue full.
    this._outstandingAcks = 0;
    // Response/request header shapes seen before: the cached object for a block whose bytes we have
    // already decoded under this dynamic-table state.
    this._shapes = opts.shapeCache === false ? null : new Map();
    this._shapeEpoch = 0;
    this._shapeHits = 0;
    this._shapeMisses = 0;

    this._flushSoon = () => {
      this._flushScheduled = false;
      this._flush();
    };
    // one closure per session, so that handing the staged bytes to the socket costs no allocation
    // per write
    this._onWrittenCb = () => this._onWritten();
    // CVE-2019-9511: streams whose WINDOW_UPDATE was below the wake step. One set and one
    // timer per session, both lazy: neither exists until a small credit is actually parked.
    this._wakeDebtStreams = null;
    this._wakeTimer = null;
    this._flushSmallCreditsCB = () => this._flushSmallCredits();
  }

  // Join a submission's custom section into the accumulated view: node accumulates at submit
  // (node_http2.cc UpdateLocalCustomSettings), getSettings reads it back, so
  // localSettings.customSettings keeps every entry ever submitted (see accumulateCustom).
  _addCustomEntries(rest) {
    accumulateCustom(rest, this._customEntries);
    if (this._customEntries.size === 0) {
      delete this.localSettings.customSettings;
    } else {
      this.localSettings.customSettings = customView(this._customEntries);
    }
  }

  // No maxHeaderListSize test here though octets are counted: the limit is on the decoded header
  // LIST, applied in _processHeaders. Live node: over-limit in one HEADERS -> RST_STREAM(
  // ENHANCE_YOUR_CALM), connection stays up; a compressed-length check gave GOAWAY(PROTOCOL_ERROR).
  // Buffer bounded anyway: MAX_CONTINUATIONS frames of at most localSettings.maxFrameSize, 8 x 16
  // KiB. First buffer sized for the frame in hand (16 KiB HEADERS would discard the 8 KiB default);
  // STAGE_MIN is the staging floor, buffers below stay for life, above return to the pool after the
  // block (#96) and are taken from there first.
  _appendHdr(buf, start, len) {
    if (this._hdrPieces !== null) {
      // The block is already kept as the views it arrived in, and this frame's payload is a view of
      // the chunk it came in -- so it joins them.
      this._hdrPieces.push(buf.subarray(start, start + len));
      this._hdrLen += len;
      return;
    }
    if (this._hdr === null) {
      let cap = STAGE_MIN;
      while (cap < len) {
        cap *= 2;
      }
      this._hdr = this._takeHdr(cap);
    } else if (this._hdrLen + len > this._hdr.length) {
      let cap = this._hdr.length * 2;
      while (cap < this._hdrLen + len) {
        cap *= 2;
      }
      const bigger = Buffer.allocUnsafe(cap);
      f.copyInto(bigger, 0, this._hdr, 0, this._hdrLen);
      const old = this._hdr;
      this._hdr = bigger;
      // The displaced buffer is clean: no views into _hdr while a block is open (the pieces path
      // never grows it), octets already copied out. It serves as a stage or the next block's
      // buffer.
      if (this._pool !== null && this._pool.length < MAX_STAGE_POOL) {
        this._pool.push(old);
      }
    }
    f.copyInto(this._hdr, this._hdrLen, buf, start, start + len);
    this._hdrLen += len;
  }

  // Once one frame straddles a read, the block is the views it arrived in. Whole frames stay in one
  // buffer; the first split frame makes it the first view. No writes to it while the block is open;
  // decoded before the next starts.
  _appendHdrPieces(pieces, from, to) {
    if (this._hdrPieces === null) {
      this._hdrPieces = this._hdrLen === 0 ? [] : [this._hdr.subarray(0, this._hdrLen)];
    }
    const parts = pieceSlice(pieces, from, to);
    if (this._ephemeralBuffers !== null) {
      // A split block outlives its read; the next read on any connection overwrites the shared
      // slab. Copy into owned buffers before decoding. allocUnsafeSlow, not allocUnsafe: a pooled
      // backing store could be recycled while the header object still points into it.
      for (let i = 0; i < parts.length; i++) {
        const part = parts[i];
        const owned = Buffer.allocUnsafeSlow(part.length);
        part.copy(owned);
        this._hdrPieces.push(owned);
      }
    } else {
      for (let i = 0; i < parts.length; i++) {
        this._hdrPieces.push(parts[i]);
      }
    }
    this._hdrLen += to - from;
  }

  // Connection-window octets a dropped DATA frame was charged: the peer never accounts octets it
  // never receives; no refund leaks the window until the connection stalls. Only data octets were
  // charged (padding is added after the charge), so only they come back.
  _purgeRefund(len, flags, pad) {
    this._connSendWin += (flags & F_PADDED) !== 0 ? len - 1 - pad : len;
  }

  // Count an invalid peer frame. node's OnInvalidFrame (node_http2.cc) trips when the PRE-
  // increment count passes maxSessionInvalidFrames (`invalid_frame_count_++ > max_invalid_frames`):
  // default 1000, 1002nd closes, first 1001 refused per stream. True on the killing frame; caller
  // shapes its refusal, then closes.
  _recordInvalidFrame() {
    return this._invalidFrames++ > this._maxInvalidFrames;
  }

  // Both roles call this just before answering an inbound PING/SETTINGS. nghttp2 checks the
  // queue before adding the ACK, so the frame at the threshold is refused with no ACK and no
  // 'ping'/'remoteSettings' event. The fatal itself is a hook: server and client _fatal put
  // the message and the GOAWAY debug data in different argument positions.
  _ackFlooded() {
    if (this._outstandingAcks < MAX_OUTSTANDING_ACKS) {
      return false;
    }
    return this._fatalAckFlood();
  }
  _fatalAckFlood() {}

  // Charge one inbound RST_STREAM against this connection's rapid-reset budget; false means
  // the frame was fatal and the caller must stop. The refill clock is sampled only when the
  // bucket is empty: equivalent to refilling each second -- the balance only falls, and
  // min(burst, v+g1+g2) == min(burst, min(burst, v+g1)+g2) for non-negative gains (#20 in
  // OPTIMIZATION.md for Date.now()'s measured share). _fatal is the role hook: each
  // session sends its own GOAWAY and reports its own error shape.
  _chargeRst() {
    if (this._rstTokens === 0) {
      const d = ((Date.now() / 1000) | 0) - this._rstSec;
      if (d > 0) {
        this._rstSec += d; // never behind the sample we just took
        const gained = RST_RATE * d;
        this._rstTokens = gained > RST_BURST ? RST_BURST : gained;
      }
      if (this._rstTokens === 0) {
        // _fatal is the role hook: each session sends its own GOAWAY and error shape.
        this._fatal(INTERNAL_ERROR, 'RST_STREAM: too many resets in a short period');
        return false;
      }
    }
    this._rstTokens--;
    return true;
  }

  // Charge one validly discarded frame against the glitch budget. Same lazy refill as
  // _chargeRst: nghttp2 adds 330 tokens on each elapsed integer second, so waiting until the
  // bucket is empty gives the same balance with one Date.now() call on the rare path. False
  // means the drain failed and the role hook has already sent the fatal GOAWAY.
  _chargeGlitch() {
    if (this._glitchTokens === 0) {
      const d = ((Date.now() / 1000) | 0) - this._glitchSec;
      if (d > 0) {
        this._glitchSec += d;
        const gained = GLITCH_RATE * d;
        this._glitchTokens = gained > GLITCH_BURST ? GLITCH_BURST : gained;
      }
      if (this._glitchTokens === 0) {
        return this._fatalGlitch();
      }
    }
    this._glitchTokens--;
    return true;
  }
  // The fatal's argument order differs between the two sessions, so each supplies its own.
  _fatalGlitch() {
    return false;
  }

  // A fatal from nghttp2's session_mem_recv drops what the read staged: node's wire at the
  // flood boundary is SETTINGS + GOAWAY, with none of the thousand ACKs (nor the preface's
  // SETTINGS ACK) in between. Only the fatal's own GOAWAY is written after this.
  _discardFloodOutput() {
    this._outQ = [];
    this._stage = null;
    this._stageLen = 0;
    this._pending = [];
    this._returning = null;
    this._outLen = 0;
    this._outstandingAcks = 0;
  }

  // Frames produced outside a read batch (from 'open', an 'end' callback or after an await) would
  // sit until the next frame. Node drains the tick queue before microtasks; one microtask per batch
  // coalesces everything from the same turn into one write.
  _schedule() {
    if (this._flushScheduled) {
      return;
    }
    this._flushScheduled = true;
    queueMicrotask(this._flushSoon);
  }

  // ---- outbound write path ---------------------------------------------------
  // By reference or copy; the difference is ownership. `owned`: a buffer this session allocated
  // (SETTINGS, RST_STREAM, GOAWAY, PING) or a view the app handed to stream.write()/end(), which
  // it may not mutate before the bytes are on the wire (node:http2's guarantee); bodies >=
  // BODY_MIN never copied. Everything else copies into staging -- a view of memory the next call
  // rewrites (HPACK scratch). Only DATA and HEADERS carry padding (RFC 9113 6.1/6.2): PADDED
  // and a pad-length octet only when the peer's max frame size made it grow.
  _frame(type, flags, sid, payload, owned) {
    if ((type === PING || type === SETTINGS) && (flags & F_ACK)) {
      this._outstandingAcks++;
    }
    const bodyLen = payload === null || payload === undefined ? 0 : payload.length;
    let len = bodyLen;
    let pad = 0;
    let padded = false;
    if (this._padding !== f.PADDING_NONE && (type === DATA || type === HEADERS)) {
      const total = f.padTotal(len, this._padding, this.remoteSettings.maxFrameSize);
      if (total > len) {
        pad = total - len - 1;
        padded = true;
        flags |= f.F_PADDED;
        len = total;
      }
    }
    if (owned && bodyLen >= BODY_MIN) {
      this._commit(); // what is staged was produced earlier, so it
      // has to go out first
      const head = Buffer.allocUnsafe(HEADER_LEN);
      writeHeader(head, 0, len, type, flags, sid);
      head[kOwnedHead] = true; // _purgeQueued: the buffer behind this is the body
      let body = payload;
      if (padded) {
        // A padded payload cannot travel by reference: pad-length octet in front, zero tail
        // written. This buffer is ours, so it may still enter _outQ as an owned view.
        body = Buffer.allocUnsafe(len);
        body[0] = pad;
        if (bodyLen) {
          f.copyInto(body, 1, payload, 0, bodyLen);
        }
        body.fill(0, 1 + bodyLen, len);
      }
      this._outQ.push(head, body);
      if (type === DATA && (flags & F_END_STREAM)) {
        this._stagedEndStream(sid, head, this._outQ.length - 2);
      }
    } else {
      this._need(HEADER_LEN + len);
      const off = this._stageLen;
      writeHeader(this._stage, off, len, type, flags, sid);
      if (padded) {
        this._stage[off + HEADER_LEN] = pad;
        if (bodyLen) {
          f.copyInto(this._stage, off + HEADER_LEN + 1, payload, 0, bodyLen);
        }
        this._stage.fill(0, off + HEADER_LEN + 1 + bodyLen, off + HEADER_LEN + len);
      } else if (bodyLen) {
        f.copyInto(this._stage, off + HEADER_LEN, payload, 0, bodyLen);
      }
      this._stageLen = off + HEADER_LEN + len;
      if (type === DATA && (flags & F_END_STREAM)) {
        this._stagedEndStreamStaged(sid, off, HEADER_LEN + len);
      }
    }
    this._outLen += HEADER_LEN + len;
    if (!this._inBatch) {
      this._schedule();
    }
  }
  // Only the server cuts a queued END_STREAM DATA frame back out for a push. The hooks are
  // prototype methods with no per-frame objects on this side of the write path.
  _stagedEndStream() {}
  _stagedEndStreamStaged() {}

  // Room for n more bytes in staging, committing if full. A buffer in _outQ is never written again
  // -- bytes may already be on their way (what copyWithin compaction danced around) -- so a full
  // buffer is handed over and a fresh one started: one allocation per batch, not frame.
  _need(n) {
    if (this._stage !== null && this._stageLen + n <= this._stage.length) {
      return;
    }
    this._commit();
    let cap = this._stageCap;
    while (cap < n) {
      cap *= 2;
    }
    this._stageCap = Math.min(cap, this._maxOutBatch);
    // Best fit, by scan not pop-and-discard: the smallest fitting buffer serves the batch, leaving
    // larger ones for larger needs -- the header assembly buffer takes the largest (_takeHdr).
    // Nothing leaves the pool unless taken (#96).
    const pool = this._canPool ? this._pool : null;
    this._stage = this._takeFromPool(pool, cap, false);
  }

  // Pool scan shared with input assembly: best fit for `cap`, else allocate. _need takes the
  // smallest fit, _takeHdr the largest (a block's final size is unknown). `pool` is gated: only
  // write-side buffers can carry socket claims, what _canPool checks.
  _takeFromPool(pool, cap, largest) {
    if (pool !== null) {
      let best = -1;
      for (let i = pool.length - 1; i >= 0; i--) {
        const b = pool[i];
        if (b.length >= cap && (best === -1 ||
            (largest ? b.length > pool[best].length : b.length < pool[best].length))) {
          best = i;
        }
      }
      if (best !== -1) {
        return pool.splice(best, 1)[0];
      }
    }
    return Buffer.allocUnsafe(cap);
  }

  // The live stage is compacted in place by the caller's purge; stage-form END_STREAM markers point
  // into it and have to be turned into buffer-relative ones before the chunk leaves (server only).
  _commit() {
    if (this._stageLen === 0) {
      return;
    }
    const chunk = this._stage.subarray(0, this._stageLen);
    this._stagedCommitted(chunk);
    this._outQ.push(chunk);
    this._pending.push(this._stage); // keep the whole buffer, for reuse after the write
    this._stage = null; // the queued bytes are not ours to write
    this._stageLen = 0;
  }
  _stagedCommitted() {}

  // Leaving a batch: later frames are outside a socket read and schedule their own write. Client
  // releases bodies framed in this turn before the boundary; node submits every HEADERS from a run
  // of request() calls before pumping body DATA (end()/write()/end('x'): HEADERS 1, HEADERS 3, then
  // DATA 1). Releasing from _afterRequestHeaders put DATA 1 between them and changed which streams
  // a peer with SETTINGS_MAX_CONCURRENT_STREAMS=1 accepts.
  _flush() {
    this._flushBodies();
    this._inBatch = false;
    this._writePending();
  }
  _flushBodies() {}

  // Commit and hand over one batch's frames and staging buffers. Guards differ -- client waits for
  // its preface, server clears push markers and requeues cut END_STREAM frames -- but the ownership
  // boundary is one: buffers handed to the socket belong to it until the callback.
  _takeWriteBatch() {
    this._commit();
    // Every ACK counted so far is in this batch and leaves with it: nothing purgeable is
    // an ACK (purgeableType), and no second batch is taken while one is in flight.
    this._outstandingAcks = 0;
    const batch = this._outQ;
    this._outQ = [];
    const buffers = this._pending;
    this._pending = [];
    this._returning = buffers;
    return batch;
  }

  // One write per batch, corked when more than one chunk: both transports implement _writev,
  // keeping a HEADERS + DATA + WINDOW_UPDATE batch in one TCP segment though frames were never
  // concatenated. One callback on the last chunk suffices; writes complete in order.
  _writeBatch(batch) {
    const s = this._socket;
    if (batch.length === 1) {
      // Common case: all in one staging buffer, nothing to coalesce; corking would only add a round
      // trip through the stream's own buffer (#16 in OPTIMIZATION.md).
      s.write(batch[0], this._onWrittenCb);
    } else {
      s.cork();
      for (let i = 0; i < batch.length - 1; i++) {
        s.write(batch[i]);
      }
      s.write(batch[batch.length - 1], this._onWrittenCb);
      s.uncork();
    }
  }

  _onWritten() {
    this._writing = false;
    // Callback is the ownership boundary: the batch's buffers are no longer the socket's, so _need
    // can write into one again. Cap what we keep: a quiet connection cannot grow the pool without
    // bound.
    const done = this._returning;
    this._returning = null;
    if (done !== null && this._canPool) {
      for (const b of done) {
        if (this._pool.length >= MAX_STAGE_POOL) {
          break;
        }
        this._pool.push(b);
      }
    }
    // Dropping the batch is the whole release: frames were never assembled into anything shared, so
    // no tail to move down and nothing to reset.
    this._beforeWriteAgain();
    this._writePending();
    this._afterWriteDrained();
  }
  // Server-only release of the in-flight marker and of streams stalled for queue room; it has to
  // precede the next write, which can fill both again.
  _beforeWriteAgain() {}
  // The graceful-close gate counts bytes not yet on the wire, so whichever half deferred a close
  // while the last write was in flight re-checks it here (one shot, not per write).
  _afterWriteDrained() {}

  _sendSettings() {
    // Built in the role-specific setup path where node's setupHandle runs settings(): advertised
    // named values, folded customs, custom section. First SETTINGS takes a pending-ACK slot on both
    // halves, as in nghttp2; ACK emits 'localSettings', answers no application callback.
    this._frame(SETTINGS, 0, 0, this._initialSettings, true);
    this._settingsPending++;
    this.pendingSettingsAck = true;
    // Client queues the ACK with fold-converted named values applied at ACK; server applies at
    // submit and flushes at once. The two field writes above have no observable order -- neither
    // calls out -- so one order serves both.
    this._settingsSentTail();
  }
  _settingsSentTail() {}

  // RFC 9113 6.5.2: peer sends up to OUR SETTINGS_MAX_FRAME_SIZE; longer payload has no bounded
  // home -> connection error FRAME_SIZE_ERROR, the rule applied to us too. SETTINGS and PING
  // exempt: not frame-size governed (SETTINGS bounded by entry count in _applySettings); fatal
  // debug data and code role-specific. Client enforces NO first-frame-is-SETTINGS rule: protocol
  // strictness, not a fast path, needs its own node comparison.
  _allowFrame(type, len, flags) {
    if (!this._firstFrameCheck(type, flags)) {
      return false;
    }
    if (type !== PING && type !== SETTINGS && len > this.localSettings.maxFrameSize) {
      this._frameTooLarge();
      return false;
    }
    return true;
  }
  _firstFrameCheck() {
    return true;
  }
  _frameTooLarge() {}

  _applySettings(buf, start, len) {
    if (len % 6 !== 0) {
      this._fatal(FRAME_SIZE_ERROR, 'SETTINGS payload size'); return;
    }
    if (!this._checkSettingsCount(len)) {
      return;
    }
    const seen = this.remoteSettings;
    for (let i = 0; i + 6 <= len; i += 6) {
      const id = buf.readUInt16BE(start + i);
      const value = buf.readUInt32BE(start + i + 2);
      // A declared id is remembered and reported via remoteSettings.customSettings (node's
      // HandleSettingsFrame, list from remoteCustomSettingsToBuffer at setupHandle). Id 8
      // double-reports: enableConnectProtocol AND customSettings {"8": value} (live node client [7,
      // 8, 1001]). Undeclared ids surface nowhere.
      if (id >= 7 && this._remoteCustomIds.has(id)) {
        this._remoteCustomValues.set(id, value);
      }
      const name = SETTINGS_BY_ID[id];
      if (name === undefined) {
        continue; // unknown settings are ignored
      }
      if (!this._validatePeerSetting(id, value, seen)) {
        return;
      }
      // Booleans land in remoteSettings as booleans, as node's getSettings does (`enablePush:
      // !!slot`, `enableConnectProtocol: !!slot`, internal/http2/util.js); wire is uint32, raw 0/1
      // diverged. Upstream push-disabled test reads `settings.enablePush === false`.
      if (id === 0x2 || id === 0x8) {
        seen[name] = value !== 0;
      } else {
        seen[name] = value;
      }
    }
    // getSettings' mirror: maxHeaderSize always reports maxHeaderListSize, whether or not the frame
    // carried id 6 (a peer's id 6 moves both keys on a live node).
    seen.maxHeaderSize = seen.maxHeaderListSize;
    if (this._remoteCustomValues.size !== 0) {
      this.remoteSettings.customSettings = customView(this._remoteCustomValues);
    }
    // RFC 9113 6.9.2: a new INITIAL_WINDOW_SIZE shifts every open stream window by the same delta,
    // legitimately negative. Client restarts streams stalled for lack of room in the same pass;
    // server just moves the numbers.
    const delta = seen.initialWindowSize - this._prevInitialWin;
    if (delta !== 0) {
      this._prevInitialWin = seen.initialWindowSize;
      for (const s of this._streams.values()) {
        s._sendWin += delta;
        this._afterWindowDelta(s);
      }
    }
    // Only the encoder's table is bounded by the peer. Our decoder keeps the size WE advertised;
    // the peer changes it via a size update checked by Decoder.setMaxSize -- resizing here evicted
    // entries a peer with a small table had legitimately indexed for us.
    this._encoder.setPeerTableSize(seen.headerTableSize);
    this._afterSettings();
  }
  // The entry cap and the setting-value rules differ by role (error codes, debug data, and the
  // client's deferred CONNECT-protocol fatal). Both hooks return false to stop applying the frame
  // after their own fatal.
  _checkSettingsCount() {
    return true;
  }
  _validatePeerSetting() {
    return true;
  }
  _afterWindowDelta() {}
  _afterSettings() {}

  // ---- inbound flow-control credit, shared algorithm -----------------------------------
  // RFC 9113 5.2.2/6.9: credit is consumed-driven, so one unread stream stalls its peer
  // rather than the whole connection. The connection's share is accrued on arrival (client)
  // or on consumption (server) and released in half-window steps (#32); stream credit
  // leaves only as the app takes bytes. Teardown returns the connection share of unread
  // bytes but NEVER stream credit (_abandon on the server, _removeDebt on the client).
  //
  // Recompute both levels' cached credit threshold and increment cap after any window
  // change (options start, settings ACK, setLocalWindowSize). floor/ceil of liveWindow *
  // _creditMult: at the default 0.5 and 65535 that is 32767/32768 -- nghttp2's
  // nghttp2_should_send_window_update / session_update_consumed_size pair cadence
  // (tools/probe-flow-cadence.js, tools/probe-flow-client-shapes.js,
  // tools/probe-conn-credit.js). At 1 both are the live window: full-window updates.
  _resetCreditSteps() {
    const t = this._creditMult;
    const conn = this._creditStep();
    this._connCreditThreshold = Math.floor(conn * t);
    this._connCreditCap = Math.ceil(conn * t);
    const stream = this.localSettings.initialWindowSize;
    this._streamCreditThreshold = Math.floor(stream * t);
    this._streamCreditCap = Math.ceil(stream * t);
  }
  // ONE explicit cadence hook for both roles and both levels (connection and stream):
  // given `accrued` credit and the cached `threshold`/`cap` of that level, return the
  // increment to announce, or 0 if not due. Callers clear ONLY the emitted increment and
  // carry the rest. A batched pass (one read carrying several frames) emits at most `cap`;
  // a pass covering one consumption frame (`unbatched`) sees the whole amount consumed at
  // the crossing, as nghttp2 does, and needs no split.
  _creditGrant(accrued, threshold, cap, unbatched) {
    if (accrued < threshold) {
      return 0;
    }
    return unbatched ? accrued : Math.min(accrued, cap);
  }

  // Consumption point for a live stream (client _onBytesConsumed, server 'data' emit):
  // debit the inbound window and accrue the stream's unannounced credit. The connection
  // share is accrued on arrival (client) or on consumption (server) in _creditStream,
  // which owns the role's debt bookkeeping (#19: visit only streams that consumed
  // credit, never scan _streams). Outside a read batch there is no _endBatch, so run
  // the role's credit pass in the same turn.
  _consume(stream, n) {
    stream._recvUsed -= n;
    stream._unannounced += n;
    this._creditStream(stream, n);
    if (!this._inBatch) {
      this._creditPass();
    }
  }
  _creditStream(_stream, _n) {}
  _creditPass() {
    this._creditConnection();
  }

  // Connection-level credit, coalesced into one WINDOW_UPDATE(0). Not every consumed
  // octet earns a frame: WINDOW_UPDATE signals space, not an accounting entry, and nghttp2
  // lets the connection window run down first. On h2spec http2/6.1 (four octets discarded
  // on a closed stream) per-batch flushing put WINDOW_UPDATE(sid 0) before the awaited
  // frame; node sent nothing. Live 640 KiB upload (tools/probe-conn-credit.js): node
  // releases in 32768-octet steps -- half the 65535 advertised -- and half-window steps
  // give h2lean the same cadence and throughput. The step follows the effective CONNECTION
  // window, not per-stream SETTINGS (option 1048576: node grants 524288 at a time after
  // the start increase). A peer still sending is credited before it runs out, so the
  // anti-deadlock rule holds; below the threshold bytes stay owed to the next batch. The
  // client's extra due condition guards against deadlock when growing _connRecvWin; only
  // the server moves its window state on a release.
  _creditConnection() {
    const win = this._creditStep();
    const half = win >> 1;
    for (;;) {
      const used = this._connRecvUsed;
      const inc = this._creditGrant(used, this._connCreditThreshold, this._connCreditCap);
      if (inc === 0) {
        if (!this._creditConnectionDue(used, half)) {
          return;
        }
        // Anti-deadlock release on a raised connection window, with no crossing.
        this._connRecvUsed = 0;
        this._creditConnectionAnnounced(used);
        this._windowUpdate(0, used);
        return;
      }
      this._connRecvUsed = used - inc;
      this._creditConnectionAnnounced(inc);
      this._windowUpdate(0, inc);
    }
  }
  _creditStep() {
    return DEFAULT_WINDOW;
  }
  _creditConnectionDue(_used, _half) {
    return false;
  }
  _creditConnectionAnnounced(_inc) {}

  // ---- CVE-2019-9511: sub-frame WINDOW_UPDATE credit does not wake a stream -------------
  // Called by both roles AFTER the increment has been added to stream._sendWin, so the byte
  // accounting and the window checks stay where they were; only _release (server answers) and
  // _pump (client request bodies) are held back. See the constant above for the measurement
  // and the reason this differs from node.
  _creditWake(stream, inc) {
    const debt = (stream._wakeDebt || 0) + inc;
    if (debt >= Math.max(1, this.remoteSettings.maxFrameSize >> 1)
        || (inc > 0 && this._wakeSmallTail(stream))) {
      stream._wakeDebt = 0;
      if (this._wakeDebtStreams !== null) {
        this._wakeDebtStreams.delete(stream);
      }
      this._wakeByCredit(stream);
      return;
    }
    stream._wakeDebt = debt;
    if (this._wakeDebtStreams === null) {
      this._wakeDebtStreams = new Set();
    }
    this._wakeDebtStreams.add(stream);
    if (this._wakeTimer === null) {
      // One shared clock for every session: a peer opening many streams cannot make us
      // hold one libuv timer each.
      this._wakeTimer = setFastTimeout(this._flushSmallCreditsCB, WAKE_LIVE_MS);
    }
  }

  // The liveness half of the guard: an amount too small to wake on its own still goes out
  // on the shared clock, so a client with a genuinely small window makes progress instead of
  // waiting for a DATA frame that never comes. Dead streams are only pruned here; they are
  // bounded by the streams already holding a parked body.
  _flushSmallCredits() {
    this._wakeTimer = null;
    const pending = this._wakeDebtStreams;
    if (pending === null) {
      return;
    }
    if (!this._open || this.destroyed || this._socket.destroyed) {
      // The peer closed between the credit and the clock's expiry: dropping the
      // debt is fine, writing a parked answer to a dead socket is not.
      pending.clear();
      return;
    }
    for (const stream of pending) {
      stream._wakeDebt = 0;
      if (this._liveWake(stream)) {
        this._wakeByCredit(stream);
      }
    }
    pending.clear();
  }

  // Teardown or a wake from another path (connection credit, write callback) drops the debt:
  // it is an accumulator for the wake decision, never an octet count used for sending.
  _clearWakeTimer() {
    if (this._wakeTimer !== null) {
      clearFastTimeout(this._wakeTimer);
      this._wakeTimer = null;
    }
    if (this._wakeDebtStreams !== null) {
      for (const stream of this._wakeDebtStreams) {
        stream._wakeDebt = 0;
      }
      this._wakeDebtStreams.clear();
    }
  }

  // A stream with no more than one half-frame of answer left is cheap to finish: waking
  // it on a tiny credit costs at most one more frame, and a peer cannot keep holding a
  // large body in front of us to get the same cheap wake. This is what keeps a small,
  // honest window (the upstream 16/255/256-octet cases) from waiting for the clock.
  _wakeSmallTail(_stream) {
    return false;
  }

  // Role hooks: server _release / client _pump, with the parked-body check each one needs.
  _wakeByCredit(_stream) {}
  _liveWake(_stream) {
    return false;
  }

  // Input side: take LARGEST fit, a block's size unknown (CONTINUATIONs follow); pop-and-discard
  // would drop a too-small pooled buffer. Pool buffers carry no socket claims: they enter via
  // _canPool-gated write-side returns; _hdr's returns are input-side, no write boundary. #96.
  _takeHdr(cap) {
    return this._takeFromPool(this._pool, cap, true);
  }

  // node's settings() takes a settings OBJECT, not a SETTINGS payload: assertIsObject and
  // validateSettings first, callback checked only when truthy -- settings({}, null) legal,
  // settings({}, 'nope') throws before a frame leaves.
  settings(settings, cb) {
    if (this.destroyed) {
      throw invalidSession();
    }
    checkSettings(settings);
    if (cb && typeof cb !== 'function') {
      throw extError('ERR_INVALID_ARG_TYPE',
        `The "callback" argument must be of type function. Received ${received(cb)}`);
    }
    this._submitSettings(settings, cb);
  }
  // The client snapshots the object and defers the submit to 'connect', applying the named values
  // when the ACK arrives; the server submits now, applies now and flushes.
  _submitSettings() {}

  // setLocalWindowSize is shared by both halves in node; validateInt32 (core.js:1457) rejects
  // non-numbers, non-integers and values outside [0, 0x7fffffff] before the binding, returns
  // undefined.
  setLocalWindowSize(size) {
    if (this.destroyed) {
      throw invalidSession();
    }
    if (typeof size !== 'number') {
      throw extError('ERR_INVALID_ARG_TYPE',
        `The "windowSize" argument must be of type number. Received ${received(size)}`);
    }
    if (!Number.isInteger(size)) {
      const err = new RangeError('The value of "windowSize" is out of range. '
        + `It must be an integer. Received ${outOfRangeValue(size)}`);
      err.code = 'ERR_OUT_OF_RANGE';
      throw err;
    }
    if (size < 0 || size > 0x7fffffff) {
      const err = new RangeError('The value of "windowSize" is out of range. '
        + `It must be >= 0 && <= 2147483647. Received ${outOfRangeValue(size)}`);
      err.code = 'ERR_OUT_OF_RANGE';
      throw err;
    }
    this._localWindowTail(size);
  }
  // nghttp2 connection receive window on both halves. Raise -> one WINDOW_UPDATE(0, size -
  // available), moves live window; decrease -> advertised stream window only, connection credit
  // never reclaimed (v26.14.0: 2^20 sends WU(0,983041), eff/live 1048576/1048576; 20 leaves live
  // 65535, eff 20). Client keeps a number pair, server the state getter.
  _localWindowTail() {}

  // Last GOAWAY received. Before any, node reports 0 (NO_ERROR) and lastStreamID 0; the null
  // default keeps decoded values (null or uint32) from leaking out as null. Both forms of the
  // second getter agree on every value the decode paths can store, including 0.
  get goawayCode() {
    return this._goawayCode === null ? 0 : this._goawayCode;
  }
  get goawayLastStreamID() {
    return this._goawayLastStreamID === null ? 0 : this._goawayLastStreamID;
  }

  // Shared checkPing, so both halves answer the same call the same way -- as node, where ping()
  // lives on Http2Session and both classes inherit it.
  ping(payload, cb) {
    if (this.destroyed) {
      throw invalidSession();
    }
    [payload, cb] = checkPing(payload, cb);
    // Falsy payload sends eight zero octets: node skips checks, nghttp2 chooses them; the pong is
    // matched by position in the queue, not value, so the choice does not matter.
    const body = payload ? Buffer.allocUnsafe(8) : Buffer.alloc(8);
    if (payload) {
      // Length exactly 8 (checkPing). A caller's Buffer is indexed straight; another view is
      // re-based first: a DataView has no numeric indexing and a TypedArray's backing store would
      // copy the wrong octets.
      const src = Buffer.isBuffer(payload)
        ? payload
        : Buffer.from(payload.buffer, payload.byteOffset, 8);
      f.copyInto(body, 0, src, 0, 8);
    }
    // maxOutstandingPings caps unanswered pings (initializeOptions, util.js). Full queue is NOT an
    // error: nghttp2 submit fails, ping() returns false, no callback registered (core.js `if
    // (duration !== false) this[kQueue].push`), but the refused submit still calls it SYNCHRONOUSLY
    // with ERR_HTTP2_PING_CANCEL before returning (measured, small cap).
    if (this._pingQ.length >= this._maxPingQ) {
      cb(pingCancelled());
      return false;
    }
    this._pingQ.push({ cb, at: process.hrtime.bigint() });
    this._frame(PING, 0, 0, body, true);
    this._pingQueued();
    // node hands back what nghttp2's submit returned (measured: live node answers true), not the
    // session -- ping() is not a chaining method.
    return true;
  }
  // The client leaves the queued PING for its next batched flush; the server hands the batch to the
  // socket at once (see _flush in lib/server/Http2ServerSession.js).
  _pingQueued() {}

  // node's setNextStreamID (core.js:1444) validates before touching the binding, returns undefined.
  // Tail differs by role: client moves only its next stream id; server also moves the PUSH_PROMISE
  // reservation counter and the state mirror of the handle value.
  setNextStreamID(id) {
    if (this.destroyed) {
      throw invalidSession();
    }
    if (typeof id !== 'number') {
      throw extError('ERR_INVALID_ARG_TYPE',
        `The "id" argument must be of type number. Received ${received(id)}`);
    }
    if (id <= 0 || id > 0xffffffff) {
      const err = new RangeError('The value of "id" is out of range. '
        + `It must be > 0 and <= 4294967295. Received ${outOfRangeValue(id)}`);
      err.code = 'ERR_OUT_OF_RANGE';
      throw err;
    }
    this._setNextStreamIdTail(id);
  }
  _setNextStreamIdTail() {}

  // node's setStreamTimeout (internal/stream_base_commons.js:245-249): destroyed guard first, raw
  // delay to the public property before validation, one unref'd timer replaces the old, callback a
  // once('timeout') listener removed at delay 0. Listener registered before arming: no timer fires
  // in this sync call; on the server sessionOnTimeout must run ahead of app listeners registered
  // after it. Handle differs: client native timer whose closure emits 'timeout', server shared fast
  // clock whose callback also checks data flow (onIdleTimeout in lib/server/Http2ServerSession.js).
  setTimeout(msecs, callback) {
    if (this.destroyed) {
      return this;
    }
    this.timeout = msecs;
    msecs = validateTimeout(msecs, callback);
    if (this._idleTimer) {
      this._clearIdleTimer();
      this._idleTimer = null;
    }
    if (msecs === 0) {
      // node removes the passed callback when disarming; re-arming with a new callback leaves the
      // old once-listener standing, as node's clearTimeout does -- only the timer is replaced,
      // never the listeners.
      if (callback !== undefined) {
        this.removeListener('timeout', callback);
      }
      return this;
    }
    if (callback !== undefined) {
      this.once('timeout', callback);
    }
    this._idleTimer = this._armIdleTimer(msecs);
    if (this._idleTimer && this._idleTimer.unref) {
      this._idleTimer.unref();
    }
    return this;
  }
  // Subclass hooks. The server clears and arms on the shared clock, the client on the native
  // handle; both return the handle the base stores and unrefs.
  _clearIdleTimer() {}
  _armIdleTimer() {}

  // node's toHeaderObject for a response, trailer or push promise: null prototype, :status coerced
  // to number, set-cookie always an array, repeats joined (content-encoding included since
  // v26.14.0), never-indexed names under `sensitiveHeaders` symbol -- assigned first so these
  // objects' shape tree shares one symbol transition (server side: session.js _toObject).
  _toObject(fields, count, sensitive) {
    const o = nullProto();
    o[KSensitiveHeaders] = sensitive;
    for (let i = 0; i < count; i += 2) {
      const name = fields[i];
      let value = fields[i + 1];
      if (name === ':status') {
        value = value | 0;
      }
      const have = o[name];
      if (have === undefined) {
        o[name] = name === 'set-cookie' ? [value] : value;
      } else if (name === 'cookie') {
        o[name] = `${have}; ${value}`;
      } else if (name === 'set-cookie') {
        have.push(value);
      } else if (SINGLE_VALUE_FIELDS.has(name)) {
        // A true single-value field: node keeps the first copy, ignores the rest
        // (SINGLE_VALUE_FIELDS in lib/headers.js). Both directions agree.
      } else {
        o[name] = `${have}, ${value}`;
      }
    }
    return o;
  }

  // node's ref()/unref() have no return statement and forward to the socket only when it has the
  // method (a generic Duplex may not).
  ref() {
    if (typeof this._socket.ref === 'function') {
      this._socket.ref();
    }
  }
  unref() {
    if (typeof this._socket.unref === 'function') {
      this._socket.unref();
    }
  }

  // core.js's getter returns ArrayFrom(initOriginSet()) only for an encrypted, live session; an h2c
  // client gets undefined.
  get originSet() {
    if (!this.encrypted || this.destroyed) {
      return undefined;
    }
    return [...this._initOriginSet()];
  }

  // node's session.socket: the safe Proxy, built once and cached; dropped on close.
  get socket() {
    if (this._proxySocket === null) {
      this._proxySocket = new Proxy(this, proxySocketHandler);
    }
    return this._proxySocket;
  }

  // Front half of both _processBlock: bucket, verify a hit against cached octets, or decode into
  // `flat`, once per block before role validation/delivery. Results in module-level slots, not an
  // object (as FLAT): synchronous, no reentry before the caller copies fields; decode errors reach
  // the caller's catch so the fatal stays role-specific. Bucket is 32-bit, not a string
  // (#51 in OPTIMIZATION.md);
  // collisions caught by byte comparison. Identical bytes do NOT mean identical fields -- HPACK
  // indexes only work against the dynamic table, so the cache drops wholesale on a peer table
  // change (decoder.epoch). `flat` explicit: FLAT is process-wide scratch.
  decodeShape(block, pieces, from, to, flat, cacheable, nativeEquals) {
    const shapes = cacheable ? this._shapes : null;
    BLOCK.hit = null;
    BLOCK.flags = null;
    if (shapes !== null) {
      if (this._shapeEpoch !== this._decoder.epoch) {
        shapes.clear();
        this._shapeEpoch = this._decoder.epoch;
      }
      const slot = block !== null ? hashBlock(block) >>> 0 : hashPieces(pieces, from, to) >>> 0;
      BLOCK.slot = slot;
      const hit = shapes.get(slot);
      // Server's short-block loop avoids a native call; client keeps Buffer.equals, so a hit costs
      // the same call frame on both sides (#80).
      if (hit !== undefined && (block !== null
        ? (nativeEquals ? hit.block.equals(block) : sameBlock(hit.block, block))
        : pieceEquals(hit.block, pieces, from, to))) {
        this._shapeHits++;
        BLOCK.hit = hit;
        BLOCK.fields = hit.flat;
        BLOCK.fcount = hit.flat.length;
        BLOCK.flags = hit.flags;
        return true;
      }
    }
    if (block !== null) {
      this._decoder.decode(block, 0, block.length, flat);
    } else {
      this._decoder.decodePieces(pieces, from, to, flat);
    }
    BLOCK.fields = flat.items;
    BLOCK.fcount = flat.count;
    BLOCK.flags = this._decoder.neverCount > 0 ? this._decoder.neverFlags : null;
    return false;
  }

  // ---- inbound frame delivery --------------------------------------------------
  _onData(chunk) {
    const n = chunk.length;
    this._inBatch = true;
    // -1 means the prologue consumed this read (or closed it after a fatal).
    let i = this._onSocketDataPrologue(chunk, n);
    if (i < 0) {
      return;
    }
    while (i < n) {
      if (this._frag > 0) {
        // continuing a frame that straddles reads: take no more than it wants
        const want = this._fragTarget === null
          ? HEADER_LEN - this._frag
          : this._fragTarget - this._frag;
        const take = Math.min(want, n - i);
        if (take <= 0) {
          break;
        }
        if (this._fragTarget === null) {
          // the frame's header is still incomplete: its octets wait in the scratch until the header
          // is whole
          f.copyInto(this._fragHdr, this._frag, chunk, i, i + take);
        } else {
          // Payload bytes of a straddling frame: deliver this read's slice now. Nothing is kept for
          // the next read -- no array of DATA pieces.
          if (!this._feedFragPayload(chunk.subarray(i, i + take), this._frag - HEADER_LEN)) {
            return;
          }
        }
        this._frag += take;
        i += take;
        if (this._fragTarget === null && this._frag === HEADER_LEN) {
          readHeader(this._fragHdr, 0);
          if (!this._allowFrame(fh.type, fh.len, fh.flags)) {
            return;
          }
          this._fragTarget = HEADER_LEN + fh.len;
          this._fragType = fh.type;
          this._fragFlags = fh.flags;
          this._fragSid = fh.sid;
          // Set up the per-frame state before any of its payload is delivered.
          if (!this._startFragFrame()) {
            return;
          }
        }
        if (this._fragTarget !== null && this._frag === this._fragTarget) {
          if (!this._finishFragFrame()) {
            return;
          }
          this._frag = 0;
          this._fragTarget = null;
        }
        continue;
      }

      if (n - i < HEADER_LEN) { // even the header is incomplete
        this._fragTarget = null;
        this._frag = n - i;
        f.copyInto(this._fragHdr, 0, chunk, i, n);
        break;
      }

      readHeader(chunk, i);
      if (!this._allowFrame(fh.type, fh.len, fh.flags)) {
        return;
      }
      const total = HEADER_LEN + fh.len;
      if (n - i < total) { // header known, payload straddles
        this._fragTarget = total;
        this._fragType = fh.type;
        this._fragFlags = fh.flags;
        this._fragSid = fh.sid;
        this._frag = n - i;
        // Set up, then feed the payload octets already in this chunk right now. The rest arrives in
        // later reads, each delivered in its own callback.
        if (!this._startFragFrame()) {
          return;
        }
        const piece = chunk.subarray(i + HEADER_LEN, n);
        if (piece.length > 0 && !this._feedFragPayload(piece, 0)) {
          return;
        }
        break;
      }
      if (!this._dispatchFrame(fh.type, fh.flags, fh.sid, chunk, i + HEADER_LEN, fh.len)) {
        return;
      }
      i += total;
      if (!this._open) {
        return;
      }
    }

    this._endBatch();
  }

  // The client's preface is outbound, so nothing precedes its frames. The server consumes the magic
  // octets, touches its idle timer and drops the previous batch's finished-stream set here; -1 ends
  // the read.
  _onSocketDataPrologue(_chunk, _n) {
    return 0;
  }

  // The server turns a throw out of frame handling into a frame error; the client has no such
  // handler and lets the exception propagate.
  _dispatchFrame(type, flags, sid, buf, start, len) {
    this._handle(type, flags, sid, buf, start, len);
    return this._open;
  }

  // Called once a straddling frame's header is whole: run the checks that must precede any
  // delivered byte and set up the state the reads feed. Nothing of the payload is retained here.
  _startFragFrame() {
    const type = this._fragType;
    const flags = this._fragFlags;
    const sid = this._fragSid;
    const len = this._fragTarget - HEADER_LEN;
    // RFC 9113 6.10: the same rule the whole-frame path applies (see _handle). A header block that
    // is unfinished may only be followed by CONTINUATION.
    if (this._hdrSid !== -1 && type !== CONTINUATION) {
      return this._fatal(PROTOCOL_ERROR, 'frame interleaved with an unfinished header block');
    }
    this._fragFrom = 0;
    this._fragTo = len;
    this._fragStream = null;
    this._fragNeedPad = false;
    this._fragPrefixSeen = 0;
    this._fragCtrl = null;
    if (type === DATA) {
      // RFC 9113 6.1: a padded payload's views are not the payload -- the pad length is at the
      // front and the padding at the back -- so the data region is known only when the pad-length
      // octet arrives in a read.
      if (flags & F_PADDED) {
        // A padded frame with no payload has no pad length to read, and node answers that with
        // GOAWAY(PROTOCOL_ERROR) (measured, tools/probe-pad-bad.js).
        if (len === 0) {
          return this._fatal(PROTOCOL_ERROR, 'padded DATA frame with an empty payload');
        }
        this._fragNeedPad = true;
        this._fragFrom = 1;
        return true;
      }
      const stream = this._accountData(sid, len, flags);
      if (stream === undefined) {
        return false;
      }
      this._fragStream = stream;
      return true;
    }
    if (type === HEADERS) {
      // the pad length and priority block are copied into _hdrPrefix as they arrive
      return true;
    }
    if (type === CONTINUATION) {
      // the same two rules the whole-frame path applies (see _handle). The two halves report
      // different errors for them, so the fatal is a role hook.
      if (this._hdrSid !== sid) {
        return this._fatalContinuation(false);
      }
      // CVE-2024-28182: one block may not spread over unbounded frames. Counted here, not by size:
      // frame handling is the cost; _appendHdr's byte bound stays for the other one.
      if (++this._hdrCont > MAX_CONTINUATIONS) {
        return this._fatalContinuation(true);
      }
      return true;
    }
    // Control frames are rare and length already bounded: grow scratch only with bytes that arrive,
    // so a declared-but-unsent PING or SETTINGS (_allowFrame does not cap it) cannot allocate a
    // huge buffer. An empty control frame has no bytes to grow with.
    if (len === 0) {
      this._fragCtrl = Buffer.allocUnsafe(0);
    }
    return true;
  }

  // Default: the client's two CONTINUATION errors. The server says 'without a matching HEADERS' and
  // uses INTERNAL_ERROR for the overrun (both read off nghttp2 and measured against live node), so
  // it overrides this hook.
  _fatalContinuation(overflow) {
    return this._fatal(PROTOCOL_ERROR, overflow
      ? 'CONTINUATION: too many frames for one block' : 'CONTINUATION without HEADERS');
  }

  // `piece` is this read's view of the frame's payload starting at `payloadOff`. The deliverable
  // slice is emitted now, never kept for the next read.
  _feedFragPayload(piece, payloadOff) {
    const sid = this._fragSid;
    const type = this._fragType;
    const len = this._fragTarget - HEADER_LEN;
    if (type === DATA) {
      if (this._fragNeedPad) {
        // The first payload octet is the pad length; the padding is the last `pad` octets, so the
        // data is [1, len - pad) of the payload.
        const pad = piece[0];
        this._fragNeedPad = false;
        if (pad >= len) {
          return this._fatal(PROTOCOL_ERROR, 'pad larger than the DATA payload');
        }
        this._fragTo = len - pad;
        const stream = this._accountData(sid, len - 1 - pad, this._fragFlags);
        if (stream === undefined) {
          return false;
        }
        this._fragStream = stream;
      }
      const from = payloadOff > this._fragFrom ? payloadOff : this._fragFrom;
      const to = payloadOff + piece.length < this._fragTo
        ? payloadOff + piece.length : this._fragTo;
      if (to > from && this._fragStream !== null) {
        // Credit was taken for the whole frame; release as the app takes each slice, as the
        // whole-frame path does. A stream reset/destroyed between reads is gone from _streams
        // (_fragStream null): discard the rest, not dereference. _onDataFrame does the same.
        this._fragStream._emitData(piece.subarray(from - payloadOff, to - payloadOff));
      }
      return true;
    }
    if (type === HEADERS) {
      const pre = len < 6 ? len : 6;
      if (this._fragPrefixSeen < pre) {
        const want = pre - this._fragPrefixSeen;
        const take = want < piece.length ? want : piece.length;
        f.copyInto(this._hdrPrefix, this._fragPrefixSeen, piece, 0, take);
        this._fragPrefixSeen += take;
        if (this._fragPrefixSeen === pre && !this._beginHeadersPieces()) {
          return false;
        }
      }
      if (this._fragPrefixSeen === pre) {
        const from = payloadOff > this._fragFrom ? payloadOff : this._fragFrom;
        const to = payloadOff + piece.length < this._fragTo
          ? payloadOff + piece.length : this._fragTo;
        if (to > from) {
          // The first split frame turns a whole-buffer block into its first view.
          this._appendHdrPieces([piece], from - payloadOff, to - payloadOff);
        }
      }
      return true;
    }
    if (type === CONTINUATION) {
      // the whole payload of a CONTINUATION is a header-block fragment
      this._appendHdrPieces([piece], 0, piece.length);
      return true;
    }
    // Control frames are copied into a bounded scratch that grows only with the bytes that actually
    // arrive, then parsed by the same _handle path.
    const need = payloadOff + piece.length;
    let scratch = this._fragCtrl;
    if (scratch === null || scratch.length < need) {
      let cap = scratch === null ? (len < 64 ? len : 64) : scratch.length * 2;
      if (cap < need) {
        cap = need;
      }
      if (cap > len) {
        cap = len;
      }
      const grown = Buffer.allocUnsafe(cap);
      if (scratch !== null) {
        scratch.copy(grown, 0, 0, payloadOff);
      }
      scratch = grown;
      this._fragCtrl = scratch;
    }
    f.copyInto(scratch, payloadOff, piece, 0, piece.length);
    return true;
  }

  // Called when the last payload octet of a straddling frame has arrived. Every DATA slice has
  // already been delivered; END_STREAM follows them all here.
  _finishFragFrame() {
    const type = this._fragType;
    const flags = this._fragFlags;
    const sid = this._fragSid;
    const len = this._fragTarget - HEADER_LEN;
    if (type === DATA) {
      if (this._fragStream !== null && (flags & F_END_STREAM)) {
        this._fragStream._wireEnd();
        this._dropEndedStream(sid);
      }
    } else if (type === HEADERS) {
      // A zero-payload frame never reaches _feedFragPayload, but needs header validation and a
      // stream opened: empty HEADERS -> RST_STREAM(PROTOCOL_ERROR); padded/priority refused by
      // _beginHeadersPieces / _headersPrefix. Old piece dispatcher passed an empty piece list.
      if (len === 0 && !this._beginHeadersPieces()) {
        return false;
      }
      if (flags & F_END_HEADERS) {
        // A split block is always decoded out of views, even an empty one.
        this._appendHdrPieces([], 0, 0);
        this._finishHeaders();
      }
    } else if (type === CONTINUATION) {
      this._headerContinuationFlags(flags);
      if (flags & F_END_HEADERS) {
        this._appendHdrPieces([], 0, 0);
        this._finishHeaders();
      }
    } else {
      this._handle(type, flags, sid, this._fragCtrl, 0, len);
    }
    this._fragCtrl = null;
    this._fragStream = null;
    return this._open;
  }

  // A client removes the request-stream entry when the response ends; a server keeps it until its
  // own answer closes the request.
  _dropEndedStream(_sid) {}

  _onDataFrame(sid, flags, buf, start, len) {
    let p = start;
    let l = len;
    if (flags & F_PADDED) {
      // RFC 9113 6.1: the payload is the pad length, the data, and the padding. A padded frame with
      // no payload has no pad length to read, and node answers that with GOAWAY(PROTOCOL_ERROR)
      // (measured, tools/probe-pad-bad.js).
      if (len === 0) {
        this._fatal(PROTOCOL_ERROR, 'padded DATA frame with an empty payload'); return;
      }
      const pad = buf[p];
      p += 1;
      l -= 1 + pad;
      if (l < 0) {
        this._fatal(PROTOCOL_ERROR, 'pad larger than the DATA payload'); return;
      }
    }
    const stream = this._accountData(sid, l, flags);
    if (stream === undefined) {
      return;
    }
    // Stream decides when credit is released: at once if the app is reading, later if not. The
    // buffer it takes is a view of the socket chunk node never writes into again
    // (tools/probe-read-allocator.js), so no copy; pad length and padding are removed from it.
    stream._emitData(buf.subarray(p, p + l));
    // 'end' must follow the last 'data'
    if (flags & F_END_STREAM) {
      stream._wireEnd();
      this._dropEndedStream(sid);
    }
  }

  // ---- HEADERS assembly --------------------------------------------------------
  // Pad length and priority block lead a HEADERS payload (RFC 9113 6.2, 6.3). `head`, `base`,
  // `headLen`: whole-frame has all, split path copies six. Returns block offset or -1. Length
  // stays in _hdrFrag because padding sits at the END (RFC 9113 6.2): feeding it to the decoder
  // made a valid padded HEADERS fail with COMPRESSION_ERROR (tools/probe-hdr-pad.js; h2spec
  // generic/3.2).
  _headersPrefix(head, base, headLen, sid, flags, len) {
    let p = 0;
    let l = len;
    if (flags & F_PADDED) {
      // A padded frame with no payload has no pad length octet to read at all, and node answers
      // that with GOAWAY(PROTOCOL_ERROR) (measured, tools/probe-hdr-pad.js: 'HEADERS: insufficient
      // padding space').
      if (headLen < 1) {
        this._fatal(PROTOCOL_ERROR, 'padded HEADERS frame with an empty payload');
        return -1;
      }
      const pad = head[base];
      p += 1;
      l -= 1 + pad;
      if (l < 0) {
        this._fatal(PROTOCOL_ERROR, 'pad larger than the HEADERS payload'); return -1;
      }
    }
    if (flags & F_PRIORITY) {
      // 5 octets skipped unread, so RFC 9113 5.3's two rules went unenforced. Node (h2spec
      // http2/5.3.1, 6.3): truncated priority -> GOAWAY(FRAME_SIZE_ERROR), self-dependency ->
      // GOAWAY(PROTOCOL_ERROR), a connection error (whole-tree dependency), not a stream one.
      // Self-dependency check is server-only: a client sends no priorities on responses.
      if (l < 5) {
        this._fatal(FRAME_SIZE_ERROR, 'HEADERS priority block must be 5 octets');
        return -1;
      }
      if (this._priorityDependsOnSelf(head, base, p, sid)) {
        this._fatal(PROTOCOL_ERROR, 'HEADERS depends on itself');
        return -1;
      }
      p += 5; l -= 5;
    }
    this._hdrFrag = l;
    return p;
  }

  _priorityDependsOnSelf(_head, _base, _p, _sid) {
    return false;
  }

  // The server rejects even-numbered ids from a client and records the HEADERS flags for 'stream';
  // the client accepts every id it is handed.
  _headerStart(_sid) {
    return true;
  }

  _headerFlagsStart(_flags) {}

  _headerAccepted(sid, flags) {
    this._hdrFlags = flags;
  }

  // A block finished by CONTINUATION reports the OR of its frames' flags on node;
  // END_STREAM belongs only to the opening HEADERS (RFC 9113 6.1/8.1). Measured
  // against live node v26.15.0 on both roles and pinned by client-1xx-event-order.
  _headerContinuationFlags(flags) {
    this._hdrFlags |= flags & ~F_END_STREAM;
  }

  _beginHeaders(sid, flags, buf, start, len) {
    if (!this._headerStart(sid)) {
      return;
    }
    this._headerFlagsStart(flags);
    this._hdrCont = 0; // one block, however many frames it takes
    const p = this._headersPrefix(buf, start, len, sid, flags, len);
    if (p < 0) {
      return;
    }
    const l = this._hdrFrag;
    this._headerAccepted(sid, flags);
    if (flags & F_END_HEADERS) {
      this._processHeaders(sid, (flags & F_END_STREAM) !== 0, buf.subarray(start + p, start + p + l), flags);
      return;
    }
    this._hdrSid = sid;
    this._hdrEnd = (flags & F_END_STREAM) !== 0;
    this._hdrLen = 0;
    this._appendHdr(buf, start + p, l);
  }

  // A HEADERS frame whose payload straddled two reads: the pad length and the priority block were
  // copied into _hdrPrefix as the bytes arrived, while the header block itself stays in the views
  // and is decoded out of them.
  _beginHeadersPieces() {
    const sid = this._fragSid;
    if (!this._headerStart(sid)) {
      return false;
    }
    const flags = this._fragFlags;
    const len = this._fragTarget - HEADER_LEN;
    const pre = len < 6 ? len : 6;
    this._hdrCont = 0;
    const p = this._headersPrefix(this._hdrPrefix, 0, pre, sid, flags, len);
    if (p < 0) {
      return false;
    }
    // The first `pre` octets were copied into the scratch; the part of them past the prefix is
    // already block fragment and must be fed from there.
    const end = p + this._hdrFrag;
    const fedTo = end < pre ? end : pre;
    this._headerAccepted(sid, flags);
    this._hdrSid = sid;
    this._hdrEnd = (flags & F_END_STREAM) !== 0;
    this._hdrLen = 0;
    if (fedTo > p) {
      this._appendHdrPieces([this._hdrPrefix], p, fedTo);
    }
    this._fragFrom = pre;
    this._fragTo = end;
    return true;
  }

  _finishHeaders() {
    const sid = this._hdrSid, end = this._hdrEnd, flags = this._hdrFlags;
    const push = this._takeHeaderPush();
    // Release-when-idle (#96): return an assembly buffer above STAGE_MIN to the pool one
    // setImmediate after the block unless the next is open; every finish re-arms. Callback
    // allocates nothing, harmless after destroy; the shape cache copies octets, decode is sync.
    if (this._hdr !== null && this._hdr.length > STAGE_MIN && !this._hdrShrinkQueued) {
      this._hdrShrinkQueued = true;
      setImmediate(() => {
        this._hdrShrinkQueued = false;
        if (this._hdrSid === -1 && this._hdrPieces === null && this._hdr !== null) {
          if (this._pool !== null && this._pool.length < MAX_STAGE_POOL) {
            this._pool.push(this._hdr);
          }
          this._hdr = null;
        }
      });
    }
    if (this._hdrPieces !== null) {
      const pieces = this._hdrPieces;
      const len = this._hdrLen;
      this._hdrSid = -1;
      this._hdrLen = 0;
      this._hdrPieces = null;
      this._deliverHeaderBlock(sid, end, flags, push, null, pieces, 0, len);
      return;
    }
    const block = this._hdr.subarray(0, this._hdrLen);
    this._hdrSid = -1;
    this._hdrLen = 0;
    this._deliverHeaderBlock(sid, end, flags, push, block, null, 0, 0);
  }

  // Only the client can receive PUSH_PROMISE, and its block dispatch carries the opening HEADERS
  // flags to 'response'/'push'.
  _takeHeaderPush() {
    return 0;
  }

  _deliverHeaderBlock(sid, end, _flags, _push, block, pieces, from, to) {
    if (pieces !== null) {
      this._processBlockPieces(sid, end, pieces, from, to);
    } else {
      this._processHeaders(sid, end, block);
    }
  }

  // Whole and split blocks are the same octets, so same hash, cache entry and fields. `block` is
  // null for split; [from, to) of `pieces` locates it in the views.
  _processHeaders(sid, end, block, flags) {
    this._processBlock(sid, end, block, null, 0, 0, flags);
  }

  _processBlockPieces(sid, end, pieces, from, to, flags) {
    this._processBlock(sid, end, null, pieces, from, to, flags);
  }
}

module.exports = {
  OUR_DEFAULTS, PEER_DEFAULTS, SETTINGS_BY_ID, ID_BY_SETTING, BODY_MIN, MAX_OUT_BATCH,
  STAGE_MIN, MAX_SHAPES, MAX_SEND_BLOCK, PRIORITY_SPECLEN, strictSingleValueFields,
  SHAPE_BLOCK: BLOCK, Http2Session, kBoundSession, proxySocketHandler, urlOrigin,
  parseAltSvc, parseOrigins, received, outOfRangeValue, extError, checkPing,
  pingCancelled, invalidSession, checkSettings, buildSubmission, submissionValues, accumulateCustom,
  customView, checkRemoteCustomEntries, hashBlock, hashPieces,
  MAX_ADDITIONAL_SETTINGS, tooManyCustomSettings,
  FLAT, MAX_SETTINGS_ENTRIES, MAX_CONTINUATIONS, DEFAULT_MAX_OUTSTANDING_PINGS,
  MAX_STAGE_POOL, TOO_MANY_INVALID_FRAMES, kOwnedHead, walkStagedFrames,
  purgeableType, purgePlan, DEFAULT_MAX_INVALID_FRAMES,
  DEFAULT_MAX_PENDING_SETTINGS_ACK, MIN_PENDING_SETTINGS_ACK, DEFAULT_WINDOW,
  DEFAULT_MAX_SESSION_MEMORY,
  NGHTTP2_ERR_FLOODED, ACK_FLOOD_MSG
};

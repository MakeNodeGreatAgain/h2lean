'use strict';

// Http2Session: the role-neutral session helpers shared by the two hand-written
// connection state machines. It carries the free functions, constants and module-level
// result slots that used to live in lib/server/Http2ServerSession.js and were imported
// from there by the client -- a client-to-server dependency for code that has no role
// in it. By analogy with lib/Http2Stream.js, both sessions import from here instead.
//
// Both sessions extend this class, which carries the fields and methods their two mirrors
// share. Each keeps its role-specific state and order around super(), so the V8 shapes
// measured in OPTIMIZATION.md items 41/42 stay intact. The inbound frame-delivery path
// (parsing loop, straddling frames, header assembly and DATA hand-over) lives here too:
// the server's preface and try/catch dispatch, header validation and PUSH_PROMISE branch
// are role hooks. So does the outbound write path (frame staging, pool take, commit,
// batch write and the write callback) and the peer-SETTINGS skeleton; the server's
// END_STREAM markers, push requeue and close gate and the client's deferred bodies and
// ACK queue are hooks. Connection teardown, GOAWAY, flow-control credit and the
// divergent purge/window-update paths stay in the two state machines -- the server reads
// the preface and the client writes it.
// The slot objects stay module-level and allocation-free as before: a fill and its
// consumption are synchronous on one thread, so one shared cell serves every session.

const { EventEmitter } = require('node:events');
const net = require('node:net');
const { latin1 } = require('./hpack');
const { pieceEquals, pieceSlice } = require('./pieces');
const { errorOf, validateTimeout } = require('./Http2Stream');
const { nullProto, SINGLE_VALUE_FIELDS, KSensitiveHeaders } = require('./headers');
const fastTick = require('./fast-tick');
const fastImmediate = require('./fast-immediate');
const FlatList = require('./flat-list');
const f = require('./frames');
const {
  HEADER_LEN, F_PADDED, F_PRIORITY, F_END_HEADERS, F_END_STREAM, DATA, HEADERS,
  RST_STREAM, PUSH_PROMISE, PING, SETTINGS, CONTINUATION, PROTOCOL_ERROR, FRAME_SIZE_ERROR
} = f;
const fh = f.fh;
const { readHeader, writeHeader } = f;

// The socket's ownership mark, shared with the client session (node keeps it as
// socket[kBoundSession] in the one Http2Session base constructor both kinds run
// through). A socket binds to exactly one session; performServerHandshake on an
// already-bound socket throws ERR_HTTP2_SOCKET_BOUND.
const kBoundSession = Symbol('h2lean.boundSession');
// node derives a URL origin with internal/url's getURLOrigin, which for an absolute URL string
// returns the serialised origin and for anything unparseable throws ERR_INVALID_URL. `new URL`
// gives the identical string and the identical throw (measured: 'not a url' and '/foo' both raise
// ERR_INVALID_URL, a data: URL yields the string 'null'), so the origin form is a thin wrapper.
function urlOrigin(input) {
  return new URL(input).origin;
}

// node's error shape for the ORIGIN/ALTSVC family: ERR_HTTP2_* are TypeErrors, ERR_INVALID_ARG_TYPE
// and ERR_OUT_OF_RANGE keep their node codes. The code is the observable; the message is written
// out to match node where node's is a fixed string.
function extError(code, msg) {
  const err = new TypeError(msg);
  err.code = code;
  return err;
}
// ERR_HTTP2_INVALID_SESSION is defined off plain Error in node's internal/errors.js, not
// TypeError like the argument validators, so it needs its own constructor rather than extError.
// Both session halves throw this exact code and message from their shared session methods.
function invalidSession() {
  const err = new Error('The session has been destroyed');
  err.code = 'ERR_HTTP2_INVALID_SESSION';
  return err;
}
// node's ERR_HTTP2_PING_CANCEL (internal/errors.js), also off plain Error: a ping whose pong
// never arrives is cancelled when the session ends, and the callback is still called. Measured
// against a live node: destroy() with a ping outstanding leaves the callback unfired on the
// synchronous path and on process.nextTick, and fires it with this error by setImmediate.
function pingCancelled() {
  const err = new Error('HTTP2 ping cancelled');
  err.code = 'ERR_HTTP2_PING_CANCEL';
  return err;
}
// node's ERR_INVALID_ARG_TYPE messages do not say `Received object` -- they say what the
// value *is*: `Received an instance of Array`, `Received type bigint (1n)`, `Received null`,
// `Received function namedFn`. That wording comes from `determineSpecificType` in node's
// internal/errors.js, read here in full and ported, because a drop-in has to produce the
// same string an application may already be matching on. Two details of it are easy to
// lose: the `-0` case has to be told apart from `0` by its reciprocal (plain `String(-0)`
// is '0'), and an object with no usable constructor name -- a null-prototype one, for
// instance -- is printed by `util.inspect` at depth -1, which is what yields node's
// '[Object: null prototype] {}'.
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

// The received-value half of node's ERR_OUT_OF_RANGE message (internal/errors.js): an
// integer beyond 2**32 is re-printed with '_' as the digit separator -- node's
// addNumericalSeparator, ported literally, counting from the right and leaving the leading
// group short -- and anything else goes through util.inspect, which is again what keeps -0
// readable as '-0'. Measured against a live node: 2**32 itself prints undivided, 2**40
// prints as 1_099_511_627_776.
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
// node's Http2Session.prototype.ping prologue (internal/http2/core.js), ported in node's
// order. It returns [payload, callback] rather than the payload alone, because the first of
// node's three steps moves a caller's argument between the two slots: ping(cb) has to register
// `cb` as the callback, and a caller that only read the payload back would keep the original
// (undefined) one and hand the pong to nothing. A function in the payload slot is
// the callback. Only a *truthy* payload is looked at: 0, '', null, false and NaN are simply
// skipped -- `if (payload)`, not a `!== undefined` test (measured on both halves of a live
// node pair) -- and the type check is validateBuffer's isArrayBufferView, which refuses a
// string and a bare ArrayBuffer even though Buffer.from() would have accepted both. An
// accepted view must be exactly `byteLength` 8, and that is what keeps the caller's bytes
// off the wire uninitialised: a short copy into an 8-octet body would send whatever the pool
// already held. The callback is mandatory here in a way it is not for settings(), where node
// guards the check with `if (callback)`; ping(buf8) therefore throws for a missing callback.
// ERR_HTTP2_PING_LENGTH is a RangeError (internal/errors.js) and ERR_INVALID_ARG_TYPE a
// TypeError, so the two cannot share extError's constructor.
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
// The ranges validateSettings applies (internal/http2/core.js), whose limits are
// kMaxInt = 2**32-1, kMaxInitialWindowSize = 2**31-1, kMaxFrameSize = 2**24-1 and
// kMaxStreams = 2**32-1. maxFrameSize is the only one with a non-zero floor: RFC 9113
// 6.5.2 defines SETTINGS_MAX_FRAME_SIZE as 16384..16777215.
const SETTINGS_RANGE = {
  headerTableSize: [0, 0xffffffff],
  initialWindowSize: [0, 0x7fffffff],
  maxFrameSize: [16384, 0xffffff],
  maxConcurrentStreams: [0, 0xffffffff],
  maxHeaderListSize: [0, 0xffffffff],
  maxHeaderSize: [0, 0xffffffff]
};

// node caps a customSettings bag and a remoteCustomSettings list at this many entries
// (internal/http2/util.js MAX_ADDITIONAL_SETTINGS), and the error is a plain Error, not a
// TypeError -- internal/errors.js defines it without a base-class argument.
const MAX_ADDITIONAL_SETTINGS = 10;

function tooManyCustomSettings() {
  const err = new Error('Number of custom settings exceeds MAX_ADDITIONAL_SETTINGS');
  err.code = 'ERR_HTTP2_TOO_MANY_CUSTOM_SETTINGS';
  return err;
}

// node's settings-slot enum (internal/http2/util.js IDX_SETTINGS, 0..6), which is NOT the
// wire-id order: a customSettings entry whose numeric id is below the flags slot folds into
// the NAMED setting at that enum index -- custom id 4 (enum MAX_CONCURRENT_STREAMS) submits
// as wire id 3, custom id 5 as wire id 6. Measured on a live node server:
// {customSettings: {5: 20000}} puts 6=20000 on the wire and the session reports
// maxHeaderListSize 20000 after the ACK, with no customSettings key in localSettings. The
// map is indexed by the custom id and carries the named setting plus its wire id; ids >= 7
// travel in the custom section, as-is.
const CUSTOM_FOLD = [
  ['headerTableSize', 1], // 0: enum HEADER_TABLE_SIZE
  ['enablePush', 2], // 1: enum ENABLE_PUSH
  ['initialWindowSize', 4], // 2: enum INITIAL_WINDOW_SIZE
  ['maxFrameSize', 5], // 3: enum MAX_FRAME_SIZE
  ['maxConcurrentStreams', 3], // 4: enum MAX_CONCURRENT_STREAMS
  ['maxHeaderListSize', 6], // 5: enum MAX_HEADER_LIST_SIZE
  ['enableConnectProtocol', 8] // 6: enum ENABLE_CONNECT_PROTOCOL
];

// ERR_HTTP2_INVALID_SETTING_VALUE has two constructors and the two validation paths in
// core.js use different ones (internal/http2/util.js): assertWithinRange throws the
// `.RangeError` variant for a number outside a range, while the enablePush /
// enableConnectProtocol tests throw the plain TypeError one. Measured on a live node 26
// pair, both halves identical: {maxFrameSize: 1} is a RangeError carrying .min 16384 and
// .max 16777215, {enablePush: 1} is a TypeError with .actual and no .min. The message is
// the same either way and names only the setting and the value — it is not
// ERR_OUT_OF_RANGE's, which quotes the range.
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

// validateSettings' customSettings block (core.js), which runs BEFORE the named ranges.
// The object test is assertIsObject(cs, 'customSettings', 'Number'): node's
// ERR_INVALID_ARG_TYPE prints a capitalised type as "must be an instance of Number"
// (the lowercase 'Object' form is the "must be of type object" one), and the count is
// Object.entries, so own keys only. Each entry is assertWithinRange on
// Number(key)/Number(value): NaN passes both (typeof is 'number', every comparison
// false) and is refused by the packer instead; a string id or value that is out of range
// after Number() refuses with the same ERR_HTTP2_INVALID_SETTING_VALUE RangeError the
// named settings use, under the name 'customSettings:id' / 'customSettings:value'. A raw
// string value like '5' passes here (Number('5') is in range) and is skipped by the
// packer, which takes numbers only.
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

// assertIsObject + validateSettings, in node's order. undefined is legal -- it submits an
// empty SETTINGS frame -- while null, a string and an array are ERR_INVALID_ARG_TYPE;
// a Buffer is an object whose setting properties are all undefined, so it passes and
// submits nothing (both measured). customSettings is checked before the named ranges
// (node's order, validateSettings), and an unknown key is ignored, not refused. A
// non-integer within range passes (the checks are `< min || > max`, so 16384.5 and NaN are
// legal -- NaN because every comparison with it is false).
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

// The named half of one submission: node's updateSettingsBuffer writes a slot only for
// `typeof === 'number'` (or boolean, for the two flags -- checked before the pack runs)
// and resolves the maxHeaderSize alias first, warning when the two differ. The alias is
// node's exactly: it wins whenever the two differ, and a set the call did not name
// leaves the alias alone -- node's option bag never merges with the defaults its alias
// path would read, so a default maxHeaderSize (65535 in node v26 getDefaultSettings)
// cannot overwrite the caller's maxHeaderListSize at an initial submission (measured:
// node advertises 6=48 from settings {maxHeaderListSize: 48} and refuses the
// 174-entry-octet block the limit should refuse).
// `advertised`, when given, narrows the result to the names the application asked for --
// the initial submission's rule (an advertised number is a promise to the peer), while a
// settings() call submits whatever it names.
function submissionValues(settings, advertised) {
  const values = {};
  if (settings === undefined) {
    return values;
  }
  let listSize = settings.maxHeaderListSize;
  // The alias moves an application-NAMED maxHeaderSize only: a merged defaults bag
  // (server.settings, where getDefaultSettings carries maxHeaderSize 65535 on node v26)
  // would otherwise overwrite the caller's maxHeaderListSize through it.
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

// One SETTINGS submission, built the way node's updateSettingsBuffer + the C++
// Http2Settings::Init do. `values` are the named entries (alias-resolved by the caller),
// `customSettings` the raw customSettings object of the same source. Entries whose
// numeric id is below the flags slot fold into the NAMED setting at the enum index
// (CUSTOM_FOLD), filling the slot the way node's switch does; a named value in the same
// call overwrites the fold, because node processes customs first and named second. A
// non-integer id in 0..6 is node's switch `default` -- `{customSettings: {'0.5': 1}}`
// packs as wire id 0 -- so the fold is taken only when CUSTOM_FOLD[id] exists. Ids >= 7
// form the custom section in for-in order (integer-like keys iterate ascending),
// each id once: node's buffer scan overwrites a repeated id's value in place, keeping
// the first position. The packer checks live here, not in checkCustomSettings: node lets
// {customSettings: {0: 5}} through validateSettings (0 is within the checked range) and
// refuses it only when the frame is built -- a server created with one dies at accept
// with the uncaught RangeError and connect() with one throws out of setupHandle (both
// measured). A non-number raw value passes validation (Number('5') is in range) and is
// skipped, the `typeof val === 'number'` gate. Numeric keys past MAX_ADDITIONAL_SETTINGS
// throw ERR_HTTP2_TOO_MANY_CUSTOM_SETTINGS here exactly as node's buffer does --
// reachable only through prototype keys, because validateSettings counts own keys.
// Returns { body, ackValues, rest, folded }: body is the frame payload, ackValues the flat
// [name, value, ...] list the ACK applies to localSettings (named entries as given, a
// fold converted the way getSettings reports it -- `!!slot`, so raw !== 0), rest the
// flat [id, value, ...] custom-section list the session accumulates into its view,
// folded a Map of the slot names whose final value came from a fold (a named value in
// the same call removes its slot, because node processes customs first and named
// second). `folded` is what getPackedSettings needs to answer nghttp2's own validity
// test; a session submission ignores it.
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

// node's accumulated custom view: node_http2.cc UpdateLocalCustomSettings runs at
// Http2Settings::Send -- entries with a wire id >= 7 join a per-session list, a repeated
// id overwrites its value in place, and past MAX_ADDITIONAL_SETTINGS a NEW id is dropped
// silently. getSettings reads that list (addCustomSettingsToObj), so the localSettings
// view ACCUMULATES across calls while each frame carries only its own call's entries --
// measured on a live node client: the wire carried [1001=43] then [1002=44], the view
// showed {1001:43} then {1001:43,1002:44}, and an empty third call changed neither. The
// list is ordered ascending by id (a std::map on the C++ side).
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
// remoteCustomSettingsToBuffer (internal/http2/util.js), run at setupHandle -- per
// connection on the server, once at socket-connect on the client -- not at option
// validation: a session created with remoteCustomSettings: ['x'] is built and the error
// lands in its setup path instead (measured on a live node client: the session reports
// ERR_HTTP2_INVALID_SETTING_VALUE through 'error' and no 'connect' fires; on a live
// node server the throw escapes connectionListener and the process dies -- node never
// catches it there). 0 is legal HERE, unlike a customSettings submission: this list only
// declares which ids the application wants to SEE. The predicate is node's, so NaN and
// strings refuse exactly where node's does.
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
// Decode a received ALTSVC payload. Tolerant by design: node answers a malformed ALTSVC by
// discarding it and keeping the connection (measured: a 1-octet type-10 frame leaves node serving
// the next request), and the same holds for a length that overruns the frame. Returns null to mean
// "ignore", or {sid is supplied by the caller, origin, alt} with origin/alt as latin1 strings.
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
// The values the session operates on when the application says nothing. Derived from node's own
// getDefaultSettings() so the numbers the guards compare against are the ones node's guards compare
// against. They are NOT advertised by default: what goes into a SETTINGS frame is decided by
// _advertised, because an advertised value is a promise to the peer rather than a local choice.
const OUR_DEFAULTS = { ...require('node:http2').getDefaultSettings() };

// What node actually has in effect before the peer's SETTINGS arrives. Read off
// a live session: doc/api/http2.md quotes different numbers for
// initialWindowSize and maxHeaderListSize than the running binary reports, and
// the running values are what peers observe.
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

// SETTINGS identifiers, from http2.constants.NGHTTP2_SETTINGS_*.
// The numbering is NOT the order the names are usually listed in:
// 3 is maxConcurrentStreams and 4 is initialWindowSize.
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

// The default outbound header-block bound: NGHTTP2_MAX_HEADERSLEN (nghttp2_frame.h),
// installed by nghttp2_session_new and overridable per session with the
// `maxSendHeaderBlockLength` option. nghttp2 compares an *estimate* against it, not the
// encoded length -- see lib/headers.js encodeAt for the formula -- and refuses the frame
// at prep time, so the JS call that submitted it has already returned.
const MAX_SEND_BLOCK = 65536;
// HEADERS carries a 5-octet priority spec in the estimate
// (session_estimate_headers_payload(..., NGHTTP2_PRIORITY_SPECLEN), nghttp2_session.c);
// PUSH_PROMISE passes 0. Measured on v26.12.1 with a {'test-trailer': 'X'.repeat(n)}
// block: the estimate is 41+n, so under a bound of 200 n=159 is served and n=160 refused,
// and under the default n=65495 is served and n=65496 refused.
const PRIORITY_SPECLEN = 5;

// node's strictSingleValueFields option (validateSessionOptions, internal/http2/core.js):
// undefined is true, and a non-boolean is ERR_INVALID_ARG_TYPE at createServer/connect
// time. It gates the strict-single-value rule in both directions: the outbound blocks
// (parse in lib/headers.js) and the client's request list (lib/client/Http2ClientSession.js), while
// the inbound first-wins reading of a repeated field is not optional -- node's
// toHeaderObject always reads it that way (SINGLE_VALUE_FIELDS in lib/headers.js).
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
// FNV-1a over the octets of a header block. Math.imul keeps the accumulator in
// 32 bits, which is also what makes the hash cheap: no strings are allocated.
// The unsigned conversion lives in the callers, not in the hashers: a shift
// after a hot loop is compiled from an empty feedback slot when the loop is
// long enough to be OSR-compiled before the function's first return, and the
// running binary then deopted on that shift on every call (measured: 17 eager
// deopts over 1500 requests). A loop-free caller fills the shift's feedback
// before any compilation reaches it.
//
// The buffer form walks through hashPieces as a one-view list rather than
// looping over the buffer directly: a flat single loop over a large block
// flaps between optimized and unoptimized execution -- measured 26.6..95 us
// over the same 37.5 KB block, median ~89, every receiver shape included --
// while the pieces walk holds 26.6..27. That flap is what made a
// whole-arriving block's shape-cache lookup cost ~3x a split block's. The
// shared cell is safe: the hash is synchronous, nothing reenters it.
const ONE_BLOCK = [null];
function hashBlock(buf) {
  ONE_BLOCK[0] = buf;
  return hashPieces(ONE_BLOCK, 0, buf.length);
}

// A shape-cache hit verifies the block before trusting the cached fields. The native
// compare's per-call floor dominates a short request block; the loop is kept only up
// to a conservative bound, above which the native compare takes over.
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

// The same hash over the views a header block arrived in. A block that a socket
// read split has no buffer of its own, and the shape cache's key is the hash of
// the block's octets. The unsigned conversion lives in the callers, for the
// reason hashBlock's comment gives.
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

// Result slots of the sessions' shape-cache lookup, now filled by the decodeShape
// method of Http2Session. They stay module-level and allocation-free: a fill and
// its consumption are synchronous on one thread, so one shared cell serves every
// session, and the two roles' _processBlock read it immediately after the call.
const BLOCK = { fields: null, fcount: 0, flags: null, hit: null, slot: 0 };

// node's proxySocketHandler (internal/http2/core.js): `session.socket` is a Proxy over the
// SESSION, not over the socket. setTimeout/ref/unref/destroy are re-bound to the session; the
// raw-socket mutation methods throw ERR_HTTP2_NO_SOCKET_MANIPULATION; everything else falls
// through to the real socket (the session's `_socket`), throwing ERR_HTTP2_SOCKET_UNBOUND once
// close has dropped it. node's docs name only emit/end/pause/read/resume/write as refused, but
// the running binary refuses setEncoding/setKeepAlive/setNoDelay too -- this mirrors the nine.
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

// How many bytes a session may have queued for the socket while a write is still
// outstanding. It has to be an absolute number: derived from the size of the staging
// region it becomes a feedback loop, because whatever fits raises the limit and lets
// the next body in. Measured without it on 64 connections x 32 streams with 256 KB
// responses: the staging reached 16 MB per session (1 GB of RSS for 64 connections,
// and a peer chooses the body size), one write() carried 8 MB, and the compaction
// behind the frozen region moved 251 KB per request.
//
// The ceiling itself is a syscall/memory trade measured in one session
// (OPTIMIZATION.md item 34): at 128 KiB a 256 KB response leaves in two writev calls
// with a park/resume round-trip between them; at 256 KiB it leaves in one and the
// download case is ~7% cheaper per request (arm ranges non-overlap), for a doubled
// worst case -- 256 KiB held per session -- against a peer that stops reading.
const MAX_OUT_BATCH = 256 * 1024;

// Smallest payload that is worth queuing by reference instead of copying into the
// staging buffer. Below it the extra chunk in the writev batch costs more than the
// memcpy -- the break-even is measured at 4 KB (OPTIMIZATION.md item 15) -- and one
// frame at the default maxFrameSize of 16 384 is comfortably above it either way, and a staged copy above the cutoff loses at every measured size (item 97).
const BODY_MIN = 4096;

// First size of the staging buffer; doubled per frame that does not fit, so a batch of
// header blocks costs one allocation and one copy of each block.
const STAGE_MIN = 8192;

// The process-wide inbound decode scratch: one list, shared by every session in both
// state machines, instead of one array per live session. Why sharing is safe: a header
// block's fill and its consumption are synchronous -- they happen inside one
// _processBlock call on one thread, and nothing on that path can reenter frame
// processing (bytes reach a decoder only from a socket's read path, which cannot run
// reentrantly), and every consumer that outlives the call takes a copy (the shape
// cache a slice, the raw list a slice, the header object fresh strings), never the
// store -- so no two fills can interleave, and one list serves them all. Both state
// machines import this same instance: their fills never meet for the same reason.
// 64 items is 32 field lines, above every request the suite and the matrix benches
// serve; a larger block grows the store once, and end() schedules the end-of-turn
// shrink back to the preallocation.
const FLAT = new FlatList(64);

// How many SETTINGS entries one frame may carry. CVE-2020-11080 is the shape: a frame
// with 2 400 entries (14 400 bytes, and SETTINGS is exempt from the max frame size limit
// -- see _allowFrame) repeated until the CPU is gone, because every entry is parsed even
// though the peer meant nothing by them. nghttp2 1.41 answered with a limit and node has
// it: measured on a live node:http2 server, 32 entries are accepted and 33 bring
// GOAWAY(ENHANCE_YOUR_CALM) with the debug string 'SETTINGS: too many setting entries'.
// Same number here, so a peer that is fine with node is fine with us.
const MAX_SETTINGS_ENTRIES = 32;

// How many CONTINUATION frames may finish one header block. CVE-2024-28182 is the shape:
// an unbounded number of CONTINUATION frames is unbounded work, and nghttp2 additionally
// kept decoding them after the stream was reset just to keep HPACK in sync. The limit in
// nghttp2 is NGHTTP2_DEFAULT_MAX_CONTINUATIONS = 8 (lib/nghttp2_session.h, read from the
// v1.70.0 source), and it is what node answers with: measured 8 frames served, 9 brought
// GOAWAY(INTERNAL_ERROR). Eight is generous for a real block -- at the default frame size
// it is 8 x 16 KB of headers before the limit bites.
const MAX_CONTINUATIONS = 8;

// node's default outstanding-ping cap (initializeOptions, internal/http2/util.js),
// mirrored by both state machines.
const DEFAULT_MAX_OUTSTANDING_PINGS = 10;
// Cap on the pool of completed staging buffers, so what one session retains for reuse is
// bounded independently of how many batches it sends. Same number on both sides.
const MAX_STAGE_POOL = 32;

// Unbounded-work-per-peer limits (SECURITY §8B): node bounds each of these,
// h2lean must do the same so a peer's budget against node is its budget here.
// Defaults are read off nghttp2 / node's util.js:
//   maxSessionInvalidFrames  — 1000 (kSessionMaxInvalidFrames, core.js:1155)
//   maxSessionRejectedStreams — 100 (kSessionMaxRejectedStreams, core.js:1161)
//   maxOutstandingPings      — 10 (initializeOptions, util.js)
//   maxOutstandingSettings   — 10 (nghttp2's pending-ACK budget; util.js clamps
//                             an explicit value to at least 1)
const DEFAULT_MAX_INVALID_FRAMES = 1000;

// nghttp2 refuses a SETTINGS submit once ten frames are awaiting an ACK, and node
// turns that refusal into a destroyed session (core.js submitSettings: a false return
// from handle.settings() -> destroy(ERR_HTTP2_MAX_PENDING_SETTINGS_ACK)). Measured on
// a live node 26 client against a peer that never ACKs: the connection's own first
// SETTINGS plus nine settings() calls go out (ten frames), the tenth call submits
// nothing and destroys the session with that error; the call after it throws
// ERR_HTTP2_INVALID_SESSION because the session is already gone.
const DEFAULT_MAX_PENDING_SETTINGS_ACK = 10;
// node's initializeOptions clamps an explicit option to at least 1 (util.js:274-277).
const MIN_PENDING_SETTINGS_ACK = 1;

// RFC 7540 6.9.2 / 6.5.2: what an endpoint that has not been told otherwise runs a
// stream's flow control with. The reason it matters here is ordering: a server writes
// its SETTINGS -- advertising its own window -- before it has read ours, so any stream it
// answers on is sized by OUR advertised value if that has landed by then and by this
// default if it has not. The client cannot tell which happened, so credit release is
// planned against the smaller of the two -- see _creditRecv().
const DEFAULT_WINDOW = 65535;

// The error the invalid-frame budget dies of: node's OnInvalidFrame sets
// custom_recv_error_code_ = "ERR_HTTP2_TOO_MANY_INVALID_FRAMES" (node_http2.cc),
// whose message internal/errors defines as this string. Measured on a live
// node 26 server, both the sessionError and the killing frame's stream error
// carry it.
const TOO_MANY_INVALID_FRAMES = 'Too many invalid HTTP/2 frames';

// Identifies the 9-octet head of an owned pair (a body at or above BODY_MIN that
// travels by reference): _frame tags its own allocation, so _purgeQueued can tell
// a pair head from a 9-octet staged chunk without guessing from the length.
const kOwnedHead = Symbol('ownedHead');

// Walks a staged region back into its frames. Everything a session stages -- _frame
// in its copy path, and the in-place header blocks (_writeBlockAt on the server) -- is
// a sequence of whole 9-octet-headed frames, so the frame boundaries are always there
// for the walking; nothing in the write path records them, because the walk runs only
// when a purge is asked for. A region that does not walk (the one thing that can ever
// land unframed, the client preface, leaves in its own write at _start, before any
// purge can run) answers null and the caller keeps the region untouched -- the old
// behaviour, never a corruption. readHeader()'s FH_* slots are module-global and
// shared with the read path (another connection's readHeader() in between would
// overwrite them), so the walk keeps its own locals. Flat quadruples, one
// [len, type, flags, sid] per frame.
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

// The frames a purge may take: a stream's DATA, header blocks, RST_STREAM and
// PUSH_PROMISE. Everything else -- the credit-release WINDOW_UPDATEs, SETTINGS,
// PING, GOAWAY -- is session-level and stays even when its stream is gone. A
// CONTINUATION always names the same stream as the HEADERS it belongs to, so a
// flat per-frame decision cannot split a header block (RFC 9113 4.3 lets a
// CONTINUATION follow only its HEADERS).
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

// The role-neutral base of both hand-written connection state machines. It owns
// the fields whose initializer expressions are identical on the client and the
// server, and the methods whose bodies are identical. Everything role-specific
// stays in the subclasses and runs after super() in its original order: the
// preface, stream ids, localSettings, validation, GOAWAY/close/destroy and frame
// dispatch. The HPACK codec pair is opened by the subclasses as well: its table
// sizes come from localSettings, which the server has already adjusted for the
// fold-converted custom settings by the time it opens the decoder.
class Http2Session extends EventEmitter {
  constructor(socket, options) {
    super();
    const opts = options || {};
    // The same ownership mark the two sessions take (node's one Http2Session base
    // constructor): a socket bound to any session -- client or server -- cannot be
    // bound again, so performServerHandshake on a client's socket throws too.
    if (socket[kBoundSession] !== undefined) {
      const err = new Error('The socket is already bound to an Http2Session');
      err.code = 'ERR_HTTP2_SOCKET_BOUND';
      throw err;
    }
    socket[kBoundSession] = this;
    this._socket = socket;
    // Opt-in: read socket bytes into one slab and hand out borrowed views. null
    // keeps node's stable per-read buffers and the public "issued buffers stay
    // valid" invariant (AGENTS.md 5). A Buffer here is the slab, resolved once by
    // the front door for that connection; a caller may pass the same Buffer to
    // several sessions because parsing is synchronous inside one read callback.
    // It governs session-scoped borrows (split HEADERS accumulation); the stream's
    // borrowBuffers governs DATA delivery.
    this._ephemeralBuffers = Buffer.isBuffer(opts.ephemeralBuffers)
      ? opts.ephemeralBuffers : null;
    // Every deferred callback this session schedules runs through ONE route:
    // node's own tick queue (default) or the shared batched pump of
    // lib/fast-tick.js (`batchNextTick: true`). Mixing routes inside one session
    // would let a pump generation reorder against its own native entries, so
    // streams and the compat objects copy this reference.
    this._tick = fastTick.resolve(opts);
    // The one routed immediate -- the deferred auto-close of an unread upload --
    // uses this route: node's setImmediate by default, or the shared batched
    // pump of lib/fast-immediate.js (`batchImmediates: true`). Independent of
    // _tick; streams copy the reference so a generation never reorders against
    // a native entry of its own.
    this._immediate = fastImmediate.resolve(opts);
    // The public `socket` accessor builds node's safe Proxy lazily and caches it
    // here; close sets it to undefined so `session.socket` reads gone afterwards,
    // as node does.
    this._proxySocket = null;
    this.closed = false;
    this.destroyed = false;
    this.pendingSettingsAck = true;
    // node seeds `originSet` lazily from the TLS socket's servername/remoteAddress
    // and adds the ORIGIN frames the server sent on top of it (encrypted
    // connections only). It starts undefined; the getter builds it on first read,
    // exactly as core.js does with initOriginSet.
    this._originSet = undefined;
    // paddingStrategy is a per-session node option (internal/http2/util.js:259)
    // and applies to every outbound HEADERS/DATA frame. maxSessionMemory is
    // accepted by either front door and forwarded to the C++ session, but a
    // client's streams are created locally by request(): measured on a live node
    // 26 client with a 1 MB budget and 3000 unanswered requests, none is refused
    // and no session error fires. The server-side budget is the one that bounds
    // untrusted inbound work; there is nothing for the client to enforce here.
    this._padding = opts.paddingStrategy === f.PADDING_ALIGNED ? f.PADDING_ALIGNED
      : opts.paddingStrategy === f.PADDING_MAX ? f.PADDING_MAX : f.PADDING_NONE;
    // The custom entries this side has SUBMITTED (accumulated for the view) and the
    // declared/received pair the peer's customs surface through (see _applySettings).
    // Filled by the role-specific setup path, where node's setupHandle runs.
    this._customEntries = new Map();
    this._remoteCustomIds = new Set(opts.remoteCustomSettings || []);
    this._remoteCustomValues = new Map();
    // SETTINGS submits awaiting an ACK, and the callbacks they owe, oldest first. The
    // public pendingSettingsAck stays the boolean it has always been; node's own getter
    // is `pendingAck > 0` (core.js), so the counter is what makes it accurate when more
    // than one submit is outstanding.
    this._settingsPending = 0;
    this._settingsAcks = [];
    // node's initializeOptions clamps an explicit maxOutstandingSettings to at
    // least 1; the C++ handle's SETTINGS submit returns false once that many
    // frames await an ACK, and core.js turns the refusal into this destroy.
    this._maxSettingsAck = typeof opts.maxOutstandingSettings === 'number'
      ? Math.max(MIN_PENDING_SETTINGS_ACK, opts.maxOutstandingSettings)
      : DEFAULT_MAX_PENDING_SETTINGS_ACK;
    this.remoteSettings = { ...PEER_DEFAULTS };
    // The outbound header-block bound, the same option and the same coercion both
    // front doors take: node's updateOptionsBuffer gates it on `typeof === 'number'`
    // alone and writes it into a Uint32 slot (internal/http2/util.js:249), so a
    // non-number is ignored and 200.9 behaves as 200.
    this._maxSendBlock = typeof opts.maxSendHeaderBlockLength === 'number'
      ? opts.maxSendHeaderBlockLength >>> 0 : MAX_SEND_BLOCK;
    // maxSessionInvalidFrames: nghttp2 keeps one session-lifetime budget on both
    // halves (node_http2.cc: invalid_frame_count_, default 1000). The server counts
    // its HTTP-messaging refusals, the client the counted protocol frames; the
    // first limit+1 are refused per stream, the next closes the connection.
    this._maxInvalidFrames = typeof opts.maxSessionInvalidFrames === 'number'
      ? opts.maxSessionInvalidFrames : DEFAULT_MAX_INVALID_FRAMES;
    this._streams = new Map();
    this._blocks = new WeakMap();
    // node's strictSingleValueFields option (validateSessionOptions, default true,
    // internal/http2/core.js): gates the strict-single-value rule on the field list.
    this._strictSingle = strictSingleValueFields(opts);
    // Only an explicit boolean false relaxes the receive-side whitespace check;
    // every other value keeps it on (internal/http2/util.js option 12).
    this._strictWhitespace = opts.strictFieldWhitespaceValidation !== false;
    // Send-side windows: our budget to write, governed by the peer's window. Both
    // start at 65535 and move with the peer's SETTINGS delta and its WINDOW_UPDATEs.
    this._connSendWin = PEER_DEFAULTS.initialWindowSize;
    this._prevInitialWin = PEER_DEFAULTS.initialWindowSize;
    // The receive side's mirror: octets consumed from the CONNECTION window whose
    // credit is not yet announced. Released in half-window steps -- see _creditRecv()
    // and the server's _creditConnection() for the measurement.
    this._connRecvUsed = 0;
    // Inbound parsing: frames are read straight out of the chunk node gave us, and a
    // frame that straddles two reads is kept as the views it arrived in. The only
    // octets the session copies are the nine of a frame header that a read split:
    // they wait in this scratch until the header is complete.
    this._fragHdr = Buffer.allocUnsafe(HEADER_LEN);
    this._frag = 0; // bytes of a straddling frame
    this._fragTarget = null;
    // A straddling DATA payload is NOT assembled: each read's slice of the frame's
    // data region is handed to the application inside that very read's callback,
    // and no array of pieces outlives it. Node does the same: its payload reaches
    // the application in the pieces it arrived in, not in one piece per frame
    // (measured with a frame whose payload was cut in two: node's handler gets two
    // chunks, tools/probe-chunking.js).
    //
    // A PADDED payload is the one case where the views are not the payload: its
    // first octet is the pad length and its last octets are the padding (RFC 9113
    // 6.1). The pad-length octet gives the data region [1, len - pad) up front,
    // so each read emits only its slice of that region -- the padding never
    // reaches the application and no copy is made.
    // The header of the frame being assembled, kept HERE and not read back from
    // frames.js's FH_TYPE/FH_FLAGS/FH_SID. Those are module-level slots shared by every
    // session in the process, and a straddling frame is dispatched in a LATER _onData()
    // call: another connection's readHeader() in between replaces them, and this session
    // delivers a frame its peer never sent. Measured with 8 sessions x 64 streams of
    // 256 kB (bench/micro/probe-client-framedrop.js): a DATA frame dispatched as
    // WINDOW_UPDATE/0, one whole 16 384-octet frame missing per affected stream, then
    // HPACK COMPRESSION_ERROR and the connection destroyed -- which is what the paired
    // benchmark had been reading as "the client's download is 2.5x slower".
    this._fragType = 0;
    this._fragFlags = 0;
    this._fragSid = 0;
    // Per-frame state of a straddling payload, reset by _startFragFrame: the
    // payload range [from, to) that is delivered, the stream credit was taken
    // from, whether the pad-length octet is still to come, how much of a HEADERS
    // prefix has been copied, and the bounded control-frame scratch.
    this._fragFrom = 0;
    this._fragTo = 0;
    this._fragStream = null;
    this._fragNeedPad = false;
    this._fragPrefixSeen = 0;
    this._fragCtrl = null;
    // CONTINUATION assembly for one inbound header block. A block whose frames all
    // arrived whole is kept in one buffer (_hdr); a block with a frame that straddled
    // a read is kept as the views it arrived in (_hdrPieces). _hdr above the
    // STAGE_MIN floor goes back to the pool one setImmediate after the block
    // finishes -- the release-when-idle rule of item 92 -- and is taken from there
    // first (_hdrShrinkQueued arms it; _finishHeaders re-arms after every block).
    this._hdr = null;
    this._hdrPieces = null;
    this._hdrLen = 0;
    this._hdrShrinkQueued = false;
    this._hdrSid = -1;
    this._hdrFlags = 0; // the HEADERS frame's flags, surfaced on 'response'/'push'
    this._hdrCont = 0;
    // The first octets of a HEADERS payload -- the pad length and the priority
    // block -- are at most six, and a payload that arrived in pieces has no
    // buffer to read them from: they are copied into this scratch.
    this._hdrPrefix = Buffer.allocUnsafe(6);
    // Length of the header block inside a HEADERS payload after the pad length and
    // priority block are taken off. Shared by the whole-frame and split paths.
    this._hdrFrag = 0;

    // Outbound: frames are serialised into one staging buffer per batch and queued by
    // reference only when the payload is big enough for the extra writev chunk to beat
    // the memcpy (BODY_MIN). See _frame/_need/_commit/_writePending, which mirror the
    // other role's queue exactly.
    this._outQ = [];
    this._stage = null;
    this._stageLen = 0; // bytes of _stage not yet queued
    this._stageCap = STAGE_MIN; // size of the next staging buffer
    this._reuseBuffers = opts.reuseBuffers !== false;
    // A pool is per connection on the client (connect() has no server object to own
    // a shared one) and belongs to the server on the other side; performServerHandshake
    // carries its own. OPTIMIZATION.md item 69 measures the memory it buys.
    // `false` keeps the allocate-per-batch behaviour (`_pool === null`).
    this._pool = this._reuseBuffers
      ? (opts.stagingPool === undefined ? [] : opts.stagingPool) : null;
    // A net/TLS socket copies (or encrypts) the bytes at flush, so its write callback is
    // a real ownership boundary and a completed stage can be written into again. A
    // generic stream (stream.duplexPair, a custom createConnection, an accepted socket
    // wrapped by the caller) can push the very buffer we hand it to its peer and hold
    // it until the peer reads -- the callback then fires while the peer is still
    // parsing, and a reused stage would rewrite bytes already promised. Measured on
    // the paused-duplexPair case in test/server-handshake.test.js: GOAWAY(COMPRESSION_ERROR).
    // Those sockets keep the old allocate-per-batch path; TLSSocket is a net.Socket,
    // so one check covers both.
    this._canPool = this._pool !== null && socket instanceof net.Socket;
    // _pending collects the full stage buffers of a batch; _returning is the batch whose
    // write callback is still owed, so only one list is in flight at a time.
    this._pending = [];
    this._returning = null;
    this._outLen = 0; // bytes the socket has not been given
    this._writing = false; // one batch in flight per connection
    this._flushScheduled = false;
    this._open = true;
    // One entry per ping awaiting its pong, oldest first: node answers pings out of a queue
    // rather than by matching octets (measured with a raw peer that acknowledges only the
    // second of two outstanding pings -- the FIRST callback fires, with the second ping's
    // octets as its pong). Matching by payload would hand those octets to the wrong
    // callback and, for two identical payloads, lose one of them outright.
    this._pingQ = [];
    // Unbounded-work-per-peer guard (SECURITY §8B): node caps the unanswered-ping
    // queue at maxOutstandingPings (default 10). A full queue is not an error: node
    // calls the callback synchronously with ERR_HTTP2_PING_CANCEL and ping() returns
    // false, and the refused ping never reaches the wire (measured on v26.12.1).
    this._maxPingQ = typeof opts.maxOutstandingPings === 'number'
      ? opts.maxOutstandingPings : DEFAULT_MAX_OUTSTANDING_PINGS;
    // Response/request header shapes seen before: the cached object for a block whose
    // bytes we have already decoded under this dynamic-table state.
    this._shapes = opts.shapeCache === false ? null : new Map();
    this._shapeEpoch = 0;
    this._shapeHits = 0;
    this._shapeMisses = 0;

    this._flushSoon = () => {
      this._flushScheduled = false;
      this._flush();
    };
    // one closure per session, so that handing the staged bytes to the socket
    // costs no allocation per write
    this._onWrittenCb = () => this._onWritten();
  }

  // Joins one submission's custom section into the session's accumulated view: node
  // accumulates at submit (node_http2.cc UpdateLocalCustomSettings) and getSettings
  // reads the list back, so localSettings.customSettings appears as soon as a custom
  // entry was submitted and keeps every entry ever submitted (see accumulateCustom).
  _addCustomEntries(rest) {
    accumulateCustom(rest, this._customEntries);
    if (this._customEntries.size === 0) {
      delete this.localSettings.customSettings;
    } else {
      this.localSettings.customSettings = customView(this._customEntries);
    }
  }

  // No maxHeaderListSize test here, although this is where the octets are counted: the limit
  // is about the size of the header LIST, which is only known once the block is decoded, and
  // h2lean applies it there (_processHeaders). Measured against node, an over-limit block
  // arriving in one HEADERS frame gets RST_STREAM(ENHANCE_YOUR_CALM) and the connection
  // stays up; a check on the compressed length here made it GOAWAY(PROTOCOL_ERROR) instead,
  // which turns one bad request into an error for every other client on the session. The
  // buffer is bounded without it: MAX_CONTINUATIONS frames of at most
  // localSettings.maxFrameSize octets each, 8 x 16 KiB by default.
  // Size the first buffer for the frame in hand: a 16 KiB HEADERS would otherwise
  // allocate the 8 KiB default and immediately discard it for a doubled one. STAGE_MIN
  // is the same starting size as the staging buffer, and buffers at or below it stay
  // with the session for its whole life; anything above the floor goes back to the
  // pool one turn after the block finishes (_finishHeaders, the release-when-idle rule
  // of item 92) and is taken from there first, so a steady stream of large blocks
  // reuses one buffer instead of re-paying the allocation and the growth copies.
  _appendHdr(buf, start, len) {
    if (this._hdrPieces !== null) {
      // The block is already kept as the views it arrived in, and this frame's
      // payload is a view of the chunk it came in -- so it joins them.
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
      // The displaced buffer is clean: the whole path holds no views into
      // _hdr while a block is open (the pieces path never grows it), and its
      // octets were copied out above. It serves as a stage or as the next
      // block's assembly buffer.
      if (this._pool !== null && this._pool.length < MAX_STAGE_POOL) {
        this._pool.push(old);
      }
    }
    f.copyInto(this._hdr, this._hdrLen, buf, start, start + len);
    this._hdrLen += len;
  }

  // The block is kept as the views it arrived in as soon as one frame of it
  // straddled a read. A block whose frames all arrived whole is kept in one
  // buffer, and the first split frame turns that buffer into the first view of
  // the list: the buffer is not written to again while the block is open, and
  // the block is decoded before the next one starts.
  _appendHdrPieces(pieces, from, to) {
    if (this._hdrPieces === null) {
      this._hdrPieces = this._hdrLen === 0 ? [] : [this._hdr.subarray(0, this._hdrLen)];
    }
    const parts = pieceSlice(pieces, from, to);
    if (this._ephemeralBuffers !== null) {
      // A split block outlives the read that produced its pieces: the next read
      // on any connection overwrites the shared slab. Copy into owned buffers
      // before the block is decoded. allocUnsafeSlow, not allocUnsafe -- a pooled
      // backing store could be recycled while the header object still points
      // into it.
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

  // Returns the connection-window octets a dropped DATA frame was charged: the
  // peer will never account octets it never receives, and a purge that forgot
  // the refund would leak the window one dead stream at a time until the
  // connection stalled. Only the data octets were charged (padding is added
  // after the window charge), so only they come back.
  _purgeRefund(len, flags, pad) {
    this._connSendWin += (flags & F_PADDED) !== 0 ? len - 1 - pad : len;
  }

  // Count an invalid frame from the peer. node's OnInvalidFrame (node_http2.cc)
  // increments for every counted refusal and trips only when the PRE-increment
  // count passes maxSessionInvalidFrames (`invalid_frame_count_++ >
  // max_invalid_frames`): with the default 1000 the 1002nd violation closes and
  // the first 1001 are refused per stream. Returns true on the killing frame;
  // the caller still shapes that frame's own refusal and then closes the session.
  _recordInvalidFrame() {
    return this._invalidFrames++ > this._maxInvalidFrames;
  }

  // Frames produced outside a read batch -- a request made from an 'open' handler,
  // a handler answering from an 'end' callback or a continuation after an await --
  // would otherwise sit in the queue until the next frame arrived. Node drains the
  // tick queue before microtasks, so one microtask per batch still coalesces
  // everything produced in the same turn of the loop into a single write.
  _schedule() {
    if (this._flushScheduled) {
      return;
    }
    this._flushScheduled = true;
    queueMicrotask(this._flushSoon);
  }

  // ---- outbound write path ---------------------------------------------------
  // A payload reaches the socket either by reference or by copy, and the difference is
  // who owns the memory. `owned` says it may be kept by reference: the buffer is either
  // one this session allocated for the frame (SETTINGS, RST_STREAM, GOAWAY, PING) or a
  // view of what the application handed to stream.write()/end(), which it may not mutate
  // before the bytes are on the wire -- the same guarantee node:http2 gives. Bodies above
  // BODY_MIN take that path and are never copied. Everything else travels by copy into the
  // staging buffer, because it is a view into memory the next call rewrites -- the HPACK
  // scratch block -- and those payloads are tens of bytes. Only DATA and HEADERS carry
  // padding (RFC 9113 6.1/6.2): the frame gets PADDED and a leading pad-length octet only
  // when the peer's max frame size made the selection actually grow it.
  _frame(type, flags, sid, payload, owned) {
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
        // A padded payload cannot travel by reference: the pad-length octet
        // goes in front and the zero tail has to be written. This buffer is
        // ours, so it may still go into _outQ as an owned view.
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
  // Only the server cuts a queued END_STREAM DATA frame back out for a push. The hooks
  // are prototype methods with no per-frame objects on this side of the write path.
  _stagedEndStream() {}
  _stagedEndStreamStaged() {}

  // Room in the staging buffer for n more bytes, committing what it holds to the queue
  // if it does not fit. A buffer that goes into _outQ is never written into again --
  // those bytes may already be on their way to the peer (which is exactly what the
  // copyWithin compaction used to have to dance around) -- so a full buffer is handed
  // over and a fresh one started, one allocation per batch instead of one per frame.
  _need(n) {
    if (this._stage !== null && this._stageLen + n <= this._stage.length) {
      return;
    }
    this._commit();
    let cap = this._stageCap;
    while (cap < n) {
      cap *= 2;
    }
    this._stageCap = Math.min(cap, MAX_OUT_BATCH);
    // Best fit, and a scan rather than the old pop-and-discard: the smallest
    // buffer that fits serves the batch and leaves a larger one for a larger
    // need -- the header block's assembly buffer takes the largest (_takeHdr),
    // and a big buffer is not consumed as a small stage. A too-small pop is no
    // longer dropped either: nothing leaves the pool unless it is taken.
    const pool = this._canPool ? this._pool : null;
    this._stage = this._takeFromPool(pool, cap, false);
  }

  // The pool scan shared with the input-side block assembly buffer: take the
  // buffered buffer that fits `cap` best, or allocate a fresh one. The write
  // side (via _need) takes the smallest fit and leaves larger buffers for
  // larger frames; the input side (via _takeHdr) takes the largest, because a
  // header block's final size is not known when the buffer is taken. `pool` is
  // already gated by its caller: only write-side buffers can carry socket
  // claims, which is what _canPool checks.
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

  // The live stage is compacted in place by the caller's purge; stage-form END_STREAM
  // markers point into it and have to be turned into buffer-relative ones before the
  // chunk leaves (server only).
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

  // Leaving a batch, whatever the reason: from here on frames are produced outside a
  // socket read and have to schedule their own write. The client releases the bodies
  // of requests framed in this turn before the boundary; node submits every HEADERS
  // from a run of request() calls before it pumps any queued body DATA (measured with
  // two requests and end()/write()/end('x') bodies: HEADERS 1, HEADERS 3, then DATA 1
  // on the wire in all three shapes). Releasing from _afterRequestHeaders instead put
  // DATA 1 between the two HEADERS and changed which streams a peer with
  // SETTINGS_MAX_CONCURRENT_STREAMS=1 accepts.
  _flush() {
    this._flushBodies();
    this._inBatch = false;
    this._writePending();
  }
  _flushBodies() {}

  // Commit and hand over one batch's frames and their staging buffers. The guards
  // around this differ -- the client waits for its preface, the server clears its
  // push markers and requeues cut END_STREAM frames -- but the ownership boundary is
  // one for both: the buffers handed to the socket belong to it until the callback.
  _takeWriteBatch() {
    this._commit();
    const batch = this._outQ;
    this._outQ = [];
    const buffers = this._pending;
    this._pending = [];
    this._returning = buffers;
    return batch;
  }

  // One write per batch, corked when it has more than one chunk: both transports
  // implement _writev, which keeps a HEADERS + DATA + WINDOW_UPDATE batch in a single
  // TCP segment even though the frames were never concatenated into one buffer.
  // One callback on the last chunk is enough because writes complete in order.
  _writeBatch(batch) {
    const s = this._socket;
    if (batch.length === 1) {
      // the common case: everything the batch holds went into one staging buffer, so
      // there is nothing to coalesce and corking would only add a round trip through
      // the stream's own buffer (OPTIMIZATION.md item 16).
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
    // The callback is the ownership boundary: every buffer of the batch is the socket's
    // no longer, so _need can write into one of them again. Cap what we keep so a quiet
    // connection cannot grow the pool without bound.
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
    // Dropping the batch is the whole release: the frames were never assembled into
    // anything shared, so there is no tail to move down and nothing to reset.
    this._beforeWriteAgain();
    this._writePending();
    this._afterWriteDrained();
  }
  // Server-only release of the in-flight marker and of streams stalled for queue room;
  // it has to precede the next write, which can fill both again.
  _beforeWriteAgain() {}
  // The graceful-close gate counts bytes not yet on the wire, so whichever half deferred
  // a close while the last write was in flight re-checks it here (one shot, not per write).
  _afterWriteDrained() {}

  _sendSettings() {
    // Built in the role-specific setup path, where node's setupHandle runs settings().
    // The initial frame carries the advertised named values, the option bag's folded
    // customs and the custom section. The connection's own first SETTINGS occupies a
    // pending-ACK slot on both halves, exactly as it does in nghttp2; its ACK emits
    // 'localSettings' and answers no application callback.
    this._frame(SETTINGS, 0, 0, this._initialSettings, true);
    this._settingsPending++;
    this.pendingSettingsAck = true;
    // The client queues the ACK with the fold-converted named values it applies at ACK;
    // the server applies them at submit and flushes the batch at once. The two plain
    // field writes above have no observable order between them -- neither calls out --
    // so one order serves both.
    this._settingsSentTail();
  }
  _settingsSentTail() {}

  // What may arrive at all. RFC 9113 6.5.2 lets the peer send up to OUR advertised
  // SETTINGS_MAX_FRAME_SIZE and nothing more; a longer payload has no bounded home
  // in the session, so it is a connection error of type FRAME_SIZE_ERROR -- the same
  // rule the other half applies to us. SETTINGS and PING are exempt because their
  // payloads are not frame-size governed (and SETTINGS is bounded by entry count in
  // _applySettings). The fatal's debug data and error code are role-specific.
  // The client enforces no first-frame-is-SETTINGS rule: that is a protocol-strictness
  // change, not a fast path, and it needs its own node comparison.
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
      // A custom id the session DECLARED via remoteCustomSettings is remembered with its
      // value and reported back through remoteSettings.customSettings -- node's
      // HandleSettingsFrame stores received entries whose id is in the list
      // remoteCustomSettingsToBuffer imported at setupHandle. Id 8 double-reports: the
      // named enableConnectProtocol AND customSettings {"8": value} (measured on a live
      // node client declared [7, 8, 1001]). An undeclared id surfaces nowhere.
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
      // The two boolean settings land in remoteSettings as booleans, the way node's
      // getSettings turns them (`enablePush: !!slot`, `enableConnectProtocol: !!slot`,
      // internal/http2/util.js): the wire is a uint32, and handing the raw 0/1 to the
      // application diverged from node. The upstream push-disabled test reads
      // `settings.enablePush === false` off the remoteSettings event.
      if (id === 0x2 || id === 0x8) {
        seen[name] = value !== 0;
      } else {
        seen[name] = value;
      }
    }
    // getSettings' mirror: maxHeaderSize always reports maxHeaderListSize, whether or
    // not the frame carried id 6 (a peer's id 6 moves both keys on a live node).
    seen.maxHeaderSize = seen.maxHeaderListSize;
    if (this._remoteCustomValues.size !== 0) {
      this.remoteSettings.customSettings = customView(this._remoteCustomValues);
    }
    // RFC 9113 6.9.2: a new INITIAL_WINDOW_SIZE shifts every open stream window by
    // the same delta, and may legitimately drive it negative. The client restarts
    // streams that were stalled for lack of room in the same pass; the server just
    // moves the numbers.
    const delta = seen.initialWindowSize - this._prevInitialWin;
    if (delta !== 0) {
      this._prevInitialWin = seen.initialWindowSize;
      for (const s of this._streams.values()) {
        s._sendWin += delta;
        this._afterWindowDelta(s);
      }
    }
    // Only the encoder's table is bounded by the peer's setting. Our own decoder keeps
    // the size WE advertised; the peer changes it by sending a size update, which
    // Decoder.setMaxSize checks against that -- resizing the decoder here instead made
    // us evict entries a peer with a small table had legitimately indexed for us.
    this._encoder.setPeerTableSize(seen.headerTableSize);
    this._afterSettings();
  }
  // The entry cap and the setting-value rules differ by role (error codes, debug data,
  // and the client's deferred CONNECT-protocol fatal). Both hooks return false to stop
  // applying the frame after their own fatal.
  _checkSettingsCount() {
    return true;
  }
  _validatePeerSetting() {
    return true;
  }
  _afterWindowDelta() {}
  _afterSettings() {}

  // The pool serves the input side too. Largest fit, not best fit: a header block's
  // final size is not known at take time (the CONTINUATIONs follow), so the biggest
  // buffer on hand is the one that saves the growth copies -- measured, best fit took
  // the 16 KiB buffer a 37.5 KB block then grew through 32 and 64 KiB every request,
  // largest fit takes the released 64 KiB one and allocates nothing. A pop-and-discard
  // would lose a pooled buffer that is too small. The pool's buffers are clean of
  // socket claims by construction: they enter through the _canPool-gated write-side
  // return paths, and _hdr's own returns are input-side, where no write boundary exists.
  _takeHdr(cap) {
    return this._takeFromPool(this._pool, cap, true);
  }

  // node's settings() takes a settings OBJECT, not a SETTINGS payload: assertIsObject
  // and validateSettings first, then the callback is checked only when truthy, so
  // settings({}, null) is legal while settings({}, 'nope') throws before a frame leaves.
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
  // The client snapshots the object and defers the submit to 'connect', applying the
  // named values when the ACK arrives; the server submits now, applies now and flushes.
  _submitSettings() {}

  // Http2Session.prototype.setLocalWindowSize is shared by both halves in node;
  // validateInt32 (core.js:1457) rejects non-numbers, non-integers and values outside
  // [0, 0x7fffffff] before the binding is touched, and the call returns undefined.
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
  // nghttp2 treats this as the connection receive window on both halves: a raise is
  // granted with one WINDOW_UPDATE(0, size - available) and moves the live window, a
  // decrease only the advertised stream window, because connection credit is never
  // reclaimed (measured on v26.14.0: 2^20 sends WU(0,983041) and reports eff/live
  // 1048576/1048576; 20 leaves live at 65535 and eff at 20). Each half keeps its own
  // view of that window: the client a pair of numbers, the server the state getter.
  _localWindowTail() {}

  // The last GOAWAY this side received. Before any GOAWAY node reports code 0
  // (NO_ERROR) and lastStreamID 0; the explicit null default keeps the decoded
  // values (null or a uint32) from leaking out as null. Both forms of the second
  // getter agree on every value the two decode paths can store, including 0.
  get goawayCode() {
    return this._goawayCode === null ? 0 : this._goawayCode;
  }
  get goawayLastStreamID() {
    return this._goawayLastStreamID === null ? 0 : this._goawayLastStreamID;
  }

  // The validation is the shared checkPing, so the two halves answer the same call
  // the same way -- which is how node does it, since ping() lives on Http2Session
  // and both classes inherit it.
  ping(payload, cb) {
    if (this.destroyed) {
      throw invalidSession();
    }
    [payload, cb] = checkPing(payload, cb);
    // A falsy payload sends eight zero octets: node skips the checks there and lets nghttp2
    // choose them, and nothing depends on the choice, since the pong is matched by position in
    // the queue rather than by value.
    const body = payload ? Buffer.allocUnsafe(8) : Buffer.alloc(8);
    if (payload) {
      // The length is exactly 8, checked by checkPing. A caller's Buffer is indexed straight;
      // any other view is re-based onto one first, because a DataView has no numeric indexing
      // and reading through a TypedArray's backing store would copy the wrong octets.
      const src = Buffer.isBuffer(payload)
        ? payload
        : Buffer.from(payload.buffer, payload.byteOffset, 8);
      f.copyInto(body, 0, src, 0, 8);
    }
    // maxOutstandingPings: node caps the unanswered-ping queue (initializeOptions, util.js).
    // A full queue is not an error: nghttp2's submit fails, node's ping() answers false and
    // the callback is never registered (core.js: `if (duration !== false) this[kQueue].push`).
    // The refused submit still calls its callback SYNCHRONOUSLY with ERR_HTTP2_PING_CANCEL
    // before ping() returns false, exactly as on both halves (measured with a small cap).
    if (this._pingQ.length >= this._maxPingQ) {
      cb(pingCancelled());
      return false;
    }
    this._pingQ.push({ cb, at: process.hrtime.bigint() });
    this._frame(PING, 0, 0, body, true);
    this._pingQueued();
    // node hands back what nghttp2's submit returned (measured: a live node session answers
    // true), not the session -- ping() is not a chaining method.
    return true;
  }
  // The client leaves the queued PING for its next batched flush; the server hands the
  // batch to the socket at once (see _flush in lib/server/Http2ServerSession.js).
  _pingQueued() {}

  // node's Http2Session.setNextStreamID (core.js:1444) validates before touching the
  // binding and returns undefined. The tail differs by role: the client moves only
  // its next stream id; the server also moves the PUSH_PROMISE reservation counter
  // and the state mirror of the same handle value.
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

  // node's setStreamTimeout (internal/stream_base_commons.js:245-249): destroyed guard
  // first, the raw delay written to the public property before validation, one unref'd
  // timer replacing the old one, and the callback as a once('timeout') listener that
  // is removed when the delay is 0. The listener is registered before arming: no timer
  // can fire inside this synchronous call, and on the server node's own sessionOnTimeout
  // listener has to run ahead of application listeners registered after it.
  // The role difference is the handle: the client arms a native timer whose closure emits
  // 'timeout', the server arms the shared fast clock whose callback also decides whether
  // data is still flowing (see onIdleTimeout in lib/server/Http2ServerSession.js).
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
      // node's setStreamTimeout removes the passed callback when disarming; re-arming with
      // a new callback instead leaves the old once-listener standing, the same way node's
      // clearTimeout leaves it -- only the timer is replaced, never the listeners.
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
  // Subclass hooks. The server clears and arms on the shared clock, the client on
  // the native handle; both return the handle the base stores and unrefs.
  _clearIdleTimer() {}
  _armIdleTimer() {}

  // node's toHeaderObject semantics for a response (or a trailer block or a
  // push promise): null prototype, :status coerced to a number, set-cookie
  // always an array, repeats joined -- content-encoding included since v26.14.0
  // -- and the never-indexed names under the `sensitiveHeaders` symbol, assigned
  // first so the shape tree of these objects shares one symbol transition (the
  // server side explains why in session.js _toObject).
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
        // A true single-value field: node keeps the first copy, ignores the
        // rest (SINGLE_VALUE_FIELDS in lib/headers.js). Both directions agree.
      } else {
        o[name] = `${have}, ${value}`;
      }
    }
    return o;
  }

  // node's Http2Session.ref()/unref() have no return statement and forward to
  // the socket only when it has the method (a generic Duplex may not).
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

  // core.js's getter returns ArrayFrom(initOriginSet()) only for an encrypted,
  // live session; an h2c client gets undefined.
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

  // The role-neutral front half of the two sessions' _processBlock: bucket the
  // block in the shape cache, verify a hit against the cached octets, or decode
  // it into `flat`. Both sessions call this once per header block ahead of their
  // own validation and delivery. Results come back in module-level slots rather
  // than an allocated object, the same no-allocation rule as FLAT: the call is
  // synchronous, nothing reenters before the caller copies the fields into its
  // locals, and a decode error is left to the caller's catch so the fatal path
  // stays role-specific.
  // The bucket is a 32-bit number rather than a string: latin1Slice allocated one
  // string per request and the CPU profile showed that cost as GC time; a collision
  // is caught by the byte comparison at the hit site. Identical bytes do NOT always
  // mean identical fields -- HPACK indexes are only meaningful against the dynamic
  // table, so the cache is dropped as a whole when the peer changes that table
  // (decoder.epoch). The `flat` argument stays explicit: FLAT is this module's
  // process-wide scratch, and passing it keeps the call shape of both callers.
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
      // The server's short-block loop avoids a native call; the client keeps its
      // direct Buffer.equals, so a hit costs the same call frame on both sides.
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
  // One socket read is one batch: a frame that fits in the chunk is dispatched in
  // place with no copy, a straddling frame's payload is delivered in the very read
  // that produced it, and a header block is accumulated out of those views. Nothing
  // that could grow with a slow peer is retained between reads. The server's preface
  // and its try/catch around dispatch are role hooks; the hooks are plain methods on
  // the prototype, so the per-frame path allocates nothing extra.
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
          // the frame's header is still incomplete: its octets wait in the
          // scratch until the header is whole
          f.copyInto(this._fragHdr, this._frag, chunk, i, i + take);
        } else {
          // Payload bytes of a straddling frame: deliver this read's slice now.
          // Nothing is kept for the next read -- no array of DATA pieces.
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
        // Set up, then feed the payload octets already in this chunk right now.
        // The rest arrives in later reads, each delivered in its own callback.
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

  // The client's preface is outbound, so nothing precedes its frames. The server
  // consumes the magic octets, touches its idle timer and drops the previous
  // batch's finished-stream set here; -1 ends the read.
  _onSocketDataPrologue(_chunk, _n) {
    return 0;
  }

  // The server turns a throw out of frame handling into a frame error; the client
  // has no such handler and lets the exception propagate.
  _dispatchFrame(type, flags, sid, buf, start, len) {
    this._handle(type, flags, sid, buf, start, len);
    return this._open;
  }

  // Called once a straddling frame's header is whole: run the checks that must
  // precede any delivered byte and set up the state the reads feed. Nothing of
  // the payload is retained here.
  _startFragFrame() {
    const type = this._fragType;
    const flags = this._fragFlags;
    const sid = this._fragSid;
    const len = this._fragTarget - HEADER_LEN;
    // RFC 9113 6.10: the same rule the whole-frame path applies (see _handle).
    // A header block that is unfinished may only be followed by CONTINUATION.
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
      // RFC 9113 6.1: a padded payload's views are not the payload -- the pad
      // length is at the front and the padding at the back -- so the data region
      // is known only when the pad-length octet arrives in a read.
      if (flags & F_PADDED) {
        // A padded frame with no payload has no pad length to read, and node
        // answers that with GOAWAY(PROTOCOL_ERROR) (measured, tools/probe-pad-bad.js).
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
      // the same two rules the whole-frame path applies (see _handle). The two
      // halves report different errors for them, so the fatal is a role hook.
      if (this._hdrSid !== sid) {
        return this._fatalContinuation(false);
      }
      // CVE-2024-28182: one block may not be spread over an unbounded number of frames.
      // Counted here rather than by size because the cost being bounded is the frame
      // handling itself; the byte bound of _appendHdr stays as it is, for the other one.
      if (++this._hdrCont > MAX_CONTINUATIONS) {
        return this._fatalContinuation(true);
      }
      return true;
    }
    // Control frames are rare and their length is already bounded: grow a
    // scratch only as bytes actually arrive, so a declared-but-unsent PING or
    // SETTINGS (which _allowFrame does not cap) cannot allocate a huge buffer.
    // An empty control frame has no bytes to grow it with.
    if (len === 0) {
      this._fragCtrl = Buffer.allocUnsafe(0);
    }
    return true;
  }

  // Default: the client's two CONTINUATION errors. The server says 'without a
  // matching HEADERS' and uses INTERNAL_ERROR for the overrun (both read off
  // nghttp2 and measured against live node), so it overrides this hook.
  _fatalContinuation(overflow) {
    return this._fatal(PROTOCOL_ERROR, overflow
      ? 'CONTINUATION: too many frames for one block' : 'CONTINUATION without HEADERS');
  }

  // `piece` is this read's view of the frame's payload starting at `payloadOff`.
  // The deliverable slice is emitted now, never kept for the next read.
  _feedFragPayload(piece, payloadOff) {
    const sid = this._fragSid;
    const type = this._fragType;
    const len = this._fragTarget - HEADER_LEN;
    if (type === DATA) {
      if (this._fragNeedPad) {
        // The first payload octet is the pad length; the padding is the last
        // `pad` octets, so the data is [1, len - pad) of the payload.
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
        // Credit was taken for the whole frame; release it as the application
        // takes each slice, exactly as the whole-frame path does. A stream that
        // was reset or destroyed between reads is gone from _streams, so
        // _accountData returned undefined and _fragStream stayed null: discard
        // the rest of this frame's payload instead of dereferencing it. The
        // whole-frame path (_onDataFrame) makes the same discard.
        this._fragStream._deliverData(piece.subarray(from - payloadOff, to - payloadOff));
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
    // Control frames are copied into a bounded scratch that grows only with
    // the bytes that actually arrive, then parsed by the same _handle path.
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

  // Called when the last payload octet of a straddling frame has arrived. Every
  // DATA slice has already been delivered; END_STREAM follows them all here.
  _finishFragFrame() {
    const type = this._fragType;
    const flags = this._fragFlags;
    const sid = this._fragSid;
    const len = this._fragTarget - HEADER_LEN;
    if (type === DATA) {
      if (this._fragStream !== null && (flags & F_END_STREAM)) {
        this._fragStream._endRead();
        this._dropEndedStream(sid);
      }
    } else if (type === HEADERS) {
      // A zero-payload frame never reaches _feedFragPayload, but its header
      // still has to be validated and its stream opened -- an empty HEADERS is
      // the stream error node answers with RST_STREAM(PROTOCOL_ERROR), and a
      // padded or priority one is refused by _beginHeadersPieces / _headersPrefix.
      // The piece dispatcher this replaced called _beginHeadersPieces with an empty
      // piece list for exactly this case.
      if (len === 0 && !this._beginHeadersPieces()) {
        return false;
      }
      if (flags & F_END_HEADERS) {
        // A split block is always decoded out of views, even an empty one.
        this._appendHdrPieces([], 0, 0);
        this._finishHeaders();
      }
    } else if (type === CONTINUATION) {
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

  // A client removes the request-stream entry when the response ends; a server
  // keeps it until its own answer closes the request.
  _dropEndedStream(_sid) {}

  _onDataFrame(sid, flags, buf, start, len) {
    let p = start;
    let l = len;
    if (flags & F_PADDED) {
      // RFC 9113 6.1: the payload is the pad length, the data, and the padding.
      // A padded frame with no payload has no pad length to read, and node
      // answers that with GOAWAY(PROTOCOL_ERROR) (measured, tools/probe-pad-bad.js).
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
    // The stream decides when the credit is released: at once if the application
    // is reading, later if it is not. Either way the buffer it takes is one it may
    // keep: a view of the chunk node read off the socket, which node never writes
    // into again (tools/probe-read-allocator.js). The pad length and padding are
    // taken off that view before this point, so the receive path needs no copy.
    stream._deliverData(buf.subarray(p, p + l));
    // 'end' must follow the last 'data'
    if (flags & F_END_STREAM) {
      stream._endRead();
      this._dropEndedStream(sid);
    }
  }

  // ---- HEADERS assembly --------------------------------------------------------
  // The pad length and the priority block at the front of a HEADERS payload
  // (RFC 9113 6.2 and 6.3). `head` holds the payload's first octets, `base` is
  // their offset inside it and `headLen` how many are there: the whole-frame
  // path has all of them, the split path copies the first six into a scratch.
  // Returns the offset of the header block inside the payload, or -1 after
  // refusing the frame. The block's length is left in _hdrFrag because padding
  // sits at the END of the payload (RFC 9113 6.2): feeding it to the decoder was
  // what made a valid padded HEADERS fail with COMPRESSION_ERROR (measured,
  // tools/probe-hdr-pad.js; the same frame is what h2spec generic/3.2 sends).
  _headersPrefix(head, base, headLen, sid, flags, len) {
    let p = 0;
    let l = len;
    if (flags & F_PADDED) {
      // A padded frame with no payload has no pad length octet to read at all,
      // and node answers that with GOAWAY(PROTOCOL_ERROR) (measured,
      // tools/probe-hdr-pad.js: 'HEADERS: insufficient padding space').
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
      // The 5 octets were skipped without ever being read, which is how both of the rules
      // RFC 9113 5.3 puts on them went unenforced. Measured on node (h2spec http2/5.3.1 and
      // 6.3): a truncated priority block is GOAWAY(FRAME_SIZE_ERROR), and a stream that
      // depends on itself is GOAWAY(PROTOCOL_ERROR) -- a connection error, not a stream
      // one, because the dependency is a statement about the whole tree. The latter
      // check is server-only: a client does not send priorities on its responses.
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

  // The server rejects even-numbered ids from a client and records the HEADERS
  // flags for 'stream'; the client accepts every id it is handed.
  _headerStart(_sid) {
    return true;
  }

  _headerFlagsStart(_flags) {}

  _headerAccepted(sid, flags) {
    this._hdrFlags = flags;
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

  // A HEADERS frame whose payload straddled two reads: the pad length and the
  // priority block were copied into _hdrPrefix as the bytes arrived, while the
  // header block itself stays in the views and is decoded out of them.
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
    // The first `pre` octets were copied into the scratch; the part of them
    // past the prefix is already block fragment and must be fed from there.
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
    // Release-when-idle (the rule of item 92): an assembly buffer above the
    // STAGE_MIN floor goes back to the pool one setImmediate after the block
    // finishes, unless the next block is already open at that moment. Every
    // finish re-arms, so the release lands on the first idle turn; the callback
    // allocates nothing, so firing on a destroyed session is harmless. Nothing
    // pins the backing store across the turn: the shape cache stores copies of
    // the block octets, never views into _hdr, and a decode is synchronous.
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

  // Only the client can receive PUSH_PROMISE, and its block dispatch carries
  // the opening HEADERS flags to 'response'/'push'.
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

  // A header block that arrived whole and one that arrived in pieces are the
  // same block: the octets are the same, so the hash, the cache entry and the
  // fields are the same. `block` is null for the split one, and the range
  // [from, to) of `pieces` is where the block sits in the views.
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
  DEFAULT_MAX_PENDING_SETTINGS_ACK, MIN_PENDING_SETTINGS_ACK, DEFAULT_WINDOW
};

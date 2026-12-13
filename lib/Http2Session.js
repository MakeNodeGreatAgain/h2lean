'use strict';

// Http2Session: the role-neutral session helpers shared by the two hand-written
// connection state machines. It carries the free functions, constants and module-level
// result slots that used to live in lib/server/Http2ServerSession.js and were imported
// from there by the client -- a client-to-server dependency for code that has no role
// in it. By analogy with lib/Http2Stream.js, both sessions import from here instead.
//
// This is deliberately NOT a base class: the sessions are mirrors, not subclasses, and
// each keeps its own field list and insertion order. There is no connection state, no
// frame dispatch, no flow control and no GOAWAY/close/destroy path here -- those are the
// role-specific halves, where the server reads the preface and the client writes it.
// The slot objects stay module-level and allocation-free as before: a fill and its
// consumption are synchronous on one thread, so one shared cell serves every session.

const { latin1 } = require('./hpack');
const { pieceEquals } = require('./pieces');
const { errorOf } = require('./Http2Stream');
const FlatList = require('./flat-list');
const { HEADER_LEN, DATA, HEADERS, RST_STREAM, PUSH_PROMISE, CONTINUATION } = require('./frames');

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
// (decoder.epoch).
const BLOCK = { fields: null, fcount: 0, flags: null, hit: null, slot: 0 };
function decodeShape(session, block, pieces, from, to, flat, cacheable, nativeEquals) {
  const shapes = cacheable ? session._shapes : null;
  BLOCK.hit = null;
  BLOCK.flags = null;
  if (shapes !== null) {
    if (session._shapeEpoch !== session._decoder.epoch) {
      shapes.clear();
      session._shapeEpoch = session._decoder.epoch;
    }
    const slot = block !== null ? hashBlock(block) >>> 0 : hashPieces(pieces, from, to) >>> 0;
    BLOCK.slot = slot;
    const hit = shapes.get(slot);
    // The server's short-block loop avoids a native call; the client keeps its
    // direct Buffer.equals, so a hit costs the same call frame on both sides.
    if (hit !== undefined && (block !== null
      ? (nativeEquals ? hit.block.equals(block) : sameBlock(hit.block, block))
      : pieceEquals(hit.block, pieces, from, to))) {
      session._shapeHits++;
      BLOCK.hit = hit;
      BLOCK.fields = hit.flat;
      BLOCK.fcount = hit.flat.length;
      BLOCK.flags = hit.flags;
      return true;
    }
  }
  if (block !== null) {
    session._decoder.decode(block, 0, block.length, flat);
  } else {
    session._decoder.decodePieces(pieces, from, to, flat);
  }
  BLOCK.fields = flat.items;
  BLOCK.fcount = flat.count;
  BLOCK.flags = session._decoder.neverCount > 0 ? session._decoder.neverFlags : null;
  return false;
}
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
// frame at the default maxFrameSize of 16 384 is comfortably above it either way.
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

module.exports = {
  OUR_DEFAULTS, PEER_DEFAULTS, SETTINGS_BY_ID, ID_BY_SETTING, BODY_MIN, MAX_OUT_BATCH,
  STAGE_MIN, MAX_SHAPES, MAX_SEND_BLOCK, PRIORITY_SPECLEN, strictSingleValueFields,
  decodeShape, SHAPE_BLOCK: BLOCK, kBoundSession, proxySocketHandler, urlOrigin,
  parseAltSvc, parseOrigins, received, outOfRangeValue, extError, checkPing,
  pingCancelled, checkSettings, buildSubmission, submissionValues, accumulateCustom,
  customView, checkRemoteCustomEntries, hashBlock, hashPieces,
  MAX_ADDITIONAL_SETTINGS, tooManyCustomSettings,
  FLAT, MAX_SETTINGS_ENTRIES, MAX_CONTINUATIONS, DEFAULT_MAX_OUTSTANDING_PINGS,
  MAX_STAGE_POOL, TOO_MANY_INVALID_FRAMES, kOwnedHead, walkStagedFrames,
  purgeableType, purgePlan, DEFAULT_MAX_INVALID_FRAMES,
  DEFAULT_MAX_PENDING_SETTINGS_ACK, MIN_PENDING_SETTINGS_ACK, DEFAULT_WINDOW
};

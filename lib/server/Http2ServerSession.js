// HTTP/2 connection state machine (server side, h2c).
//
// Two performance decisions shape this file:
//  * one output staging buffer per connection: every frame produced while draining
//    one socket read is serialised into it and goes out in a single write(), and
//    flow-control credits are coalesced over the same batch;
//  * whole frames are parsed in place out of the chunk node handed us. A frame
//    that straddles two reads is not assembled into a buffer of the session's
//    own either: each read's payload bytes are delivered as the view node handed
//    us, in the very callback that produced them. A DATA payload reaches the
//    application as those views, which is what node does with the same frame
//    (tools/probe-chunking.js measures both stacks delivering a cut payload as
//    the pieces it arrived in); a header block accumulates out of them until it
//    can be decoded (lib/hpack.js decodePieces), and the control frames -- small
//    and fixed-size -- are copied into a bounded scratch for the parse. A padded
//    DATA payload is no copy either: RFC 9113 6.1 puts the pad length first and
//    the padding last, so the pad-length octet gives the data region up front
//    and each read emits only its slice of it -- no array of pieces survives.
'use strict';

const { EventEmitter } = require('node:events');
const net = require('node:net');
const tls = require('node:tls');
const f = require('../frames');
const fh = f.fh;
const { Decoder, Encoder, HPackError, latin1, latin1Into } = require('../hpack');
const { Http2ServerStream } = require('./Http2ServerStream');
const { errorOf, streamErrorOf, nghttpError, validateTimeout, emitCloseNT, emitDrainNT } = require('../Http2Stream');
const FlatList = require('../flat-list');
const fastTick = require('../fast-tick');
const fastImmediate = require('../fast-immediate');
const { attachRead } = require('../socket-read');
// The process-wide inbound decode scratch: one list per module instance, shared by
// every session it serves, instead of one array per live session. Why sharing is
// safe: a header block's fill and its consumption are synchronous -- they happen
// inside one _processBlock call on one thread, and nothing on that path can reenter
// frame processing (bytes reach a decoder only from a socket's read path, which
// cannot run reentrantly), and every consumer that outlives the call takes a copy
// (the shape cache a slice, the raw list a slice, the header object fresh strings),
// never the store -- so no two fills can interleave, and one list serves them all.
// 64 items is 32 field lines, above every request the suite and the matrix benches
// serve; a larger block grows the store once, and end() schedules the end-of-turn
// shrink back to the preallocation.
const FLAT = new FlatList(64);
const { pieceSlice, pieceConcat, pieceEquals } = require('../pieces');
const { nullProto, neverNames, SINGLE_VALUE_FIELDS, KSensitiveHeaders } = require('../headers');
const hdr = require('../headers');

// The socket's ownership mark, shared with the client session (node keeps it as
// socket[kBoundSession] in the one Http2Session base constructor both kinds run
// through). A socket binds to exactly one session; performServerHandshake on an
// already-bound socket throws ERR_HTTP2_SOCKET_BOUND.
const kBoundSession = Symbol('h2lean.boundSession');
// One shared 499 ms clock for the long idle timeouts, instead of a libuv timer
// handle per connection. Vendored verbatim; see lib/fast-timer.js.
const { setTimeout: idleSetTimeout, clearTimeout: idleClearTimeout } =
  require('../fast-timer');

const {
  DATA, HEADERS, PRIORITY, RST_STREAM, SETTINGS, PUSH_PROMISE, PING, GOAWAY,
  WINDOW_UPDATE, CONTINUATION, ALTSVC, ORIGIN,
  F_END_STREAM, F_ACK, F_END_HEADERS, F_PADDED, F_PRIORITY,
  NO_ERROR, CANCEL, PROTOCOL_ERROR, INTERNAL_ERROR, FLOW_CONTROL_ERROR, STREAM_CLOSED,
  FRAME_SIZE_ERROR, REFUSED_STREAM, COMPRESSION_ERROR, ENHANCE_YOUR_CALM,
  PREFACE_LEN, HEADER_LEN, readHeader, writeHeader
} = f;

// ---- ALTSVC (RFC 7807) / ORIGIN (RFC 8336): the shared parts of the two sessions ------------
//
// The wire layout, every error code and message, and the receive behaviour below were read out
// of node v26.12.1's own JS (internal/http2/core.js Http2Session.altsvc/.origin and
// onAltSvc/onOrigin/initOriginSet) and confirmed against the frames a live node server put on
// the wire and the events a live node client emitted, in one session (AGENTS.md 3).
//
//   ALTSVC frame payload:  [uint16 originLen][origin octets][field-value octets]
//       origin form  -> frame on stream 0, originLen = origin.length, origin = the URL origin
//       stream form  -> frame on that stream id, originLen = 0, no origin octets
//     (RFC 7807 3.1; the C++ side asserts (originLen != 0 && id == 0) || (originLen == 0 &&
//      id != 0), so a call with neither -- altsvc(alt) alone -- aborts node outright. h2lean
//      cannot reproduce a process abort; it throws ERR_HTTP2_ALTSVC_INVALID_ORIGIN instead,
//      the closest node error, and that is the one documented divergence on this method.)
//   ORIGIN frame payload:  repeated [uint16 len][origin octets], always on stream 0
//     (RFC 8336 3; node hands the C++ the origins joined by NUL plus a count.)
//
// The alt field-value is validated with the exact character class nghttp2 accepts, copied from
// node's kQuotedString; the length ceiling kMaxALTSVC = 2**14 - 2 is node's too.
const kQuotedString = /^[\x09\x20-\x5b\x5d-\x7e\x80-\xff]*$/;
const kMaxALTSVC = (2 ** 14) - 2;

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

// node's ERR_OUT_OF_RANGE is a RangeError, unlike the ERR_INVALID_ARG_TYPE above;
// the code and the message are not the whole surface, the constructor is too.
function rangeError(code, msg) {
  const err = new RangeError(msg);
  err.code = code;
  return err;
}

// ERR_HTTP2_INVALID_SESSION is defined off plain Error in node's internal/errors.js, not off
// TypeError like the argument validators, so it needs its own constructor rather than extError.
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

function settingsCancelled() {
  const err = new Error('HTTP2 settings cancelled');
  err.code = 'ERR_HTTP2_SETTINGS_CANCEL';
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

// Validate one altsvc() call and return what the frame needs: {sid, origin, alt}. Mirrors the JS
// half of node's Http2Session.altsvc argument handling in order.
function checkAltSvc(alt, originOrStream) {
  let sid = 0;
  let origin;
  if (typeof originOrStream === 'string') {
    origin = urlOrigin(originOrStream); // throws ERR_INVALID_URL for a bad URL, as node does
    if (origin === 'null') {
      throw extError('ERR_HTTP2_ALTSVC_INVALID_ORIGIN',
        'HTTP/2 ALTSVC frames require a valid origin');
    }
  } else if (typeof originOrStream === 'number') {
    if (originOrStream >>> 0 !== originOrStream || originOrStream === 0) {
      const err = new RangeError('The value of "originOrStream" is out of range. '
        + `It must be > 0 && < ${2 ** 32}. Received ${outOfRangeValue(originOrStream)}`);
      err.code = 'ERR_OUT_OF_RANGE';
      throw err;
    }
    sid = originOrStream;
  } else if (originOrStream !== undefined) {
    // an object or URL: read .origin without verifying it (node's own caveat)
    if (originOrStream !== null && typeof originOrStream === 'object') {
      origin = originOrStream.origin;
    }
    if (typeof origin !== 'string') {
      throw extError('ERR_INVALID_ARG_TYPE',
        'The "originOrStream" argument must be one of type string or number '
        + `or an instance of URL or Object. Received ${received(originOrStream)}`);
    } else if (origin === 'null' || origin.length === 0) {
      throw extError('ERR_HTTP2_ALTSVC_INVALID_ORIGIN',
        'HTTP/2 ALTSVC frames require a valid origin');
    }
  }
  if (typeof alt !== 'string') {
    throw extError('ERR_INVALID_ARG_TYPE',
      `The "alt" argument must be of type string. Received ${received(alt)}`);
  }
  if (!kQuotedString.test(alt)) {
    throw extError('ERR_INVALID_CHAR', 'Invalid character in alt');
  }
  if (alt.length + (origin !== undefined ? origin.length : 0) > kMaxALTSVC) {
    throw extError('ERR_HTTP2_ALTSVC_LENGTH', 'HTTP/2 ALTSVC frames are limited to 16382 bytes');
  }
  // node hands '' for origin in the stream/undefined form; sid===0 with an empty origin is the
  // case node's C++ aborts on (see the header). h2lean refuses it with the invalid-origin error.
  if (sid === 0 && (origin === undefined || origin.length === 0)) {
    throw extError('ERR_HTTP2_ALTSVC_INVALID_ORIGIN',
      'HTTP/2 ALTSVC frames require a valid origin');
  }
  return { sid, origin: origin === undefined ? '' : origin, alt };
}

// Validate one origin() call and build its ORIGIN payload; null when there is nothing to send
// (node returns without a frame for zero arguments). Mirrors node's join-with-NUL loop, but
// writes the RFC 8336 length-prefixed list the C++ would emit for that same string.
function buildOriginPayload(origins) {
  if (origins.length === 0) {
    return null;
  }
  let total = 0;
  const list = [];
  for (let i = 0; i < origins.length; i++) {
    let origin = origins[i];
    if (typeof origin === 'string') {
      origin = urlOrigin(origin); // throws ERR_INVALID_URL, as node's getURLOrigin does
    } else if (origin !== null && typeof origin === 'object') {
      origin = origin.origin;
    }
    if (typeof origin !== 'string') {
      throw extError('ERR_INVALID_ARG_TYPE',
        `The "origin" argument must be of type string. Received ${received(origin)}`);
    }
    if (origin === 'null') {
      throw extError('ERR_HTTP2_INVALID_ORIGIN', 'HTTP/2 ORIGIN frames require a valid origin');
    }
    total += origin.length;
    list.push(origin);
  }
  if (total > kMaxALTSVC) {
    throw extError('ERR_HTTP2_ORIGIN_LENGTH', 'HTTP/2 ORIGIN frames are limited to 16382 bytes');
  }
  // latin1 is one octet per code unit, so each origin's byte length is its string
  // length and the payload size is known from `total` alone. The octets go straight
  // into the payload with latin1Into() -- no per-origin buffer to allocate and copy.
  const payload = Buffer.allocUnsafe(total + 2 * list.length);
  let off = 0;
  for (const origin of list) {
    payload.writeUInt16BE(origin.length, off);
    off = latin1Into(payload, off + 2, origin);
  }
  return payload;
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

// validateSessionOptions' remoteCustomSettings check (core.js), run where node runs it:
// synchronously, before any socket exists -- at connect() (core.js calls
// validateSessionOptions before createConnection), at createServer and at
// performServerHandshake (both through initializeOptions). undefined passes; null, a
// non-object and an array-worth of anything else are assertIsArray's TypeError, more
// than MAX_ADDITIONAL_SETTINGS entries the plain Error. The array is copied, node's
// [...remoteCustomSettings], so a later mutation of the caller's list does not reach
// the session. The per-entry checks do NOT run here: node defers them to setupHandle,
// which runs per connection (see checkRemoteCustomEntries).
function validateRemoteCustomSettings(options) {
  const list = options.remoteCustomSettings;
  if (list === undefined) {
    return;
  }
  if (list === null || !Array.isArray(list)) {
    throw extError('ERR_INVALID_ARG_TYPE',
      'The "options.remoteCustomSettings" property must be an instance of Array. ' +
      `Received ${received(list)}`);
  }
  if (list.length > MAX_ADDITIONAL_SETTINGS) {
    throw tooManyCustomSettings();
  }
  options.remoteCustomSettings = [...list];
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

const MAX_REFUSED_HISTORY = 32;
const MAX_DROPPED_HISTORY = 256;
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

// node's connectionWindowSize option, validated by validateSessionOptions
// (internal/http2/core.js) with validateInt32(value, name, 1, kMaxInitialWindowSize).
// The checks are in node's order: type, integer, then range; `undefined` is the one
// value that skips all of them, so null reaches the type check. ERR_INVALID_ARG_TYPE
// uses received() and ERR_OUT_OF_RANGE uses outOfRangeValue() above, the same two
// helpers the other validated options in this file use.
function validateConnectionWindowSize(opts) {
  const value = opts.connectionWindowSize;
  if (value === undefined) {
    return;
  }
  const name = 'options.connectionWindowSize';
  if (typeof value !== 'number') {
    throw extError('ERR_INVALID_ARG_TYPE',
      `The "${name}" property must be of type number. Received ${received(value)}`);
  }
  if (!Number.isInteger(value)) {
    throw rangeError('ERR_OUT_OF_RANGE',
      `The value of "${name}" is out of range. It must be an integer. `
      + `Received ${outOfRangeValue(value)}`);
  }
  if (value < 1 || value > 2147483647) {
    throw rangeError('ERR_OUT_OF_RANGE',
      `The value of "${name}" is out of range. It must be >= 1 && <= 2147483647. `
      + `Received ${outOfRangeValue(value)}`);
  }
}

// RFC 7541 4.1: the size of an entry is the length of its name plus the length of its value
// plus 32 -- the computation RFC 9113 6.5.2 states SETTINGS_MAX_HEADER_LIST_SIZE in terms of.
// That is the number node's `maxHeaderListSize` is compared against, measured on
// v26.12.1 with tools/probe-inbound-limits.js: a 4-field block whose names and values total 46
// octets is REFUSED under a limit of 48 (46 + 4*32 = 174), and for a 5-field block the line
// between served and refused falls between 87 and 93 decoded octets (250 - 5*32 = 90). The
// plain sum of the field octets is what h2lean compared, and it is 128 entry octets away from
// node's verdict for a four-field request: three of the measured blocks were served that node
// refuses. test/inbound-limits.test.js pins both sides of the line.
const ENTRY_OVERHEAD = 32;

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

// What a connection may make this session hold for answers it is not allowed to send. A body
// that flow control will not pass is parked on its stream until the peer opens the window, which is
// right per request and unbounded per connection: a client that never sends a WINDOW_UPDATE can
// make the server keep a live stream plus its unsent body for every HEADERS it puts on the wire.
// Measured with tools/probe-stream-concurrency.js -- 200 000 streams on one connection, a 14-byte
// response each, no credit ever granted -- the session held 195 319 live streams and 170 MB after a
// forced collection, i.e. 892 bytes per parked stream whose queue entry was 23 bytes: what costs
// here is the stream record, not its payload. So the charge has both terms. The ceiling is the
// same maxSessionMemory budget node uses for queued outbound bytes (node_http2.cc DoWrite):
// measured on v26.12.1 with 100 x 139837-byte responses, node served all 100 at m=1000 where a
// fixed 8 MiB ceiling refused 39, and the counts agree at m=1/10/100/1000 once the ceiling is
// the caller's option (the default is 10 MB). The socket-queue half of the retention is not
// counted because it is already bounded absolutely by MAX_OUT_BATCH above.
const STREAM_HOLD_CHARGE = 1024;

// Smallest payload that is worth queuing by reference instead of copying into the
// staging buffer. Below it the extra chunk in the writev batch costs more than the
// memcpy -- the break-even is measured at 4 KB (OPTIMIZATION.md item 15) -- and one
// frame at the default maxFrameSize of 16 384 is comfortably above it either way.
const BODY_MIN = 4096;

// First size of the staging buffer; doubled per frame that does not fit, so a batch of
// header blocks costs one allocation and one copy of each block.
const STAGE_MIN = 8192;
// Cap on the server-wide pool of completed staging buffers, so the memory retained
// for reuse is bounded independently of how many sessions the server accepts.
const MAX_STAGE_POOL = 32;

// Identifies the 9-octet head of an owned pair (a body at or above BODY_MIN that
// travels by reference): _frame tags its own allocation, so _purgeQueued can tell
// a pair head from a 9-octet staged chunk without guessing from the length.
const kOwnedHead = Symbol('ownedHead');

// Walks a staged region back into its frames. Everything a session stages -- _frame
// in its copy path, and _writeBlockAt's in-place header blocks -- is a sequence of
// whole 9-octet-headed frames, so the frame boundaries are always there for the
// walking; nothing in the write path records them, because the walk runs only when
// a purge is asked for. A region that does not walk answers null and the caller
// keeps the region untouched -- the old behaviour, never a corruption.
// readHeader()'s FH_* slots are module-global and shared with the read path
// (another connection's readHeader() in between would overwrite them), so the
// walk keeps its own locals. Flat quadruples, one [len, type, flags, sid] per frame.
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

// How long the teardown waits for the goodbye to reach the peer before the socket is
// taken away anyway. The FIN is queued behind whatever we wrote, so a peer that stopped
// reading would hold it forever -- node does not have that problem because its data sits
// inside nghttp2 until the window allows it, while h2lean hands it to the socket. The
// wait itself is what makes the difference between a closed connection and a reset
// (h2spec's http2/7), so it gets a bound of its own: one second is three orders of
// magnitude longer than the flush takes when the peer is reading.
const SOCKET_CLOSE_GRACE = 1000;

// ---- inbound request validation ---------------------------------------------
//
// RFC 9113 8.1, 8.2.2, 8.3 and 8.5 are not style advice. Whatever sits in front of us
// translates these fields into HTTP/1.1 one line at a time, and every rule below exists
// because a receiver on the far side of that translation can read a field differently
// than we do. That is request smuggling, and it is a named CVE family in this exact
// stack: CVE-2020-8287 (Node.js took the first of two copies of a header field and
// ignored the second). The frame-level pair of the same family -- a SETTINGS frame with
// an enormous number of entries (CVE-2020-11080) and a header block spread over an
// enormous number of CONTINUATION frames (CVE-2024-28182) -- is bounded by
// MAX_SETTINGS_ENTRIES and MAX_CONTINUATIONS just below.
//
// The reference for what is refused and how is nghttp2 -- the HTTP/2 stack node:http2
// embeds -- lib/nghttp2_http.c: check_pseudo_header(), http_request_on_header(),
// nghttp2_http_on_request_headers(). Every rule below was checked against a live
// node:http2 server, and the same matrix is asserted in test/request-validation.test.js,
// so this file mirrors measured behaviour rather than a reading of the RFC.
//
// Two different actions, and the distinction is deliberate:
//  * a pseudo-header that is missing, repeated, empty, unknown, out of order, or a
//    connection-specific / te / content-length violation -> RST_STREAM PROTOCOL_ERROR,
//    the stream never reaches the application. nghttp2 is strict here: "we are strict
//    for pseudo header field. One bad character should lead to fail".
//  * a *regular* field whose name contains a character that is not allowed, but is not
//    upper case -> the field is dropped and the stream lives. Measured on node: a name
//    of 'bad name' arrives as nothing, the handler still runs. nghttp2 calls this
//    NGHTTP2_ERR_IGN_HTTP_HEADER, with the comment that illegal regular headers float
//    around the public internet in quantity and killing a stream over one would break
//    sites. An upper-case name is NOT in that class: it is a hard error (also measured).
//  * a *regular* field whose VALUE carries a character that may not appear in a field
//    value -> the field is dropped and the stream lives, the same action as the name
//    case above. Measured on node, character by character (bench/micro/probe-value-matrix.js):
//    every control character but HTAB, and DEL, makes the field disappear while the
//    request is still served. The class is the one lib/headers.js refuses on the way
//    out, and the reason is the same: a value with a CR in it is a line two readers
//    may disagree about (CVE-2020-8287's class).
const TOKEN_RE = /^[!#$%&'*+\-.^_`|~0-9A-Za-z]+$/; // RFC 9110 9: method is a token
const SCHEME_RE = /^[A-Za-z][A-Za-z0-9+\-.]*$/; // RFC 3986 3.1
const NUM_RE = /^[0-9]+$/; // RFC 9110 8.6: Content-Length = 1*DIGIT
// 2^53 = 9007199254740992: past it a JS number stops distinguishing unit steps, and the
// content-length promise is consumed as one (stream._expLen = +promised, the octet
// accounting below compares against it). nghttp2 counts in int64 and serves anything up to
// INT64_MAX (parse_uint(), nghttp2_http.c), so this bound is a divergence, not a parity:
// measured on node (tools/probe-validation-parity.js), 9007199254740993 and 18 nines are
// served there and both are refused here. The hybrid, in nghttp2's own order: a digits-only
// string shorter than 16 holds at most 999999999999999 and is below the bound with no
// arithmetic (the common case); the zeros parse_uint() accepts are skipped next, because
// "000...0009007199254740992" and 16 zeros (value 0) are both served shapes (measured);
// 17 significant digits are already past the bound with no parse; exactly 16 go through a
// BigInt compare -- the only case arithmetic decides, and the slice keeps the BigInt off a
// padded giant. Verified against a BigInt oracle on 200 080 crafted and random digit
// strings with zero mismatches (tools/cl53-oracle.js); without the zero skip every padded
// form misclassifies.
const CL_53 = 9007199254740992n;
function clPast53(value) {
  const len = value.length;
  if (len < 16) {
    return false;
  }
  let start = 0;
  while (value.charCodeAt(start) === 48 /* 0 */) {
    start++;
  }
  const digits = len - start;
  if (digits !== 16) {
    return digits > 16;
  }
  return BigInt(value.slice(start)) > CL_53;
}
// RFC 9113 8.3.1 :authority is host/pport, i.e. URI authority syntax (RFC 3986 3.2). The
// character set is check_authority() in nghttp2_http.c -- "Same as the array in
// nghttp2_helper.c, but '@' is not allowed": userinfo is an HTTP/1.1 shape, and two stacks
// that disagree about who a request is for is the desync class. Measured on node
// (tools/probe-validation-parity.js): :authority with '@' is RST_STREAM(PROTOCOL_ERROR), a
// host with '@' is dropped -- the handler sees no such field -- while the request itself
// is served. host shares this predicate, and the drop stays at its call site below, which
// is what makes those two different actions out of one rule.
const AUTHORITY_RE = /^[A-Za-z0-9._~%!$&'()*+,;=:[\]-]+$/;
// check_path() in nghttp2_helper.c takes 0x21-0x7e and 0x80-0xff: no space, no control
// octet, no DEL. Measured on node (tools/probe-validation-parity.js): a space, 0x01, CR LF or
// 0x7f in :path is RST_STREAM(PROTOCOL_ERROR) before the handler runs, and the CR LF case
// is the smuggling shape itself -- a request line and a header line inside one field, the
// thing a downstream HTTP/1.1 translator breaks on (CVE-2020-8287's class). Every octet
// 0x80-0xff is in the class, including 0x8d (measured: served).
const PATH_BAD_RE = /[\u0000-\u0020\u007f]/;
// The value shape check_header_value_rfc9113() (nghttp2_http.c) applies to :protocol and to
// every regular field value alike: the character class of nghttp2_check_header_value() --
// no control octet but HTAB, no DEL -- plus the RFC 9113 edges, no leading or trailing
// SP/HTAB. On a regular field both halves are the ignore-rule (the field disappears, the
// stream lives); on :protocol it is the hard error.
const { VALUE_BAD_RE: RFC9113_VALUE_BAD_RE, VALUE_EDGE_WS_RE: RFC9113_EDGE_WS_RE } = hdr;
// check_scheme() flags http/https with memieq(), i.e. case-insensitively, and the flag is
// what turns the absolute-path rule on. Measured on node
// (tools/probe-validation-parity.js): ':scheme "HTTP"' with a relative :path is
// RST_STREAM(PROTOCOL_ERROR) while the absolute sibling is served, so the letter case of
// the two schemes decides the rule, not an exact match.
function schemeHttpLike(s) {
  if (s.length === 4) {
    return (s.charCodeAt(0) | 32) === 104 /* h */ && (s.charCodeAt(1) | 32) === 116 /* t */
      && (s.charCodeAt(2) | 32) === 116 /* t */ && (s.charCodeAt(3) | 32) === 112 /* p */;
  }
  if (s.length === 5) {
    return (s.charCodeAt(0) | 32) === 104 && (s.charCodeAt(1) | 32) === 116
      && (s.charCodeAt(2) | 32) === 116 && (s.charCodeAt(3) | 32) === 112
      && (s.charCodeAt(4) | 32) === 115 /* s */;
  }
  return false;
}
// Field names on an HTTP/2 connection must be lower case (RFC 9113 8.2.1). Split into
// two tests because the two halves have different consequences, see above.
const NAME_LOWER_RE = /^[!#$%&'*+\-.^_`|~0-9a-z]+$/;
const HAS_UPPER = /[A-Z]/;
// RFC 9113 8.2.2: connection-specific fields may not be sent in HTTP/2 at all. The same
// five names lib/headers.js refuses on the way out; kept separate because the action
// here is different (refuse the stream, not throw at the application).
const INBOUND_FORBIDDEN = new Set(['connection', 'keep-alive', 'proxy-connection',
  'transfer-encoding', 'upgrade']);

// The same trade OPTIMIZATION.md item 7 measured for VALID_NAMES (lib/headers.js):
// each validator above is a pure predicate of the string, so a string that passed
// once passes forever, and a bounded process-wide Set of passing strings beats
// re-running the regex on every request. Measured on these exact call sites
// (bench/micro/inbound-validate.js): a 14-line request walk costs ~380 ns of regex
// against ~70 ns cached, with every step winning -- the name pair ~27 ns per line,
// :authority ~17 ns per line and ~55 ns on a long authority, method and scheme ~8-11.
// The bound is the price guard: a peer that never repeats a string pays a Set miss
// on top of the regex forever and never grows the cache past it (the adversarial
// shapes in the bench hold the numbers; item 7 accepted the same trade for names).
// Only passing strings are ever cached, so the sets never hold a refused or dropped
// line and the refusal/drop decisions stay at the call sites below. The length cap
// is the memory guard: VALID_NAMES caches application-chosen names, but these sets
// are fed by the peer, and a header block may carry a legal ~100 KiB authority that
// would otherwise be retained for the life of the process; 1024 entries of at most
// 512 octets bound all four sets to ~2 MiB together. A longer string still
// validates, it just re-runs the regex every time. content-length is deliberately
// not cached: a body size is workload-shaped, repeats almost never, and the miss path
// (hash + regex) is then strictly worse than the plain NUM_RE test while the entries
// still occupy the bound (the rotating arms in bench/micro/inbound-validate.js).
const VALID_VALUE_MAX = 1024; // VALID_NAMES_MAX's number, same shape and reason
const VALID_VALUE_MAX_LEN = 512; // only strings this short are retained
const VALID_METHODS = new Set(); // TOKEN_RE values: :method
const VALID_SCHEMES = new Set(); // SCHEME_RE values: :scheme
// Shared by :authority and host, which validate the same predicate but refuse and
// drop respectively -- both actions stay at the call sites.
const VALID_AUTHORITIES = new Set(); // AUTHORITY_RE values
const VALID_INBOUND_NAMES = new Set(); // clean names: no upper case, NAME_LOWER_RE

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

// The rapid-reset budget: one token per inbound RST_STREAM, and a session that runs out
// is closed. CVE-2023-44487 ("HTTP/2 Rapid Reset", exploited in the wild in August through
// October 2023) is the shape this bounds: a client opens a stream and resets it
// immediately, in a loop. Every stream costs the server an allocation, a 'stream' event
// and a teardown, while the client pays one 13-octet frame -- and the concurrency limit
// does not bind, because no stream is ever left open long enough to count against it.
// Measured here before the fix: 3 000 open-and-reset pairs were all served, the handler
// fired 3 000 times and the connection never objected.
//
// The numbers are nghttp2's, which is what node:http2 ships (v1.57.0 added the mitigation;
// lib/nghttp2_session.c v1.70.0 session_update_stream_reset_ratelim() with
// NGHTTP2_DEFAULT_STREAM_RESET_BURST = 1000 and _RATE = 33 from lib/nghttp2_session.h):
// the bucket starts full, gains 33 tokens per *elapsed second* -- integer seconds, so a
// burst inside one second does not refill it -- drains one per reset, and on an empty
// drain the server sends GOAWAY(INTERNAL_ERROR). Server side only, as in nghttp2: the
// client is not the endpoint being exhausted.
//
// They are copied rather than invented, because they are the observable budget a peer has
// against node: measured on a live node:http2 server, 1 000 resets pass and the 1 001st is
// answered with GOAWAY last=<highest stream received> code=2. A client that is allowed
// that against node must not be throttled harder here, and one that exhausts node must not
// get more work out of us.
const RST_BURST = 1000;
const RST_RATE = 33; // tokens per second

// Unbounded-work-per-peer limits (SECURITY §8B): node bounds each of these,
// h2lean must do the same so a peer's budget against node is its budget here.
// Defaults are read off nghttp2 / node's util.js:
//   maxSessionInvalidFrames  — 1000 (kSessionMaxInvalidFrames, core.js:1155)
//   maxSessionRejectedStreams — 100 (kSessionMaxRejectedStreams, core.js:1161)
//   maxOutstandingPings      — 10 (initializeOptions, util.js)
//   maxOutstandingSettings   — 10 (nghttp2's pending-ACK budget; util.js clamps
//                             an explicit value to at least 1)
const DEFAULT_MAX_INVALID_FRAMES = 1000;
const DEFAULT_MAX_REJECTED_STREAMS = 100;
const DEFAULT_MAX_OUTSTANDING_PINGS = 10;
const DEFAULT_MAX_PENDING_SETTINGS_ACK = 10;

// maxSessionMemory is expressed in decimal megabytes by node's JS layer
// (util.js:279, MathMax(1, ...)) and multiplied by 1 000 000 by the C++ layer
// (node_http2.cc:210), whose default is 10 000 000 (node_http2.h:40).
const DEFAULT_MAX_SESSION_MEMORY = 10 * 1000 * 1000;
// node charges sizeof(Http2Stream) (360 octets compiled against v26.12.1), its
// own per-stream nghttp2 allocation, name.length + value.length + 32 per field
// and the full length of every queued output buffer (node_http2.cc:915/925,
// :2745, current_session_memory()). h2lean has none of those C++ objects, so it
// does not invent equivalents for them: it charges the JS bytes it actually
// holds -- the session's own buffers (HPACK scratch, split frame header, header
// block assembly and staging) plus the bodies streams park while the peer
// withholds credit. The trip point is therefore h2lean's real memory rather
// than node's; DIVERGENCES.md records the difference.
// nghttp2 answers a failed stream-open callback with this session error
// (node_http2.cc:1073-1085, NGHTTP2_ERR_CALLBACK_FAILURE). Measured on a live
// node 26 server: ERR_HTTP2_ERROR with this message on both 'sessionError' and
// the session's 'error', and GOAWAY(INTERNAL_ERROR) with empty debug data.
const CALLBACK_FAILURE = 'The user callback function failed';

// The error the invalid-frame budget dies of: node's OnInvalidFrame sets
// custom_recv_error_code_ = "ERR_HTTP2_TOO_MANY_INVALID_FRAMES" (node_http2.cc),
// whose message internal/errors defines as this string. Measured on a live
// node 26 server, both the sessionError and the killing frame's stream error
// carry it.
const TOO_MANY_INVALID_FRAMES = 'Too many invalid HTTP/2 frames';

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

// The idle-timeout callback. It takes the session as its argument because both
// the native setTimeout and FastTimer forward a timer argument to the callback,
// which is what lets setTimeout() allocate nothing per connection.
function onIdleTimeout(session) {
  session._idleTimer = null;
  // node's callTimeout: a write still parked on credit with bytes sent since
  // the last timeout check means data IS flowing, so the timer is refreshed
  // instead of firing (measured in timeout-large-write.test.js).
  if (session.state.outboundQueueSize > 0 &&
      session._dataSentBytes !== session._lastTimeoutSentBytes) {
    session._lastTimeoutSentBytes = session._dataSentBytes;
    const timer = idleSetTimeout(onIdleTimeout, session.timeout, session);
    if (timer.unref) {
      timer.unref();
    }
    session._idleTimer = timer;
    return;
  }
  session._lastTimeoutSentBytes = session._dataSentBytes;
  session.emit('timeout');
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

class Http2ServerSession extends EventEmitter {
  constructor(socket, options) {
    super();
    const opts = options || {};
    if (socket[kBoundSession] !== undefined) {
      const err = new Error('The socket is already bound to an Http2Session');
      err.code = 'ERR_HTTP2_SOCKET_BOUND';
      throw err;
    }
    socket[kBoundSession] = this;
    this._socket = socket;
    // Every deferred callback this session schedules runs through ONE route:
    // node's own tick queue (default) or the shared batched pump of
    // lib/fast-tick.js (`batchNextTick: true`). Mixing routes inside one
    // session would let a pump generation reorder against its own native
    // entries, so streams and the compat objects copy this reference.
    this._tick = fastTick.resolve(opts);
    // The one routed immediate -- the deferred auto-close of an unread upload --
    // uses this route: node's setImmediate by default, or the shared batched
    // pump of lib/fast-immediate.js (`batchImmediates: true`). Independent of
    // _tick; streams copy the reference so a generation never reorders against
    // a native entry of its own.
    this._immediate = fastImmediate.resolve(opts);
    // The public `socket` accessor builds node's safe Proxy lazily and caches it here;
    // close sets it to undefined so `session.socket` reads gone afterwards, as node does.
    this._proxySocket = null;
    // undefined until a server attaches itself; a performServerHandshake session has
    // no server, and node's `session.server` getter reads undefined there (core.js).
    this.server = undefined;
    this.type = 0; // NGHTTP2_SESSION_SERVER
    this.closed = false;
    this.destroyed = false;
    this.connecting = false;
    this._connectEmitted = false;
    // Derived from the socket in _start, once it is connected -- node's setupHandle
    // fills them then and its getters read undefined before that. Over h2c there is no
    // encryption and the protocol is 'h2c'; over h2s a peer that negotiated nothing
    // reports false rather than a name, which is h2 with prior knowledge on TLS.
    this.encrypted = undefined;
    this.alpnProtocol = undefined;
    // What the application sees. node keeps the received values in a private state object and
    // exposes them through getters that answer NO_ERROR / 0 when no GOAWAY has arrived
    // (`this[kState].goawayCode || NGHTTP2_NO_ERROR`), so `session.goawayCode` reads 0 on a live
    // connection rather than null. The nulls are kept here as _goawayCode because destroy()
    // needs to know whether the peer has said anything at all -- and node's `goawayCode` says
    // nothing about a teardown this side started, which is why destroy() does not write it.
    this._goawayCode = null;
    this._goawayLastStreamID = null;
    this.pendingSettingsAck = true;
    // node seeds a new stream's receive window from the initialWindowSize in effect at the
    // moment the stream opens: 65535 until our own SETTINGS is acked (the C++ default), then the
    // value we advertised. Measured on v26.12.1 with { initialWindowSize: 18 }: a HEADERS before
    // the ACK reports 65535 while one after it reports 18; the upshot is that a client which wrote
    // a default-window burst before our SETTINGS arrived is not punished for it. h2lean applies
    // opts.settings to localSettings at construction (the callback-side divergence documented at
    // settings()), so the pre-ACK default has to be tracked explicitly for this one window.
    this._settingsAcked = false;
    // node keeps the origin set in private state and exposes `session.originSet` through a getter
    // that returns a COPY of it -- or undefined unless the session is encrypted (measured on a live
    // node h2c server: `session.originSet` reads undefined there, whatever a peer sends). It is a
    // Set, seeded lazily by _initOriginSet (the same as node's initOriginSet).
    this._originSet = undefined;
    // node caps the ORIGIN-reception set at options.maxOriginSetSize (default 128) on the CLIENT
    // only: connect() assigns session[kMaxOriginSetSize], and a ServerHttp2Session never has it, so
    // its check `size >= undefined` is always false and a server never bounds what a peer drives it
    // to. Matching node means the same here -- a peer's budget against an h2lean server is its
    // budget against node (AGENTS.md 8B). The server default is therefore undefined; the client
    // constructor overrides it from options.
    this._maxOriginSetSize = undefined;
    // node's setupHandle, per session: the declared remote custom ids are imported first
    // (remoteCustomSettingsToBuffer), then options.settings re-runs through settings() --
    // validateSettings and the packer. A refused value therefore throws HERE, at accept,
    // uncaught in connectionListener, where node's throw lands (measured: a server
    // created with settings.customSettings {0: 5} dies on the first connection with the
    // uncaught RangeError; performServerHandshake throws out of the call the same way).
    checkRemoteCustomEntries(opts.remoteCustomSettings);
    checkSettings(opts.settings);
    this.localSettings = { ...OUR_DEFAULTS, ...opts.settings };
    // getSettings' mirror: maxHeaderSize always reports maxHeaderListSize, whether or not
    // the option bag named either. The alias (a numeric maxHeaderSize) moves the
    // ADVERTISED value only, in submissionValues: node's local bound for inbound header
    // lists is the options.maxHeaderListSize field, not the setting, and
    // localSettings.maxHeaderListSize is what the request loop reads as its guard.
    this.localSettings.maxHeaderSize = this.localSettings.maxHeaderListSize;
    // Which of those values the application asked for, in the order it asked for them, and only
    // those go on the wire. Measured on a live node server: created with no options its first
    // SETTINGS frame carries an EMPTY payload, and created with
    // settings {maxConcurrentStreams: 100, maxFrameSize: 32768} it advertises exactly those two
    // values in that order and no others -- the same rule is visible in node's internal
    // getDefaultSettings(), which emits a setting only when its flag bit is set.
    // The difference is not cosmetic. A number we advertise is a number a peer plans around, and
    // SETTINGS_MAX_CONCURRENT_STREAMS decides how hard implementations push a connection before
    // they count it as exceeded: h2spec sends the advertised limit plus one HEADERS frames, so
    // advertising the unlimited default turns its concurrency check into four billion streams.
    // Nothing is lost by keeping silent, because the local values still guard the inbound path, and
    // the one promise the old comment worried about -- push -- is kept by the frame rule, not by
    // the advertisement: a peer that sends PUSH_PROMISE gets GOAWAY(PROTOCOL_ERROR) in _onFrame.
    // The set is the membership of the INITIAL frame only: it is built from opts.settings
    // (server.updateSettings merges into the same object, so a session created later carries the
    // merged keys), while settings() submits only the entries the current call names -- node's
    // shape, measured on a live node server (two calls produced 5=32768 then 3=5) and pinned as
    // parity in test/settings-validation.test.js.
    this._advertised = new Set((opts.advertised !== undefined
      ? opts.advertised : Object.keys(opts.settings || {}))
      .map((k) => k === 'maxHeaderSize' ? 'maxHeaderListSize' : k)
      .filter((k) => ID_BY_SETTING[k] !== undefined));
    // The custom entries this side has SUBMITTED (accumulated for the view) and the
    // declared/received pair the peer's customs surface through (see _applySettings).
    this._customEntries = new Map();
    this._remoteCustomIds = new Set(opts.remoteCustomSettings || []);
    this._remoteCustomValues = new Map();
    // The initial submission is built once, where node's setupHandle runs it: the
    // advertised named values (alias-resolved), the option bag's customs folded in, the
    // section accumulated into the view, the packer checks throwing above at accept.
    // _sendSettings only writes what was built.
    const built = buildSubmission(submissionValues(opts.settings, this._advertised),
      opts.settings?.customSettings);
    this._initialSettings = built.body;
    // The server half applies named values immediately (the callback-side divergence
    // documented at settings()), so the fold conversions land the same way.
    for (let i = 0; i < built.ackValues.length; i += 2) {
      this.localSettings[built.ackValues[i]] = built.ackValues[i + 1];
    }
    this._addCustomEntries(built.rest);
    this.remoteSettings = { ...PEER_DEFAULTS };
    // connectionWindowSize is the connection-level RECEIVE window (validateSessionOptions
    // validates it at createServer/connect/handshake time). node reports the option as
    // effectiveLocalWindowSize even below the default, but the live window cannot shrink:
    // measured on v26.12.1, { connectionWindowSize: 1 } reports eff=1/local=65535 and
    // sends no WINDOW_UPDATE, while larger options raise both and announce the difference
    // with one WINDOW_UPDATE(stream 0) in _start().
    const connectionWindowSize = opts.connectionWindowSize === undefined
      ? 65535 : opts.connectionWindowSize;
    this.state = {
      // SETTINGS_INITIAL_WINDOW_SIZE is per-stream: it does not move either connection
      // window (measured at 'session' on the running binary with
      // { initialWindowSize: 16384 }); connectionWindowSize does.
      effectiveLocalWindowSize: connectionWindowSize,
      effectiveRecvDataLength: 0,
      nextStreamID: 2,
      localWindowSize: Math.max(65535, connectionWindowSize),
      lastProcStreamID: 0,
      remoteWindowSize: 65535,
      outboundQueueSize: 0,
      deflateDynamicTableSize: 0,
      inflateDynamicTableSize: 0
    };

    this._streams = new Map();
    // The pings this side sent and has not had answered, oldest first: one entry per PING
    // frame awaiting its pong. A queue rather than once('ping') listeners, because node keeps
    // outstanding pings in the C++ session rather than on the emitter and the event belongs to
    // the application: a listener per ping both competes with the application's own handler and
    // reaches MaxListeners after eleven unanswered pings (measured: node warns for none). The
    // queue order is node's answer rule too (lib/client/Http2ClientSession.js, _pingQ).
    this._pingQ = [];
    // Streams granted a WINDOW_UPDATE in the current read batch; only these need
    // their queued flag cleared at _endBatch(), not every live stream.
    this._wuStreams = [];
    // Unbounded-work-per-peer guards (SECURITY §8B): node bounds these, h2lean must too.
    // maxOutstandingPings defaults to 10 (initializeOptions, internal/http2/util.js).
    this._maxPingQ = typeof opts.maxOutstandingPings === 'number'
      ? opts.maxOutstandingPings : DEFAULT_MAX_OUTSTANDING_PINGS;
    // node's initializeOptions clamps an explicit maxOutstandingSettings to at
    // least 1; the C++ handle's SETTINGS submit returns false once that many
    // frames await an ACK, and core.js turns the refusal into this destroy.
    this._maxSettingsAck = typeof opts.maxOutstandingSettings === 'number'
      ? Math.max(1, opts.maxOutstandingSettings) : DEFAULT_MAX_PENDING_SETTINGS_ACK;
    // maxSettings: node reads the option without creation-time validation and clamps a
    // finite number to at least 1; anything else keeps the 32-entry default. Measured on
    // a live node server: 0/1/1.5 refuse a two-entry SETTINGS frame, while NaN, Infinity
    // and a string fall back to 32 and still refuse the 33rd entry.
    this._maxSettings = typeof opts.maxSettings === 'number' && Number.isFinite(opts.maxSettings)
      ? Math.max(1, opts.maxSettings) : MAX_SETTINGS_ENTRIES;
    // maxSessionInvalidFrames: count the HTTP-messaging refusals (a bad request field
    // list, a trailer block without END_STREAM) instead of letting them be free; the
    // first limit+1 are refused per stream, the next closes the connection
    // (nghttp2 kSessionMaxInvalidFrames, node OnInvalidFrame).
    this._invalidFrames = 0;
    this._maxInvalidFrames = typeof opts.maxSessionInvalidFrames === 'number'
      ? opts.maxSessionInvalidFrames : DEFAULT_MAX_INVALID_FRAMES;
    // maxSessionRejectedStreams: refuse new streams when concurrency/hold/memory limits hit;
    // close the connection once the peer has been refused this many times
    // (nghttp2 kSessionMaxRejectedStreams).
    this._rejectedStreams = 0;
    this._maxRejectedStreams = typeof opts.maxSessionRejectedStreams === 'number'
      ? opts.maxSessionRejectedStreams : DEFAULT_MAX_REJECTED_STREAMS;
    // node's inbound header-pair cap (initializeOptions, internal/http2/util.js):
    // 128 by default and clamped to four fields at the C layer, pseudo-headers
    // counted. A block over it is refused per stream with RST_STREAM(ENHANCE_YOUR_CALM),
    // measured on a live v26 server (cap 4: four fields accepted, five refused).
    this._maxHeaderListPairs = typeof opts.maxHeaderListPairs === 'number'
      ? Math.max(4, opts.maxHeaderListPairs) : 128;
    // maxSessionMemory: refuse a new stream with ENHANCE_YOUR_CALM when the
    // bytes this session actually holds cross the budget. Unlike node there is
    // no per-stream sizeof() charge: h2lean's accounting is the live byteLength
    // of its own buffers plus the bodies streams park without credit (the
    // _memUsed getter). A drained connection releases the parked bytes and can
    // open streams again.
    this._memLimit = typeof opts.maxSessionMemory === 'number'
      ? Math.max(1, opts.maxSessionMemory) * 1000000 : DEFAULT_MAX_SESSION_MEMORY;
    // nghttp2 charges queued outbound bytes against the SAME session budget that
    // bounds stream records and headers (node_http2.cc DoWrite / CanAddStream), so
    // the parked-body ceiling is the caller's maxSessionMemory, not a separate
    // fixed number. Measured on v26.12.1: 100 x 139837-byte responses at m=1000
    // all go out on node, while the fixed 8 MiB ceiling refused 39 of them; with
    // this ceiling the counts agree at m=1/10/100/1000 and the DoS guard stays.
    this._holdLimit = this._memLimit;
    // Outbound padding: node's C++ switch only acts on 0/1/2; every other
    // number is an unpadded session (measured on a live node 26 server).
    this._padding = opts.paddingStrategy === f.PADDING_ALIGNED ? f.PADDING_ALIGNED
      : opts.paddingStrategy === f.PADDING_MAX ? f.PADDING_MAX : f.PADDING_NONE;
    // The settings submissions this side sent and has not had answered, oldest first: one entry
    // per SETTINGS frame awaiting its ACK. Queue order is node's answer rule too (client-side
    // _settingsAcks). Each entry holds { cb, values } where values are the ackValues from
    // buildSubmission -- they are applied to localSettings when THIS submit's ACK arrives.
    this._settingsAcks = [];
    this._settingsPending = 0;
    this._decoder = new Decoder(this.localSettings.headerTableSize);
    // The two halves of the HPACK state, and neither is shared. Each one is bounded by
    // the SETTINGS of the endpoint that OWNS it: the decoder holds the table our peer
    // builds for us, so its ceiling is what WE advertised; the encoder builds the table
    // the peer will decode, so its ceiling is what THE PEER advertised (RFC 7541 4.2).
    // Blocks that depend on the encoder's indices are cached per session with them.
    this._encoder = new Encoder(this.remoteSettings.headerTableSize,
      this.localSettings.headerTableSize);
    this._blocks = new WeakMap();
    this._shapes = opts.shapeCache === false ? null : new Map();
    this._shapeEpoch = 0;
    this._shapeHits = 0;
    this._shapeMisses = 0;
    // shareHeaders: the application is handed a frozen headers object, and two
    // requests whose HPACK block is byte-identical get the SAME object. That
    // removes the per-request object construction for repeating requests; it
    // also means any write through req.headers is a mutation of other requests,
    // so everything the app receives is frozen and the setters throw
    // (OPTIMIZATION.md item 22 for both sides of the trade-off).
    this._share = opts.shareHeaders === true;
    // Default false: stream.respond() takes its sentHeaders snapshot from an
    // unfrozen object map inside the call, the way node's
    // prepareResponseHeadersObject does (internal/http2/core.js:2671). The
    // option restores the old getter-time view for every form (entry 11).
    this._lazySentHeaders = opts.lazySentHeaders === true;
    // Opt-in: read socket bytes into the server's one shared slab and hand out
    // borrowed views. null keeps node's stable per-read buffers and the public
    // "issued buffers stay valid" invariant (AGENTS.md 5). A Buffer here is the
    // slab itself, resolved once by the server (or by performServerHandshake
    // for its single session). It governs session-scoped borrows (split HEADERS
    // accumulation); the stream's borrowBuffers governs DATA delivery. With no
    // slab installed, a stream-level borrowBuffers = true alone has no effect.
    this._ephemeralBuffers = Buffer.isBuffer(opts.ephemeralBuffers)
      ? opts.ephemeralBuffers : null;
    this._strictSingle = strictSingleValueFields(opts);
    // Only an explicit boolean false relaxes the receive-side whitespace
    // check; every other value keeps it on (internal/http2/util.js option 12).
    this._strictWhitespace = opts.strictFieldWhitespaceValidation !== false;
    // node reads this option with a `typeof === 'number'` gate and no range check
    // (updateOptionsBuffer, internal/http2/util.js) into the binding's Uint32Array.
    // Measured on v26.12.1: a bound of 200.9 refuses exactly what 200 refuses, and -1
    // serves a 64 KiB trailer -- so the coercion is ToUint32, not a clamp.
    this._maxSendBlock = typeof opts.maxSendHeaderBlockLength === 'number'
      ? opts.maxSendHeaderBlockLength >>> 0 : MAX_SEND_BLOCK;
    // The server `origins` option: an array of origin strings the session announces with an ORIGIN
    // frame as soon as it is up, the way node's setupHandle does for type SERVER. Held raw; it is
    // validated by origin() at send time, so a bad entry surfaces on the session exactly as it
    // would through a direct session.origin() call.
    this._origins = opts.origins;
    // The compat layer needs the decoded field list as it came off the wire.
    // Copying it is a per-request allocation, so it only happens for servers
    // that actually listen for 'request'.
    this._wantRaw = opts.compat === true;
    // The compat entry point the accept path calls directly with the stable
    // field list (server.js _setupCompat); null on a session no server owns and
    // on a server whose application listens for 'stream' only -- the object is
    // then built for the 'stream' emit and the event chain delivers it.
    this._onStreamCompat = null;

    // Outbound frames go to the socket as one corked writev batch. A body is queued as
    // the buffers that already hold it -- a frame header and a view of the
    // application's buffer -- so assembling a response costs references rather than
    // memcpys. Everything else is copied into a staging buffer, because a hundred tiny
    // responses want one write each rather than two chunks apiece: node's write path
    // charges per chunk, and the staging buffer makes a batch ONE chunk. The shape,
    // the BODY_MIN threshold and the measurements behind it: OPTIMIZATION.md item 15.
    this._outQ = [];
    this._stage = null;
    this._stageLen = 0; // bytes of _stage not yet queued
    this._stageCap = STAGE_MIN; // size of the next staging buffer
    this._reuseBuffers = opts.reuseBuffers !== false;
    // The pool belongs to the server: a stage completed on one session can be reused
    // by another. performServerHandshake has no server and carries its own pool.
    // OPTIMIZATION.md item 69: this buys memory, not request-level time.
    this._pool = this._reuseBuffers
      ? (opts.stagingPool === undefined ? [] : opts.stagingPool) : null;
    // A net/TLS socket copies (or encrypts) the bytes at flush, so its write callback
    // is a real ownership boundary and a completed stage can be written into again.
    // A generic stream (stream.duplexPair, an accepted socket wrapped by the caller)
    // can push the very buffer we hand it to its peer and hold it until the peer
    // reads -- the callback then fires while the peer is still parsing, and a reused
    // stage would rewrite bytes already promised. Measured on a paused-duplexPair
    // server: 2 of 4 views were rewritten and the peer failed with ERR_HTTP2_ERROR
    // (frame larger than our advertised max frame size). Those sessions keep the old
    // allocate-per-batch path; TLSSocket is a net.Socket, so one check covers both.
    this._canPool = this._pool !== null && socket instanceof net.Socket;
    // _pending collects the full stage buffers of a batch; _returning is the batch
    // whose write callback is still owed, so only one list is in flight at a time.
    this._pending = [];
    this._returning = null;
    this._outLen = 0; // queued bytes the socket has not been given
    this._heldBytes = 0; // bytes of response parked on streams that lack credit
    // node's callTimeout suppresses a timeout while a write is in progress and
    // chunks were actually sent since the last check (core.js:2622-2644).
    this._dataSentBytes = 0;
    this._lastTimeoutSentBytes = 0;
    this._frozenLen = 0; // bytes handed over, callback still owed
    this._writing = false;
    // Where a stream's END_STREAM DATA frame sits in the not-yet-written outbound
    // queue, keyed by stream id. nghttp2 queues PUSH_PROMISE as a control frame and
    // its send cycle flushes control frames before DATA (nghttp2_session.c
    // nghttp2_session_send), so on node's wire a PUSH_PROMISE opened in the same turn
    // as the parent's end() -- upstream's respond({})/end()/pushStream() shape --
    // precedes the parent's END_STREAM. An nghttp2 client refuses a push whose parent
    // stream it already closed, i.e. one whose END_STREAM arrived first (measured:
    // PUSH_PROMISE before the parent's DATA/ES surfaces the push, the same frame after
    // it draws RST_STREAM(CANCEL) for the promised stream and no push event), so
    // sendPushPromise moves the parent's END_STREAM behind itself while the bytes are
    // still ours to reorder. Cleared when the batch leaves for the socket. Frames
    // already cut out of the queue wait in _esRequeue for the same reason.
    this._esMarkers = new Map();
    this._esRequeue = [];
    // Connection-level SEND window: the peer's 65535 until it grants more. The
    // connectionWindowSize option belongs to the RECEIVE side above -- applying it here
    // made remoteWindowSize echo our own choice instead of the peer's.
    this._connSendWin = PEER_DEFAULTS.initialWindowSize;
    this._prevInitialWin = PEER_DEFAULTS.initialWindowSize;
    this._connRecvUsed = 0; // consumed bytes owed back to the connection
    this._blocked = null; // streams waiting on credit

    // A frame that arrives in pieces delivers each read's payload as the view
    // node handed us, so the session holds no buffer of its own for a DATA
    // payload. The octets the session copies are the nine of a frame header that
    // a read split (the scratch below) and the bounded scratch of a straddling
    // control frame.
    this._fragHdr = Buffer.allocUnsafe(HEADER_LEN);
    this._frag = 0; // bytes of a straddling frame
    this._fragTarget = null;
    // A straddling DATA payload is NOT assembled: each read's slice of the
    // frame's data region is handed to the application inside that very read's
    // callback, and no array of pieces outlives it. Node does the same: its
    // payload reaches the application in the pieces it arrived in, not in one
    // piece per frame (measured with a frame whose payload was cut in two:
    // node's handler gets two chunks, tools/probe-chunking.js).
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
    // dispatches a frame its peer never sent. The same shape was measured on the client
    // with 8 sessions x 64 streams of 256 kB (bench/micro/probe-client-framedrop.js): a DATA frame
    // delivered as WINDOW_UPDATE/0 and one whole frame missing per affected stream. A
    // server sees it whenever two connections' reads interleave with a straddling inbound
    // frame -- a big request body on a busy listener is exactly that.
    this._fragType = 0;
    this._fragFlags = 0;
    this._fragSid = 0;
    // Per-frame state of a straddling payload, reset by _startFragFrame: the
    // payload range [from, to) that is delivered, the stream DATA credit was
    // taken from, whether the pad-length octet is still to come, how much of a
    // HEADERS prefix has been copied, and the bounded control-frame scratch.
    this._fragFrom = 0;
    this._fragTo = 0;
    this._fragStream = null;
    this._fragNeedPad = false;
    this._fragPrefixSeen = 0;
    this._fragCtrl = null;
    this._prefaceSeen = 0;
    // The peer's very first frame has to be its SETTINGS (see _allowFrame); the flag is
    // cleared the moment one frame has been judged, so the rule costs one boolean test per
    // frame header for the rest of the connection's life.
    this._firstFramePending = true;

    // The header block of a request, while it is being assembled. A block whose
    // frames all arrived whole is kept in one buffer (_hdr); a block with a frame
    // that straddled a read is kept as the views it arrived in (_hdrPieces).
    // _hdr above the STAGE_MIN floor goes back to the pool one setImmediate
    // after the block finishes -- the release-when-idle rule of item 92, so
    // one large block cannot pin its size for the session's lifetime
    // (_hdrShrinkQueued arms it; _finishHeaders re-arms after every block).
    this._hdr = null;
    this._hdrPieces = null;
    this._hdrLen = 0;
    this._hdrShrinkQueued = false;
    // The length of the header block fragment in the frame being read: the payload
    // without the pad length, the priority block and the padding. A padded frame
    // carries its padding at the END of the payload (RFC 9113 6.2), so the block
    // does not run to the end of it -- see _headersPrefix.
    this._hdrFrag = 0;
    this._hdrSid = -1;
    this._hdrFlags = 0;
    this._hdrCont = 0; // CONTINUATION frames in this block
    // The first octets of a HEADERS payload -- the pad length and the priority
    // block -- are at most six, and a payload that arrived in pieces has no
    // buffer to read them from: they are copied into this scratch.
    this._hdrPrefix = Buffer.allocUnsafe(6);

    // Rapid-reset token bucket, per connection. See RST_BURST/RST_RATE above; the state is
    // session data precisely because the budget is one peer's behaviour on one connection.
    // The second is fixed at construction so that a catch-up grant can only ever be the
    // time this connection has actually existed.
    this._rstTokens = RST_BURST;
    this._rstSec = (Date.now() / 1000) | 0;

    this._maxInboundSid = 0;
    // The next even stream id to reserve for a PUSH_PROMISE (RFC 9113 5.1.1: server-initiated
    // streams are even). Starts at 2; _allocPushSid increments by 2 and throws
    // ERR_HTTP2_OUT_OF_STREAMS when the 31-bit space is exhausted.
    this._nextPushSid = 2;
    // The highest id of a HEADERS frame this side has accepted -- nghttp2 opens the
    // stream in prep_frame, after the length, padding and priority checks but BEFORE
    // the block is decoded or any verdict on it is given, and its last-proc-stream-id
    // (which node reports as state.lastProcStreamID and puts in GOAWAY's last-stream
    // id) moves there. A GOAWAY sent for a frame refused after that point therefore
    // names the stream of the refused frame, measured on v26.12.1 for an undecodable
    // block and a header list over maxHeaderListSize (last=1 against h2lean's 0) --
    // the shape a client reads as its retry boundary, so a
    // lower id makes it resend a request that was already acted on. Control frames
    // never move it -- measured the same way: WINDOW_UPDATE, RST_STREAM and DATA
    // refused above the line all answer last=1, the served stream, on BOTH stacks --
    // and frames refused before the acceptance point (over max frame size, malformed
    // padding or priority, an even id) do not either: nghttp2 fails them before the
    // open. Only _fatal reads it; the idle-state rules below stay keyed on
    // _maxInboundSid, whose raise waits for the skip-record check (5.1.1) that must
    // see the line as it was when the frame arrived.
    this._reachedSid = 0;
    // Membership is a Set lookup, not a scan of the history arrays: a browser that opens and
    // resets streams in a loop keeps both histories full and every new frame used to pay for
    // 32 + 256 Array.includes probes. Set iteration is insertion order, so evicting the first
    // value is the same oldest-first trim the shift() did.
    this._refused = new Set();
    this._dropped = null; // ids a reset ended, newest last
    // Highest id ever put in any of the three histories. Stream ids only grow, so a fresh
    // id above this line cannot be in one of them and needs no lookup at all.
    this._maxGoneSid = 0;
    // ids whose message ended in the read batch being processed, see _dropStream. Cleared by the
    // next read: after this batch the stream has been answered and forgotten, and a frame for it
    // is 5.1's discard rather than its connection error -- which is exactly what node's verdict
    // for the same sequence does once the response has gone out (measured with GAP= in
    // tools/probe-inbound-limits.js, cases U1, U3, U8, U9).
    this._ended = new Set();
    this._open = true;
    this._closing = false;
    this._closeAfterWrite = false;
    this._closeEmitted = false;
    this._liveStreams = 0;
    this._goawaySent = false;
    this._idleTimer = null;
    this._inBatch = false;
    this._flushScheduled = false;
    this._flushSoon = () => {
      this._flushScheduled = false;
      this._flush();
    };
    // one closure per session, so that handing the staged bytes to the socket
    // costs no allocation per write
    this._onWrittenCb = () => this._onWritten();

    socket.on('error', (err) => this._onSocketError(err));
    socket.on('end', () => {
      // node has no socket 'end' teardown: its socketOnClose (core.js:3653)
      // sweeps live streams with NGHTTP2_CANCEL before closeSession destroys
      // the session. Here 'end' is the first half of that same close, so the
      // sweep has to precede the NO_ERROR destroy the next line performs.
      for (const stream of [...this._streams.values()]) {
        stream.close(CANCEL);
      }
      this.destroy(NO_ERROR);
    });
    // 'finish' means everything we wrote reached the OS, so the GOAWAY of a close() is never
    // cut off by a destroy -- but it is not the end of the session either. node keeps reading
    // until the PEER closes, which is what lets it receive and report the peer's answer to that
    // GOAWAY; the wait ends at the peer's FIN ('end' above) or at 'close'.
    socket.on('finish', () => {
      if (!this._closing) {
        this.destroy(NO_ERROR);
      }
    });
    socket.on('close', () => this._onSocketClose());
    // node's constructor takes the socket's Nagle and renegotiation settings here
    // (core.js), so a performServerHandshake socket gets them too -- attachSession
    // used to be the only place setNoDelay was called.
    if (typeof socket.setNoDelay === 'function') {
      socket.setNoDelay();
    }
    if (typeof socket.disableRenegotiation === 'function') {
      socket.disableRenegotiation();
    }
    // node defers setupHandle until the socket reports connected ("socket.connecting
    // || socket.secureConnecting", core.js). An accepted server socket always is; a
    // performServerHandshake socket may still be connecting, and under TLS the ALPN
    // verdict is not known until 'secureConnect'.
    if (socket.connecting || socket.secureConnecting) {
      this.connecting = true;
      const ev = socket instanceof tls.TLSSocket ? 'secureConnect' : 'connect';
      socket.once(ev, () => {
        this._start();
        if (!this.destroyed) {
          this._subscribeSocketData();
        }
      });
    } else {
      this._start();
    }
    this._subscribeSocketData();
  }

  // Drain any bytes buffered before we took over the read path, then either
  // install the slab adapter or keep node's ordinary 'data' subscription. A
  // still-connecting socket defers this to its connect/secureConnect callback:
  // the TLSWrap cannot take a user buffer before the handshake completes.
  _subscribeSocketData() {
    const socket = this._socket;
    if (socket.readableLength > 0) {
      // A caller may hand performServerHandshake a paused socket with the peer's preface
      // already buffered. node drains that buffer on the next tick (core.js constructor);
      // do the same, then subscribe. An accepted createServer socket has nothing buffered
      // here and takes the synchronous subscription below, the read path this file always had.
      this._tick(() => {
        if (this.destroyed) {
          return;
        }
        let buf;
        while (socket.readableLength > 0 && (buf = socket.read()) !== null) {
          this._onData(buf);
        }
        if (!this.destroyed) {
          this._attachOrSubscribe();
        }
      });
    } else {
      this._attachOrSubscribe();
    }
  }

  _attachOrSubscribe() {
    if (this.connecting) {
      // The TLSWrap cannot take a user buffer before the handshake; the
      // connect/secureConnect callback calls this again after _start().
      return;
    }
    if (this._ephemeralBuffers !== null) {
      const detach = attachRead(this._socket, (buf) => this._onData(buf),
        this._ephemeralBuffers);
      if (detach !== null) {
        this._detachRead = detach;
        return;
      }
    }
    this._socket.on('data', (d) => this._onData(d));
  }

  // The server session's setupHandle (node core.js): advertise our SETTINGS, fill the
  // encryption/ALPN getters and tell the application the session is up. 'connect' carries
  // (session, socket) and fires on the next tick so a listener attached after the
  // constructor still catches it -- at setup, before any peer octet, NOT when the preface
  // arrives (what this used to do, and what the old comment wrongly claimed node did).
  // Measured on v26.12.1 (tools/probe-handshake.js CASE1/CASE6): node fires it at setup
  // with both arguments, for createServer and performServerHandshake alike.
  _start() {
    if (this.destroyed) {
      // node still emits 'connect' for a session destroyed before its socket connected
      // (setupHandle's destroyed branch), so the handlers at least run and clear out.
      if (!this._connectEmitted) {
        this._connectEmitted = true;
        this._tick(() => this.emit('connect', this, this._socket));
      }
      return;
    }
    this.connecting = false;
    if (this._socket.encrypted) {
      this.encrypted = true;
      this.alpnProtocol = this._socket.alpnProtocol;
    } else {
      this.encrypted = false;
      this.alpnProtocol = 'h2c';
    }
    this._sendSettings();
    // node's setupHandle raises the connection-level receive window at start with exactly
    // one WINDOW_UPDATE on stream 0, right after the initial SETTINGS and before 'connect'
    // (measured on v26.12.1: option 1048576 -> increment 983041). The default and any
    // option at or below it cannot shrink a live window, so node sends nothing then.
    if (this.state.effectiveLocalWindowSize > 65535) {
      this._windowUpdate(0, this.state.effectiveLocalWindowSize - 65535);
      this._flush();
    }
    // node's setupHandle announces the server `origins` option with one ORIGIN frame -- server
    // sessions only, and only when the option is an array -- right after the initial SETTINGS and
    // before 'connect'. A bad entry throws out of origin() synchronously, from this connect
    // listener, which is an uncaught exception: measured against a live node server (a
    // non-URL origin option raises ERR_INVALID_URL that nothing catches), so this lets it stand.
    if (Array.isArray(this._origins)) {
      this.origin(...this._origins);
    }
    this._connectEmitted = true;
    this._tick(() => this.emit('connect', this, this._socket));
  }

  // ---- outbound queue --------------------------------------------------------
  // A payload reaches the socket either by reference or by copy, and the difference is
  // who owns the memory. `owned` says it may be kept by reference: the buffer is either
  // one this session allocated for the frame (SETTINGS, RST_STREAM, GOAWAY, PING) or a
  // view of what the application handed to stream.end(), which it may not mutate before
  // the bytes are on the wire -- the same guarantee node:http2 gives. Bodies above
  // BODY_MIN take that path and are never copied. Everything else travels by copy,
  // because it is a view into memory the next call rewrites -- the HPACK scratch block
  // in lib/headers.js -- and those payloads are tens of bytes.
  _frame(type, flags, sid, payload, owned) {
    const bodyLen = payload === null || payload === undefined ? 0 : payload.length;
    let len = bodyLen;
    // Only DATA and HEADERS carry padding (RFC 9113 6.1/6.2). node's nghttp2
    // callback selects the total padded payload length; the frame gets PADDED
    // and a leading pad-length octet only when the selection actually grew it.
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
        this._esMarkers.set(sid, { q0: this._outQ.length - 2, head });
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
        this._esMarkers.set(sid, { stage: true, off, len: HEADER_LEN + len });
      }
    }
    this._outLen += HEADER_LEN + len;
    if (!this._inBatch) {
      this._schedule();
    }
  }

  // Room in the staging buffer for n more bytes, committing what it holds to the queue
  // if it does not fit. A buffer that goes into _outQ is never written into again --
  // those bytes may already be on their way to the peer, which is exactly what the
  // copyWithin compaction used to have to dance around -- so a full buffer is handed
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
    // need -- the header block's assembly buffer takes the largest
    // (_takeHdr), and a big buffer is not consumed as a small stage. A
    // too-small pop is no longer dropped either: nothing leaves the pool
    // unless it is taken.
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

  _commit() {
    if (this._stageLen === 0) {
      return;
    }
    const chunk = this._stage.subarray(0, this._stageLen);
    // stage-marker forms point into the buffer that is about to leave; turn them into
    // buffer-relative ones so a later pushStream can still cut the frame out
    if (this._esMarkers.size) {
      for (const m of this._esMarkers.values()) {
        if (m.stage) {
          m.buf = chunk;
          m.stage = false;
        }
      }
    }
    this._outQ.push(chunk);
    this._pending.push(this._stage); // keep the whole buffer, for reuse after the write
    this._stage = null; // the queued bytes are not ours to write
    this._stageLen = 0;
  }

  // Frames produced outside a read batch -- a handler that answers from the
  // 'end' callback (which is a nextTick emission) or after an await -- would
  // otherwise sit in the queue until the next request arrived. Node drains the
  // tick queue before microtasks, so one microtask per batch still coalesces
  // everything produced in the same turn of the loop into a single write().
  _schedule() {
    if (this._flushScheduled) {
      return;
    }
    this._flushScheduled = true;
    queueMicrotask(this._flushSoon);
  }

  _flush() {
    // leaving a batch, whatever the reason: from here on frames are produced
    // outside a socket read and have to schedule their own write
    this._inBatch = false;
    this._writePending();
  }

  // Hands the queued frames to the socket. The batch is written corked, so the whole
  // of it goes out through one _writev -- both transports implement it (net.Socket's
  // own cork() bumps state.corked, which is what makes clearBuffer() take the vector
  // path), and that is what keeps a HEADERS + DATA + WINDOW_UPDATE batch in a single
  // TCP segment even though the frames were never concatenated into one buffer.
  //
  // Still only one batch at a time: the buffers we hand over belong to the socket
  // until the callback fires -- a TLS socket encrypts at flush time, which can be well
  // after the next socket read -- and an application that keeps writing to a buffer it
  // passed to stream.end() would otherwise change bytes already promised. The queue
  // fills up behind the outstanding write and the cap in sendData() defers streams for
  // lack of room, which _onWritten() restarts.
  _writePending() {
    if (this._outLen === 0) {
      return;
    }
    if (!this._open) {
      this._outQ = [];
      this._stage = null;
      this._stageLen = 0;
      this._outLen = 0;
      this._writing = false;
      this._esMarkers.clear();
      this._esRequeue = [];
      this._pending = [];
      this._returning = null;
      return;
    }
    if (this._writing) {
      return;
    }
    this._writing = true;
    this._commit();
    const batch = this._outQ;
    this._outQ = [];
    const buffers = this._pending;
    this._pending = [];
    this._returning = buffers;
    // from here the bytes belong to the socket; there is nothing left to reorder
    this._esMarkers.clear();
    // END_STREAM frames cut out for a push go last: nghttp2's cycle flushes control
    // frames before DATA, and this point -- after the staging buffer's commit -- is
    // the tail of whatever the turn produced
    if (this._esRequeue.length) {
      const tail = this._esRequeue;
      this._esRequeue = [];
      for (const t of tail) {
        // Two forms: { bytes } and { pair: [head, body] }. t.bytes is undefined for
        // the pair form, and undefined !== null, so a null test queues undefined and
        // socket.write() throws. Probe: end(Buffer.alloc(8192)) + pushStream() in one
        // turn, unfixed: ERR_INVALID_ARG_TYPE here, parent END_STREAM never on wire.
        if (t.pair !== undefined) {
          this._outQ.push(t.pair[0], t.pair[1]);
        } else {
          this._outQ.push(t.bytes);
        }
      }
    }
    this._frozenLen = this._outLen;
    this._outLen = 0;
    const socket = this._socket;
    if (batch.length === 1) {
      // the common case for a small response: everything the batch holds went into one
      // staging buffer, so there is nothing to coalesce and corking would only add a
      // round trip through the stream's own buffer (OPTIMIZATION.md item 16)
      socket.write(batch[0], this._onWrittenCb);
    } else {
      // one callback for the batch, put on its last chunk: writes complete in order, so
      // the last one is the point at which every buffer in it is the socket's no longer
      socket.cork();
      for (let i = 0; i < batch.length - 1; i++) {
        socket.write(batch[i]);
      }
      socket.write(batch[batch.length - 1], this._onWrittenCb);
      socket.uncork();
    }
  }

  _onWritten() {
    this._writing = false;
    // The callback is the ownership boundary: every buffer of the batch is the
    // socket's no longer, so _need can write into one of them again.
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
    this._frozenLen = 0;
    // Room in the queue is a reason to stall a stream, so its release is also a
    // reason to restart one: without this, a stream deferred for lack of room has
    // no event that ever looks at it again unless the peer also owes it credit.
    this._releaseAll();
    this._writePending();
    if (this._closeAfterWrite) {
      this._closeAfterWrite = false;
      this._maybeFinishClose();
    }
    // This is the one write-path re-check, and it is one-shot: only a predicate that
    // deferred because bytes were still in flight asks for it. Re-checking here on every
    // write costs seventeen event-order traces that agree with node; deferring the whole
    // look-over with setImmediate, the way node's stream teardown does, still costs seven.
    // Both failures were the socket being destroyed before the peer's answer was read.
    // A gracefully closing session now ends and resumes its socket instead, so the session's
    // 'close' waits for that answer and the traces keep node's order.
  }

  _sendSettings() {
    // Built in the constructor, where node's setupHandle re-runs settings() -- see the
    // initial-submission comment there. Only the write happens here.
    this._frame(SETTINGS, 0, 0, this._initialSettings, true);
    // The connection's own first SETTINGS occupies a pending-ACK slot, exactly
    // as it does in nghttp2 (the client half tracks it the same way).
    this._settingsPending++;
    this.pendingSettingsAck = true;
    this._flush();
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

  // Returns true when the block was refused, so the caller knows the wire state its
  // The single-scratch form of every outbound header block: prepare() reads the
  // caller's map (getters and all) BEFORE any room is reserved, then writePrepared()
  // writes the HPACK octets straight into this session's staging buffer. No module-level
  // scratch view, no subarray and no memcpy; the 9-octet frame headers are inserted in
  // place, from the last CONTINUATION backwards. END_STREAM rides on the first frame
  // even when CONTINUATIONs follow it (RFC 9113 6.2/5.1/8.1, measured on node's wire).
  // `prefixSid` adds PUSH_PROMISE's four-octet promised-id prefix; `priority` adds the
  // allowance node reserves on HEADERS only. `prep` lets a caller that already parsed
  // (respondWithFD, to keep its error handling around the parse) skip a second pass.
  // An over-estimate is refused at prep time, not thrown (nghttp2_session.c,
  // session_prep_frame): node emits 'frameError' and closes a turn later. Measured for
  // an oversize trailer on v26.12.1: frameError(1, 6, sid), rstCode 6, RST_STREAM(6)
  // then GOAWAY(0). OPTIMIZATION.md item 68.
  _writeBlockAt(sid, headers, opts, type, end, prefixSid, priority, prep) {
    if (prep === undefined) {
      prep = hdr.prepare(headers, opts, this);
    }
    if (prep.bound + (priority ? PRIORITY_SPECLEN : 0) > this._maxSendBlock) {
      if (type === PUSH_PROMISE) {
        this._refusePush(sid, prefixSid);
      } else {
        this._refuseBlock(sid, type);
      }
      return true;
    }
    this.state.deflateDynamicTableSize = this._encoder.size;
    const max = this.remoteSettings.maxFrameSize;
    const prefix = prefixSid === undefined ? 0 : 4;
    const cap = prep.hit === undefined ? prep.cap : prep.hit.bytes.length;
    const frames = Math.max(1, Math.ceil((prefix + cap) / max));
    if (this._padding !== f.PADDING_NONE) {
      // Padding is opt-in, so the in-place single-stage layout is left to the
      // common path: a padded frame needs a leading pad-length octet and a
      // zero tail inserted into every frame of the block, which cannot be done
      // by shifting the already-written CONTINUATION headers. Encode into one
      // owned buffer and let _frame() pad each HEADERS/CONTINUATION on the way
      // out (CONTINUATION itself is not padding-eligible in RFC 9113 6.3).
      const raw = Buffer.allocUnsafe(prefix + cap);
      if (prefix !== 0) {
        raw.writeUInt32BE(prefixSid, 0);
      }
      const rawLen = hdr.writePrepared(prep, this, raw, prefix);
      const count = Math.max(1, Math.ceil(rawLen / max));
      for (let i = 0; i < count; i++) {
        const take = Math.min(rawLen - i * max, max);
        let bits = 0;
        if (count === 1) {
          bits = F_END_HEADERS | (end ? F_END_STREAM : 0);
        } else if (i === 0) {
          bits = end ? F_END_STREAM : 0;
        } else if (i === count - 1) {
          bits = F_END_HEADERS;
        }
        this._frame(i === 0 ? type : f.CONTINUATION, bits, sid,
          raw.subarray(i * max, i * max + take), true);
      }
      return false;
    }
    this._need(HEADER_LEN + prefix + cap + HEADER_LEN * (frames - 1));
    const dst = this._stage;
    const off = this._stageLen;
    if (prefix !== 0) {
      dst.writeUInt32BE(prefixSid, off + HEADER_LEN);
    }
    const payloadOff = off + HEADER_LEN + prefix;
    const payloadEnd = hdr.writePrepared(prep, this, dst, payloadOff);
    const n = payloadEnd - payloadOff + prefix;
    const used = Math.max(1, Math.ceil(n / max));
    if (used === 1) {
      writeHeader(dst, off, n, type, F_END_HEADERS | (end ? F_END_STREAM : 0), sid);
    } else {
      // The first payload octet is the prefix, not the HPACK block: every later
      // frame starts max octets after the FIRST frame's payload, which is prefix
      // octets earlier than payloadOff.
      const bodyStart = payloadOff - prefix;
      for (let i = used - 1; i >= 1; i--) {
        const src = bodyStart + i * max;
        const stop = Math.min(payloadEnd, src + max);
        dst.copyWithin(src + i * HEADER_LEN, src, stop);
      }
      for (let i = 0; i < used; i++) {
        const take = Math.min(n - i * max, max);
        const flags = i === 0 ? (end ? F_END_STREAM : 0)
          : (i === used - 1 ? F_END_HEADERS : 0);
        writeHeader(dst, off + i * (HEADER_LEN + max), take,
          i === 0 ? type : CONTINUATION, flags, sid);
      }
    }
    const total = HEADER_LEN * used + n;
    this._stageLen = off + total;
    this._outLen += total;
    if (!this._inBatch) {
      this._schedule();
    }
    return false;
  }

  // `prep` is the optional plan the caller already made with hdr.prepare() when it
  // needed the response status before framing the block (a bodyless 204/205/304
  // ends the local half inside respond()). Passing it through keeps that call to
  // one parse of the caller's header object.
  sendHeadersAt(sid, headers, opts, end, prep) {
    return this._writeBlockAt(sid, headers, opts, HEADERS, end, undefined, true, prep);
  }

  // node's onFrameError (internal/http2/core.js): the emitter is the stream while the
  // session still holds it and the session otherwise, 'frameError' goes out synchronously,
  // and the close is deferred a turn -- node's own comment says the delay is there to let
  // a GOAWAY already in flight arrive first. `stream.close(code)` is guarded by `closed`,
  // so a stream that finished on its own terms keeps its own rstCode: measured, an
  // oversize *informational* block is refused and the final response still goes out and
  // closes the stream with NO_ERROR before this runs.
  _refuseBlock(sid, type) {
    const stream = this._streams.get(sid);
    if (stream !== undefined) {
      stream.emit('frameError', type, FRAME_SIZE_ERROR, sid);
    } else {
      this.emit('frameError', type, FRAME_SIZE_ERROR, sid);
    }
    setImmediate(() => {
      if (stream !== undefined && !stream.closed) {
        stream._destroy(FRAME_SIZE_ERROR, true, streamErrorOf(FRAME_SIZE_ERROR));
      }
      this.close();
    });
  }

  // The PUSH_PROMISE half of the same refusal, and the one place the whole verdict is
  // deferred rather than just the close: pushStream hands its callback to process.nextTick
  // (core.js:3048), so node's 'frameError' -- emitted from the send loop, after that tick --
  // is measured to arrive AFTER the callback ran with no error. Emitting it here
  // synchronously would put it first. The promised stream does not exist yet either:
  // pushStream constructs it after this call returns, which is another reason the lookup
  // has to wait for the turn.
  _refusePush(parentSid, promisedSid) {
    // The parent is captured now, not in the deferred turn: node's onFrameError looks it
    // up while the send loop runs, and its own close is still pending then, so the
    // 'frameError' lands on the parent stream even though that stream finishes with
    // NO_ERROR a moment later. h2lean's server stream leaves _streams at its close, which
    // here happens synchronously inside the application's end() -- a lookup in the
    // setImmediate would miss it and emit on the session instead (measured).
    const parent = this._streams.get(parentSid);
    setImmediate(() => {
      (parent === undefined ? this : parent)
        .emit('frameError', PUSH_PROMISE, FRAME_SIZE_ERROR, parentSid);
      const pushed = this._streams.get(promisedSid);
      if (pushed !== undefined && !pushed.closed) {
        pushed._destroy(INTERNAL_ERROR, true, streamErrorOf(INTERNAL_ERROR));
      }
      this.close();
    });
  }

  // Reserve the next even stream id for a PUSH_PROMISE. RFC 9113 5.1.1: server-initiated
  // streams use even ids; the 31-bit space is exhausted at 2^31-1 (the R bit is not an id).
  // node: nghttp2_session_get_next_stream_id returns NGHTTP2_ERR_STREAM_ID_NOT_AVAILABLE,
  // which core.js maps to ERR_HTTP2_OUT_OF_STREAMS.
  _allocPushSid() {
    const sid = this._nextPushSid;
    if (sid > 0x7fffffff) {
      throw errorOf('ERR_HTTP2_OUT_OF_STREAMS', 'No stream ID is available');
    }
    this._nextPushSid += 2;
    return sid;
  }

  // PUSH_PROMISE frame (RFC 9113 6.6): the payload is a 4-octet promised stream id (R=0)
  // followed by the header block fragment. The frame rides on the PARENT stream id (odd);
  // the promised id inside the payload is even. CONTINUATION split mirrors sendHeaders,
  // with the first frame carrying the 4-octet prefix and the block fragment that fits.
  // Returns true when the block was refused, so pushStream can mark the promised stream
  // before its callback runs (the same contract sendHeaders has with respond()).
  sendPushPromise(parentSid, promisedSid, headers) {
    // nghttp2's send cycle flushes control frames before DATA, so a PUSH_PROMISE
    // opened in the same turn as the parent's end() rides ahead of the parent's
    // END_STREAM on node's wire. An nghttp2 client refuses a push whose parent is
    // already closed -- the RST(CANCEL) measured in the marker comment above -- so
    // the parent's not-yet-written END_STREAM moves behind the promise frames here.
    // After the batch leaves for the socket (_writePending clears the markers) the
    // stream is closed nghttp2-side too and pushStream no longer reaches this line.
    const es = this._esMarkers.get(parentSid);
    let esBytes = null;
    let esPair = null;
    if (es) {
      this._esMarkers.delete(parentSid);
      if (es.buf !== undefined) {
        const i = this._outQ.indexOf(es.buf);
        if (i !== -1) {
          const b = es.buf;
          esBytes = b.subarray(es.off, es.off + es.len);
          // split the shared buffer so the frame can leave as its own entry
          const parts = [];
          if (es.off > 0) {
            parts.push(b.subarray(0, es.off));
          }
          if (es.off + es.len < b.length) {
            parts.push(b.subarray(es.off + es.len));
          }
          this._outQ.splice(i, 1, ...parts);
        }
      } else if (es.stage) {
        esBytes = Buffer.allocUnsafe(es.len);
        f.copyInto(esBytes, 0, this._stage, es.off, es.off + es.len);
        this._stage.copyWithin(es.off, es.off + es.len, this._stageLen);
        this._stageLen -= es.len;
      } else {
        const i = this._outQ.indexOf(es.head);
        if (i !== -1) {
          esPair = this._outQ.splice(i, 2);
        }
      }
      if (esBytes !== null || esPair !== null) {
        this._esRequeue.push(esBytes !== null ? { bytes: esBytes } : { pair: esPair });
      }
    }
    // The prep-time estimate node uses has no priority allowance on PUSH_PROMISE
    // (session_estimate_headers_payload passes 0), so _writeBlockAt is called with
    // priority=false. Measured on v26.12.1 with a push of
    // {':path':'/pushed', ':authority':'a', 'x-big':'X'.repeat(n)} -- node fills
    // :method and :scheme, so five fields and an estimate of 121+n: under a bound of
    // 150 n=29 is pushed and n=30 is refused, and under the default n=65415 / 65416
    // (test/outbound-bound.test.js). The refusal lands on the PARENT's 'frameError'
    // and closes the PROMISED stream with INTERNAL_ERROR while the parent's own answer
    // still goes out: nghttp2_session_close_stream(promised_sid, NGHTTP2_INTERNAL_ERROR).
    // The promised id is written as the four-octet prefix of the first frame; the rest
    // of the block is split into CONTINUATIONs by _writeBlockAt.
    return this._writeBlockAt(parentSid, headers, { request: true },
      PUSH_PROMISE, false, promisedSid, false);
  }

  // Remove a not-yet-committed END_STREAM frame that _frame staged for sid, the
  // stage-form half of the pushStream cut above: the frame has not left in a batch,
  // so a trailer added after end() can supersede it (stream._recallStagedEnd). False
  // when there is no marker, or the frame already moved into the queue or onto the
  // wire -- past that point the octets are gone and the caller keeps its state.
  // While stream._esStaged is set the marker is always in the stage form: the frame
  // is staged by compat's end(), whose caller may only run its own synchronous turn
  // and nextTicks before the 'wantTrailers' tick -- write() after end() throws and
  // pushStream cuts its own END_STREAM -- and the flush that would commit the stage
  // is a microtask behind both of those.
  _cutStagedES(sid) {
    const es = this._esMarkers.get(sid);
    if (es === undefined || !es.stage) {
      return false;
    }
    this._esMarkers.delete(sid);
    this._stage.copyWithin(es.off, es.off + es.len, this._stageLen);
    this._stageLen -= es.len;
    this._outLen -= es.len;
    return true;
  }

  // Returns the connection-window octets a dropped DATA frame was charged: the
  // peer will never account octets it never receives, and a purge that forgot
  // the refund would leak the window one dead stream at a time until the
  // connection stalled. Only the data octets were charged (padding is added
  // after the window charge), so only they come back.
  _purgeRefund(len, flags, pad) {
    this._connSendWin += (flags & F_PADDED) !== 0 ? len - 1 - pad : len;
  }

  // Carves the frames of dead streams out of the outbound queue -- the way out
  // of the bind the staging design puts a purge in. One committed chunk of _outQ
  // holds the frames of every stream that wrote while the batch was open, so a
  // "these streams are dead" event (a GOAWAY that refuses them, a teardown that
  // retires streams) cannot reach their frames through the queue, and uncork()
  // would fly the whole mixed batch out. The batch is still a frame sequence,
  // though, and every frame names its stream, so the boundaries are walked back
  // out of the bytes (walkStagedFrames) and only the dead streams' frames are
  // taken out: the live staging buffer is compacted in place with the same
  // copyWithin surgery _cutStagedES performs, and a committed chunk is
  // re-sliced into its kept ranges, the same subarray split sendPushPromise
  // performs on it. Kept frames keep their order, a dropped DATA returns its
  // window (_purgeRefund), and nothing here runs on the write path -- a purge
  // is asked for only by a stream-death event, and a region that does not walk
  // as whole frames is kept untouched, which is the old behaviour and never a
  // corruption. Frames already handed to the socket (the in-flight batch,
  // _returning) belong to the socket -- past recall for everyone, node
  // included; only _outQ and the live _stage are carved.
  //
  // Nothing calls this from inside the session's own flow yet: the server has
  // no GOAWAY-refusal rule of its own to wire it to (its streams are the
  // peer's), so the natural callers are the teardown paths an application
  // drives -- session.close()'s drain, a shutdown that retires streams, an
  // aborted request whose answer is staged but not yet sent. The client wires
  // its own refusal (Http2ClientSession _onGoaway), which is the measured
  // shape this was built against.
  _purgeQueued(dead) {
    const max = this.remoteSettings.maxFrameSize;
    let dropped = 0;
    // dead streams' END_STREAM markers go with their frames, and the markers
    // that stay have to ride the surgery below
    if (this._esMarkers.size !== 0) {
      for (const [msid] of this._esMarkers) {
        if (dead.has(msid)) {
          this._esMarkers.delete(msid);
        }
      }
    }
    if (this._stage !== null && this._stageLen > 0) {
      const frames = walkStagedFrames(this._stage, this._stageLen, max);
      if (frames !== null && frames.length !== 0) {
        const plan = purgePlan(frames, dead);
        let dst = 0;
        let src = 0;
        for (let i = 0; i < plan.length; i++) {
          const total = HEADER_LEN + frames[(i << 2)];
          if (plan[i] !== 0) {
            if (frames[(i << 2) + 1] === DATA) {
              this._purgeRefund(frames[(i << 2)], frames[(i << 2) + 2],
                this._stage[src + HEADER_LEN]);
            }
            dropped += total;
          } else {
            if (dst !== src) {
              this._stage.copyWithin(dst, src, src + total);
            }
            dst += total;
          }
          src += total;
        }
        if (dropped !== 0 && this._esMarkers.size !== 0) {
          // stage-form markers move down by however many dead octets left the
          // buffer ahead of them; every marker that survives is in a kept frame
          const shiftAt = (off) => {
            let sh = 0;
            let p = 0;
            for (let i = 0; i < plan.length; i++) {
              const total = HEADER_LEN + frames[(i << 2)];
              if (off < p + total) {
                return sh;
              }
              if (plan[i] !== 0) {
                sh += total;
              }
              p += total;
            }
            return sh;
          };
          for (const mk of this._esMarkers.values()) {
            if (mk.stage === true) {
              mk.off -= shiftAt(mk.off);
            }
          }
        }
        this._stageLen = dst;
      }
    }
    const out = this._outQ;
    this._outQ = [];
    for (let i = 0; i < out.length; i++) {
      const e = out[i];
      if (e[kOwnedHead] === true) {
        // an owned pair: the head is the whole frame header, the entry behind
        // it is the body, and the two leave or stay together
        const len = (e[0] << 16) | (e[1] << 8) | e[2];
        const type = e[3];
        i++; // the body, kept or dropped as one frame with the head
        if (purgeableType(type) && dead.has(e.readUInt32BE(5) & 0x7fffffff)) {
          if (type === DATA) {
            this._purgeRefund(len, e[4], out[i][0]);
          }
          dropped += HEADER_LEN + len;
        } else {
          this._outQ.push(e, out[i]);
        }
        continue;
      }
      const frames = walkStagedFrames(e, e.length, max);
      if (frames === null || frames.length === 0) {
        this._outQ.push(e); // not a walked region: keep the whole chunk
        continue;
      }
      const plan = purgePlan(frames, dead);
      let cut = false;
      let src = 0;
      const parts = [];
      for (let j = 0; j < plan.length; j++) {
        const total = HEADER_LEN + frames[(j << 2)];
        if (plan[j] !== 0) {
          if (frames[(j << 2) + 1] === DATA) {
            this._purgeRefund(frames[(j << 2)], frames[(j << 2) + 2],
              e[src + HEADER_LEN]);
          }
          dropped += total;
          cut = true;
        } else {
          parts.push(e.subarray(src, src + total));
        }
        src += total;
      }
      if (!cut) {
        this._outQ.push(e);
        continue;
      }
      this._outQ.push(...parts);
      // buffer-form markers pointing into the re-sliced chunk follow their
      // frame: the part that carries it keeps the marker, a dropped frame took
      // its marker's stream with it (those were deleted above)
      if (this._esMarkers.size !== 0) {
        for (const [msid, mk] of this._esMarkers) {
          if (mk.buf !== undefined && mk.buf === e) {
            let found = null;
            for (let j = 0; j < parts.length; j++) {
              const p = parts[j];
              if (p.byteOffset <= mk.off && mk.off + mk.len <= p.byteOffset + p.length) {
                found = p;
                break;
              }
            }
            if (found === null) {
              this._esMarkers.delete(msid);
            } else {
              mk.off -= found.byteOffset;
              mk.buf = found;
            }
          }
        }
      }
    }
    // the END_STREAM frames cut out for a push ride the purge with their streams
    if (this._esRequeue.length !== 0) {
      const keep = [];
      for (const t of this._esRequeue) {
        if (t.pair !== undefined) {
          const h = t.pair[0];
          const len = (h[0] << 16) | (h[1] << 8) | h[2];
          if (purgeableType(h[3]) && dead.has(h.readUInt32BE(5) & 0x7fffffff)) {
            if (h[3] === DATA) {
              this._purgeRefund(len, h[4], t.pair[1][0]);
            }
            dropped += HEADER_LEN + len;
          } else {
            keep.push(t);
          }
        } else {
          const tframes = walkStagedFrames(t.bytes, t.bytes.length, max);
          if (tframes !== null && tframes.length === 4
            && purgeableType(tframes[1]) && dead.has(tframes[3])) {
            if (tframes[1] === DATA) {
              this._purgeRefund(tframes[0], tframes[2], t.bytes[HEADER_LEN]);
            }
            dropped += HEADER_LEN + tframes[0];
          } else {
            keep.push(t);
          }
        }
      }
      this._esRequeue = keep;
    }
    if (dropped !== 0) {
      this._outLen -= dropped;
      this.state.remoteWindowSize = this._connSendWin;
    }
  }

  // Writes DATA within the stream and connection windows. Returns true when
  // everything went out; false means the caller should wait for WINDOW_UPDATE.
  sendData(stream, buf, end) {
    if (stream._blockRefused) {
      // Nothing this stream submits reaches the wire any more (_refuseBlock above), but
      // the application's end() still happened and has to be recorded -- node's 'aborted'
      // turns on `_writableState.ending`, not on the octets going out.
      if (end) {
        stream._endLocalSide();
      }
      return false;
    }
    if (stream._queued !== null) { // preserve order behind a stall
      if (buf.length > 0) {
        stream._queued.push(buf);
        this._heldBytes += buf.length;
      }
      if (end) {
        stream._endQueued = true;
      }
      return false;
    }
    const total = buf.length;
    const max = this.remoteSettings.maxFrameSize;
    let off = 0;
    while (off < total) {
      // Room in the queue is a third limit next to the two windows. Without it every
      // stream produced its whole body while one write was still in flight, because
      // _flush() cannot do anything while writing: 64 connections serving 256 KB
      // responses staged 16 MB each, put 8 MB into a single write(), and moved
      // 251 KB per request through the compaction that has just been removed.
      const room = Math.min(this._connSendWin, stream._sendWin,
        MAX_OUT_BATCH - this._outLen - HEADER_LEN);
      const take = Math.min(room, max, total - off);
      if (take <= 0) {
        break;
      }
      const last = end && off + take === total;
      // owned: a view of the application's buffer, which is not copied any more. A frame
      // that takes the whole body needs no view at all -- `take === total` is only
      // reachable at off === 0, since take is bounded by total - off -- and the view object
      // is the ~28 ns item 57 prices. The same skip the pump in lib/server/Http2ServerStream.js and the
      // client's `_pending` loop already make.
      this._frame(DATA, last ? F_END_STREAM : 0, stream.id,
        take === total ? buf : buf.subarray(off, off + take), true);
      this._connSendWin -= take;
      stream._sendWin -= take;
      this._dataSentBytes += take;
      off += take;
    }
    const done = off >= total;
    // an empty body still owes the peer END_STREAM; go through _frame() so that
    // a response finished outside a read batch also gets its write scheduled
    if (done && end && total === 0) {
      this._frame(DATA, F_END_STREAM, stream.id, null);
    }
    if (!done) {
      stream._queued = [buf.subarray(off)];
      this._heldBytes += total - off;
      if (end) {
        stream._endQueued = true;
      }
      if (this._blocked === null) {
        this._blocked = new Set();
      }
      this._blocked.add(stream);
      this.state.outboundQueueSize = this._blocked.size;
    } else if (end) {
      stream._endLocalSide();
    }
    this.state.remoteWindowSize = this._connSendWin;
    if (this._outLen >= 32 * 1024) {
      this._flush();
    }
    return done && this._connSendWin > 0 && stream._sendWin > 0;
  }

  sendRst(sid, code) {
    // RFC 9113 6.4: the RST_STREAM payload is exactly the 4-octet error code. The
    // old optional reason tail wrote an illegal frame any strict peer must answer
    // with FRAME_SIZE_ERROR -- this stack's own client refuses it that way
    // (test/inbound-limits.test.js pins the rule).
    const body = Buffer.allocUnsafe(4);
    body.writeUInt32BE(code >>> 0, 0);
    this._frame(RST_STREAM, 0, sid, body, true);
  }

  sendGoaway(lastStreamID, code, reason) {
    // Writing a GOAWAY is not an event: node emits 'goaway' only when one is RECEIVED
    // (internal/http2/core.js:769, and the comment above Http2Session.prototype.goaway says
    // "sending a goaway frame has no other effect"), so the application's 'goaway' listener is
    // the peer's decision, never our own. Announcing our own here made a listener fire on a
    // shutdown it had no part in.
    // node's validateBuffer admits Buffer and any TypedArray/DataView as opaqueData and
    // nghttp2 writes its bytes verbatim (measured v26.12.1). Keep the older string form
    // accepted here too -- callers on this stack already use it.
    let opaque;
    if (reason !== undefined && reason !== null) {
      opaque = ArrayBuffer.isView(reason)
        ? Buffer.from(reason.buffer, reason.byteOffset, reason.byteLength)
        : Buffer.from(String(reason), 'latin1');
    }
    const tail = opaque === undefined ? 0 : opaque.length;
    const body = Buffer.allocUnsafe(8 + tail);
    body.writeUInt32BE(lastStreamID >>> 0, 0);
    body.writeUInt32BE(code, 4);
    if (tail) {
      opaque.copy(body, 8);
    }
    this._frame(GOAWAY, 0, 0, body, true);
    this._goawaySent = true;
  }

  _windowUpdate(sid, inc) {
    if (inc <= 0) {
      return;
    }
    this._need(HEADER_LEN + 4);
    const off = this._stageLen;
    writeHeader(this._stage, off, 4, WINDOW_UPDATE, 0, sid);
    this._stage.writeUInt32BE(inc, off + HEADER_LEN);
    this._stageLen = off + HEADER_LEN + 4;
    this._outLen += HEADER_LEN + 4;
    // same rule as _frame(): a credit released between batches has to reach the
    // socket by itself, or the sender waits for a window update we never wrote
    if (!this._inBatch) {
      this._schedule();
    }
  }

  // ---- inbound ----------------------------------------------------------------
  _onData(chunk) {
    const n = chunk.length;
    let i = 0;
    this._inBatch = true;
    // dropped, not length-cleared -- reassignment measures cheaper than the
    // right-trim the length store does (OPTIMIZATION.md item 38)
    this._ended = new Set(); // the last batch's finished streams are no longer here
    this._touchIdleTimer();

    if (this._prefaceSeen < PREFACE_LEN) {
      const take = Math.min(PREFACE_LEN - this._prefaceSeen, n);
      const expected = f.PREFACE.subarray(this._prefaceSeen, this._prefaceSeen + take);
      if (!chunk.subarray(0, take).equals(expected)) {
        return this._fatal(PROTOCOL_ERROR, 'Received bad client magic byte string',
          'ERR_HTTP2_ERROR', '', -903);
      }
      this._prefaceSeen += take;
      i = take;
      // the chunk stopped inside the preface: nothing was produced, but the
      // batch flag must not leak into whatever the peer sends next
      if (i >= n) {
        this._endBatch(); return;
      }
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
          const piece = chunk.subarray(i, i + take);
          if (!this._feedFragPayload(piece, this._frag - HEADER_LEN)) {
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
      if (!this._dispatch(chunk, i + HEADER_LEN, fh.len, fh.type, fh.flags, fh.sid)) {
        return;
      }
      i += total;
      if (!this._open) {
        return;
      }
    }

    this._endBatch();
  }

  _allowFrame(type, len, flags) {
    // RFC 9113 3.4 requires the client's first frame to be a SETTINGS frame, and nghttp2
    // -- the stack node:http2 runs -- enforces it literally: once the connection preface
    // has been read, the next frame must be SETTINGS and must not carry the ACK flag,
    // otherwise the session is terminated with GOAWAY(PROTOCOL_ERROR) and the debug
    // string "SETTINGS expected" (lib/nghttp2_session.c v1.70.0, the
    // NGHTTP2_IB_READ_FIRST_SETTINGS state). Measured against a live node server: HEADERS,
    // PING and a SETTINGS-with-ACK each get exactly that, where this accepted all three.
    // It is worth the check because the settings parameterise everything that follows --
    // initial window, header table size, concurrent streams -- so a request answered
    // before any of them is announced is work done against numbers that may still move.
    if (this._firstFramePending) {
      this._firstFramePending = false;
      if (type !== SETTINGS || (flags & F_ACK) !== 0) {
        this._fatal(PROTOCOL_ERROR, 'SETTINGS expected');
        return false;
      }
    }
    if (type !== PING && type !== SETTINGS && len > this.localSettings.maxFrameSize) {
      this._fatal(FRAME_SIZE_ERROR, 'Protocol error', 'ERR_HTTP2_ERROR',
        'too large frame size', -505);
      return false;
    }
    return true;
  }

  _dispatch(buf, start, len, type, flags, sid) {
    try {
      this._handle(type, flags, sid, buf, start, len);
    } catch (err) {
      return this._onFrameError(err, sid);
    }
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
      this._fatal(PROTOCOL_ERROR, 'frame interleaved with an unfinished header block');
      return false;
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
          this._fatal(PROTOCOL_ERROR, 'padded DATA frame with an empty payload');
          return false;
        }
        this._fragNeedPad = true;
        this._fragFrom = 1;
        return true;
      }
      const stream = this._accountData(sid, len);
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
      // the same two rules the whole-frame path applies (see _handle)
      if (this._hdrSid !== sid) {
        this._fatal(PROTOCOL_ERROR, 'CONTINUATION without a matching HEADERS');
        return false;
      }
      // CVE-2024-28182: one block may not be spread over an unbounded number of frames.
      // Counted here rather than by size because the cost being bounded is the frame
      // handling itself; the byte bound of _appendHdr stays as it is, for the other one.
      if (++this._hdrCont > MAX_CONTINUATIONS) {
        this._fatal(INTERNAL_ERROR, 'CONTINUATION: too many frames for one block');
        return false;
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

  // `piece` is this read's view of the frame's payload starting at `payloadOff`.
  // The deliverable slice is emitted now, never kept for the next read.
  _feedFragPayload(piece, payloadOff) {
    const sid = this._fragSid;
    try {
      const type = this._fragType;
      const len = this._fragTarget - HEADER_LEN;
      if (type === DATA) {
        if (this._fragNeedPad) {
          // The first payload octet is the pad length; the padding is the last
          // `pad` octets, so the data is [1, len - pad) of the payload.
          const pad = piece[0];
          this._fragNeedPad = false;
          if (pad >= len) {
            this._fatal(PROTOCOL_ERROR, 'pad larger than the DATA payload');
            return false;
          }
          this._fragTo = len - pad;
          const stream = this._accountData(sid, len - 1 - pad);
          if (stream === undefined) {
            return false;
          }
          this._fragStream = stream;
        }
        const from = payloadOff > this._fragFrom ? payloadOff : this._fragFrom;
        const to = payloadOff + piece.length < this._fragTo
          ? payloadOff + piece.length : this._fragTo;
        if (to > from) {
          // Credit was taken for the whole frame; release it as the application
          // takes each slice, exactly as the whole-frame path does.
          this._fragStream._recvData(piece.subarray(from - payloadOff, to - payloadOff));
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
    } catch (err) {
      return this._onFrameError(err, sid);
    }
  }

  // Called when the last payload octet of a straddling frame has arrived. Every
  // DATA slice has already been delivered; END_STREAM follows them all here.
  _finishFragFrame() {
    const type = this._fragType;
    const flags = this._fragFlags;
    const sid = this._fragSid;
    const len = this._fragTarget - HEADER_LEN;
    try {
      if (type === DATA) {
        if (this._fragStream !== null && (flags & F_END_STREAM)) {
          this._fragStream._remoteEnded();
        }
      } else if (type === HEADERS) {
        // A zero-payload frame never reaches _feedFragPayload, but its header
        // still has to be validated and its stream opened -- an empty HEADERS is
        // the stream error node answers with RST_STREAM(PROTOCOL_ERROR), and a
        // padded or priority one is refused by _headersPrefix. The piece
        // dispatcher this replaced called _beginHeadersPieces with an empty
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
    } catch (err) {
      return this._onFrameError(err, sid);
    }
    this._fragCtrl = null;
    this._fragStream = null;
    return this._open;
  }

  _handle(type, flags, sid, buf, start, len) {
    // RFC 9113 6.10: once a header block has begun, the only frames that may follow are
    // CONTINUATION frames for the same stream. An interruption is a connection error, not
    // a thing to skip over -- nghttp2 answers it with
    // GOAWAY(PROTOCOL_ERROR) 'unexpected non-CONTINUATION frame or stream_id is invalid',
    // measured on node for a SETTINGS, PING, WINDOW_UPDATE, RST_STREAM and DATA frame all
    // five. Note that this also covers HEADERS, which used to have its own check here.
    if (this._hdrSid !== -1 && type !== CONTINUATION) {
      this._fatal(PROTOCOL_ERROR, 'frame interleaved with an unfinished header block');
      return;
    }
    switch (type) {
      case SETTINGS:
        // RFC 9113 6.5: SETTINGS is a connection control frame -- it names no stream, and an
        // ACK carries no entries. Measured on node (h2spec http2/6.5), a SETTINGS on stream 1
        // gets GOAWAY(PROTOCOL_ERROR) and a SETTINGS|ACK with one octet of payload gets
        // GOAWAY(FRAME_SIZE_ERROR). This answered both with an ACK of its own and kept the
        // connection up, so a peer that had misframed its own settings never heard about it.
        if (sid !== 0) {
          this._fatal(PROTOCOL_ERROR, 'SETTINGS with a non-zero stream id');
          return;
        }
        if (flags & F_ACK) {
          if (len !== 0) {
            this._fatal(FRAME_SIZE_ERROR, 'SETTINGS ACK must have an empty payload');
            return;
          }
          if (this._settingsPending > 0) {
            this._settingsPending--;
          }
          this.pendingSettingsAck = this._settingsPending > 0;
          this._settingsAcked = true;
          // Process the oldest outstanding submit: node's settingsCallback fires the
          // callback with (null, localSettings, duration) where duration is a monotonic
          // clock reading in milliseconds, and emits 'localSettings' on EVERY ack --
          // including the one for the connection's own first SETTINGS frame. Measured on
          // a live node 26 server against a raw peer: two ACKs produced two 'localSettings'
          // events and one callback, in the order event, callback.
          const entry = this._settingsAcks.shift();
          if (entry !== undefined) {
            this._settingsPending--;
            for (let i = 0; i < entry.values.length; i += 2) {
              this.localSettings[entry.values[i]] = entry.values[i + 1];
            }
            this.localSettings.maxHeaderSize = this.localSettings.maxHeaderListSize;
            if (typeof entry.cb === 'function') {
              entry.cb(null, this.localSettings, Number(process.hrtime.bigint()) / 1e6);
            }
          }
          this.emit('localSettings', this.localSettings);
          return;
        }
        this._applySettings(buf, start, len);
        // A refused block produces no remoteSettings event and no SETTINGS ACK:
        // node's protocol error ends the session here (measured with maxSettings 1:
        // one server session, no stream, no remoteSettings, GOAWAY(11, 0)).
        if (!this._open) {
          return;
        }
        this.emit('remoteSettings', this.remoteSettings);
        this._frame(SETTINGS, F_ACK, 0, null);
        return;
      case PING: {
        // RFC 9113 6.7 puts the same two requirements on both halves of the exchange: stream
        // id 0 and a payload of exactly 8 octets. Measured on node (h2spec http2/6.7 and
        // 5.4.1): a PING on stream 3 gets GOAWAY(PROTOCOL_ERROR), and a PING|ACK with 4 octets
        // gets GOAWAY(FRAME_SIZE_ERROR). This ACKed the first -- echoing an identifier it is not
        // allowed to interpret -- and answered the second with nothing at all.
        if (sid !== 0) {
          this._fatal(PROTOCOL_ERROR, 'PING with a non-zero stream id'); return;
        }
        if (len !== 8) {
          this._fatal(FRAME_SIZE_ERROR, 'PING payload must be 8 octets'); return;
        }
        // The payload goes to the application, which may keep it. A PING that arrived
        // in pieces is put in a buffer of its own for the parse -- a fresh one, not a
        // reused one -- so the view does not change under the application
        // (AGENTS.md 5: issued buffers stay valid). Node's payload comes out of the C++
        // layer as a fresh buffer, so it is stable there.
        // copy through allocUnsafe rather than Buffer.from(subarray): the payload goes
        // to the application and the ACK frame, so it must be a fresh buffer either
        // way, and the pooled allocation of a small buffer is the cheaper way to get
        // one -- see the block cache in lib/headers.js for the same measurement
        // f.copyInto rather than buf.copy: at eight octets the native call's JS
        // validation floor is the whole cost (26.0 ns against 12.1, OPTIMIZATION.md
        // item 56). The length check above is load-bearing for the call -- copy
        // clamps a range that runs off the source, the stores do not.
        const payload = Buffer.allocUnsafe(8);
        f.copyInto(payload, 0, buf, start, start + 8);
        if (flags & F_ACK) {
          // An answer to a ping this side sent is not an event: node's onPing is reached only
          // for a PING without the ACK flag (measured: a peer's PING|ACK leaves the session's
          // 'ping' listener count untouched). It resolves the entry ping() registered instead,
          // with node's measured callback shape (null, durationInMilliseconds, pong).
          const entry = this._pingQ.shift();
          if (entry !== undefined) {
            entry.cb(null, Number(process.hrtime.bigint() - entry.at) / 1e6, payload);
          } else {
            // An ACK with no PING of ours outstanding is a protocol error. Measured on
            // a live node server: ERR_HTTP2_ERROR "Protocol error" on the session, a
            // close and GOAWAY(error 2, last 0) with an empty debug field and no 'goaway'
            // event on the session. nghttp2 reports this protocol error with INTERNAL_ERROR
            // on the wire, not PROTOCOL_ERROR, and with node's own error shape rather
            // than the default ERR_HTTP2_SESSION_ERROR a fatal would otherwise report.
            this._fatal(INTERNAL_ERROR, 'Protocol error', 'ERR_HTTP2_ERROR', '', -505);
          }
          return;
        }
        // The frame is answered before the application sees it, and the same fresh buffer
        // serves both: _frame copies eight octets into the staging buffer rather than keeping
        // the reference, so what the application holds afterwards is nobody else's to move.
        this._frame(PING, F_ACK, 0, payload);
        this.emit('ping', payload);
        return;
      }
      case HEADERS:
        this._beginHeaders(sid, flags, buf, start, len);
        return;
      case CONTINUATION:
        if (this._hdrSid !== sid) {
          this._fatal(PROTOCOL_ERROR, 'CONTINUATION without a matching HEADERS');
          return;
        }
        // CVE-2024-28182: one block may not be spread over an unbounded number of frames.
        // Counted here rather than by size because the cost being bounded is the frame
        // handling itself; the byte bound of _appendHdr stays as it is, for the other one.
        if (++this._hdrCont > MAX_CONTINUATIONS) {
          this._fatal(INTERNAL_ERROR, 'CONTINUATION: too many frames for one block');
          return;
        }
        this._appendHdr(buf, start, len);
        if (flags & F_END_HEADERS) {
          this._finishHeaders();
        }
        return;
      case DATA:
        this._onDataFrame(sid, flags, buf, start, len);
        return;
      case WINDOW_UPDATE:
        if (len !== 4) {
          this._fatal(FRAME_SIZE_ERROR, 'WINDOW_UPDATE payload'); return;
        }
        this._onWindowUpdate(sid, buf.readUInt32BE(start) & 0x7fffffff);
        return;
      case RST_STREAM:
        if (len !== 4) {
          this._fatal(FRAME_SIZE_ERROR, 'RST_STREAM payload'); return;
        }
        this._onRst(sid, buf.readUInt32BE(start));
        return;
      case GOAWAY:
        this._onGoaway(buf, start, len);
        return;
      case PRIORITY:
        // RFC 9113 6.3: the payload is fixed at 5 octets, and the frame always names a stream --
        // a PRIORITY received on stream 0 MUST be answered with a connection error of type
        // PROTOCOL_ERROR. The frame's CONTENTS are deprecated (RFC 9218) and ignored below, but
        // neither its length nor its stream id is ignorable: measured on node (h2spec http2/6.3),
        // a 4-octet PRIORITY gets GOAWAY(FRAME_SIZE_ERROR), while node silently drops a PRIORITY
        // on stream 0 -- the one place the parity rule and the RFC disagree, so we follow the RFC.
        // The contents also carry the self-dependency RFC 7540 5.3.1 made a stream error of type
        // PROTOCOL_ERROR, and that rule is gone: RFC 9113 5.3.2 deprecated the priority
        // signalling and 6.3 keeps only the two rules above. Both stacks drop a self-dependent
        // PRIORITY (probe case K4: ACK ANSWERED, the frame ignored) and h2spec's http2/5.3.1 arm
        // still asks for RFC 7540's PROTOCOL_ERROR -- do not bend this to the tool (AGENTS.md 10).
        if (len !== 5) {
          this._fatal(FRAME_SIZE_ERROR, 'PRIORITY payload must be 5 octets'); return;
        }
        if (sid === 0) {
          this._fatal(PROTOCOL_ERROR, 'PRIORITY on stream 0'); return;
        }
        return; // RFC 9218: weight-only, ignored
      case PUSH_PROMISE:
        this._fatal(PROTOCOL_ERROR, 'peer sent PUSH_PROMISE');
        break;
      case ALTSVC: {
        // RFC 7807 3.1. A malformed ALTSVC is discarded, never fatal: measured on node, a 1-octet
        // type-10 frame leaves the connection up and the next request served (the unknown-frame
        // case in test/inbound-limits.test.js sends exactly that and still expects ANSWERED).
        const a = parseAltSvc(buf, start, len);
        if (a !== null) {
          this.emit('altsvc', a.alt, a.origin, sid);
        }
        return;
      }
      case ORIGIN: {
        // RFC 8336 3. Malformed is discarded, never fatal (measured: a 5-octet type-12 frame
        // leaves node's connection up). Reception is TLS-gated exactly as node's onOrigin is: over
        // h2c the frame is parsed and then ignored, with no event and no origin-set change. The
        // 'origin' event carries the whole array of origin strings, exactly as node's onOrigin
        // emits; a session that overflows its maxOriginSetSize is destroyed with
        // ERR_HTTP2_TOO_MANY_ORIGINS. A server session never has a cap (undefined), so the check
        // reads `size >= undefined` and stays silent.
        const o = parseOrigins(buf, start, len);
        if (o === null) {
          return;
        }
        if (!this.encrypted || this.destroyed) {
          return;
        }
        const set = this._initOriginSet();
        for (let k = 0; k < o.length; k++) {
          if (set.size >= this._maxOriginSetSize) {
            const err = new Error(
              'The server sent more ORIGIN frames than the allowed number of ' +
              `${this._maxOriginSetSize}`);
            err.code = 'ERR_HTTP2_TOO_MANY_ORIGINS';
            this.destroy(err);
            return;
          }
          set.add(o[k]);
        }
        this.emit('origin', o);
        break;
      }

      default:
        // RFC 9113 5.5: "Implementations MUST discard frames that have unknown or unsupported
        // types." Measured on a live node server with tools/probe-inbound-limits.js: type 99 and
        // type 0xff with a 4 KiB payload all leave the connection up and the next request served,
        // and h2lean answers the same. Answering a fatal error here would break every extension
        // frame a peer has not told us about. The two extension frames we do recognise, ALTSVC (10)
        // and ORIGIN (12), are parsed in their own cases above -- and a malformed one is discarded
        // there too, so nothing about a frame of a type we can name tears the connection down.
        // What is NOT ignored is a frame that interrupts a field block -- 5.5 forbids those
        // outright, and that is the case above.
                                        // unknown frame types are ignored
    }
  }

  _applySettings(buf, start, len) {
    if (len % 6 !== 0) {
      this._fatal(FRAME_SIZE_ERROR, 'SETTINGS payload size'); return;
    }
    // CVE-2020-11080: the frame size limit does not cover SETTINGS (_allowFrame exempts
    // it, as RFC 9113 6.2 requires), so without an entry bound a peer can hand us any
    // number of entries to parse. 32 is node's default; the maxSettings option moves the
    // bound per session, as measured on a live node server (see _maxSettings above).
    // node's own error is ERR_HTTP2_ERROR "Protocol error" with the entry-count reason
    // as GOAWAY debug data, not a session error named after the reason.
    if (len / 6 > this._maxSettings) {
      this._fatal(ENHANCE_YOUR_CALM, 'Protocol error', 'ERR_HTTP2_ERROR',
        'SETTINGS: too many setting entries', -505);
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
        continue;
      } // unknown settings are ignored
      if (id === 0x5 && (value < 16384 || value > 16777215)) {
        this._fatal(PROTOCOL_ERROR, 'SETTINGS_MAX_FRAME_SIZE out of range');
        return;
      }
      if (id === 0x4 && value > 0x7fffffff) {
        this._fatal(FLOW_CONTROL_ERROR, 'SETTINGS_INITIAL_WINDOW_SIZE out of range');
        return;
      }
      if (id === 0x1 && value > 0x7fffffff) {
        this._fatal(COMPRESSION_ERROR, 'SETTINGS_HEADER_TABLE_SIZE out of range');
        return;
      }
      // RFC 9113 6.5.2 defines SETTINGS_ENABLE_PUSH as a boolean, and 6.5.1 makes a value
      // outside its definition a PROTOCOL_ERROR. Measured on node (h2spec http2/6.5.2):
      // ENABLE_PUSH=2 ends the connection; an unknown setting id is still ignored above.
      if (id === 0x2 && value > 1) {
        this._fatal(PROTOCOL_ERROR, 'SETTINGS_ENABLE_PUSH must be 0 or 1');
        return;
      }
      // The two boolean settings land in remoteSettings as booleans, the way node's
      // getSettings turns them (`enablePush: !!slot`, `enableConnectProtocol: !!slot`,
      // internal/http2/util.js). The upstream push-disabled test reads
      // `settings.enablePush === false` off the remoteSettings event; the wire is a
      // uint32, and handing the raw 0/1 to the application diverged from node.
      if (id === 0x2 || id === 0x8) {
        seen[name] = value !== 0;
      } else {
        seen[name] = value;
      }
    }
    // getSettings' mirror: maxHeaderSize always reports maxHeaderListSize, whether or not
    // the frame carried id 6 (a peer's id 6 moves both keys on a live node server; the
    // mirror re-syncs to the current value on every SETTINGS either way).
    seen.maxHeaderSize = seen.maxHeaderListSize;
    if (this._remoteCustomValues.size !== 0) {
      this.remoteSettings.customSettings = customView(this._remoteCustomValues);
    }
    // RFC 9113 6.9.2: a new INITIAL_WINDOW_SIZE shifts every open stream window
    // by the same delta, and may legitimately drive it negative
    const delta = seen.initialWindowSize - this._prevInitialWin;
    if (delta !== 0) {
      this._prevInitialWin = seen.initialWindowSize;
      for (const s of this._streams.values()) {
        s._sendWin += delta;
      }
    }
    // Only the encoder's table is bounded by the peer's setting. Our own decoder keeps
    // the size WE advertised, and the peer changes it by sending a size update, which
    // Decoder.setMaxSize checks against that -- resizing the decoder here instead made
    // us evict entries a peer with a small table had legitimately indexed for us.
    this._encoder.setPeerTableSize(seen.headerTableSize);
    this.state.remoteWindowSize = this._connSendWin;
  }

  // ---- HEADERS assembly -------------------------------------------------------
  // The pad length and the priority block at the front of a HEADERS payload
  // (RFC 9113 6.2 and 6.3). `head` is the buffer the payload's first octets are
  // in, `base` the offset of the payload inside it and `headLen` how many of the
  // payload's octets are there: the whole-frame path has all of them, the split
  // path copies the first six into a scratch. Returns the offset of the header
  // block inside the payload, or -1 after refusing the frame.
  //
  // The length of the block itself is left in _hdrFrag, because it is not the
  // rest of the payload: a padded frame carries its padding at the END of the
  // payload (RFC 9113 6.2: "The remainder of the frame payload is the header
  // block fragment"), so the block ends where the padding starts. Feeding the
  // padding to the HPACK decoder is what a server must not do: the padding is
  // not part of the block, and a block that ends with eight zero octets decodes
  // as a literal header with no name and no value -- which is what h2lean
  // answered to a valid padded HEADERS with GOAWAY(COMPRESSION_ERROR), while node
  // served the request (measured: tools/probe-hdr-pad.js, "the RFC shape: pad
  // length, block, padding"; the same frame is what h2spec's generic/3.2 sends,
  // and h2spec is the check that failed).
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
      // 6.3): a HEADERS frame whose priority block is truncated is GOAWAY(FRAME_SIZE_ERROR),
      // and a stream that depends on itself is GOAWAY(PROTOCOL_ERROR) -- a connection error,
      // not a stream one, because the dependency is a statement about the whole tree.
      if (l < 5) {
        this._fatal(FRAME_SIZE_ERROR, 'HEADERS priority block must be 5 octets');
        return -1;
      }
      if ((head.readUInt32BE(base + p) & 0x7fffffff) === sid) {
        this._fatal(PROTOCOL_ERROR, 'HEADERS depends on itself');
        return -1;
      }
      p += 5; l -= 5;
    }
    this._hdrFrag = l;
    return p;
  }

  _beginHeaders(sid, flags, buf, start, len) {
    if ((sid & 1) === 0) {
      this._fatal(PROTOCOL_ERROR, 'even-numbered stream id from a client');
      return;
    }
    this._hdrCont = 0; // one block, however many frames it takes
    // node hands the HEADERS frame flags to 'stream' as its third argument (5 for
    // a normal GET). Keep the flags of the opening frame, not the CONTINUATION's.
    this._hdrFlags = flags;
    const p = this._headersPrefix(buf, start, len, sid, flags, len);
    if (p < 0) {
      return;
    }
    const l = this._hdrFrag;
    // the frame is accepted: nghttp2 opens its stream here, before the block is
    // decoded -- see _reachedSid
    if (sid > this._reachedSid) {
      this._reachedSid = sid;
    }
    if (flags & F_END_HEADERS) {
      this._processHeaders(sid, (flags & F_END_STREAM) !== 0, buf.subarray(start + p, start + p + l));
      return;
    }
    this._hdrSid = sid;
    this._hdrEnd = (flags & F_END_STREAM) !== 0;
    this._hdrLen = 0;
    this._appendHdr(buf, start + p, l);
  }

  // A HEADERS frame whose payload straddled two reads: the pad length and the
  // priority block are at its front and are at most six octets, so they are
  // copied into the scratch and read there. The header block itself stays in
  // the views and is decoded out of them.
  // The pad length and priority block at the front of a straddling HEADERS
  // payload are at most six octets and have been copied into _hdrPrefix as the
  // reads arrived. Parse them here and remember where the fragment starts, so
  // each read can append its own slice of the block to _hdrPieces.
  _beginHeadersPieces() {
    const sid = this._fragSid;
    if ((sid & 1) === 0) {
      this._fatal(PROTOCOL_ERROR, 'even-numbered stream id from a client');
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
    // the frame is accepted: nghttp2 opens its stream here, before the block is
    // decoded -- see _reachedSid
    if (sid > this._reachedSid) {
      this._reachedSid = sid;
    }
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

  _appendHdr(buf, start, len) {
    if (this._hdrPieces !== null) {
      // The block is already kept as the views it arrived in, and this frame's
      // payload is a view of the chunk it came in -- so it joins them.
      this._hdrPieces.push(buf.subarray(start, start + len));
      this._hdrLen += len;
      return;
    }
    // No maxHeaderListSize test here, although this is where the octets are counted: the limit
    // is about the size of the header LIST, which is only known once the block is decoded, and
    // h2lean applies it there (_processHeaders). Measured against node, an over-limit block
    // arriving in one HEADERS frame gets RST_STREAM(ENHANCE_YOUR_CALM) and the connection
    // stays up; a check on the compressed length here made it GOAWAY(PROTOCOL_ERROR) instead,
    // which turns one bad request into an error for every other client on the session. The
    // buffer is bounded without it: MAX_CONTINUATIONS frames of at most
    // localSettings.maxFrameSize octets each, 8 x 16 KiB by default.
    // Size the first buffer for the frame in hand: a 16 KiB HEADERS would
    // otherwise allocate the 8 KiB default and immediately throw it away for
    // a doubled one. STAGE_MIN is the same starting size as the staging buffer,
    // and buffers at or below it stay with the session for its whole life, so
    // their octets join the other persistent buffers in the maxSessionMemory
    // budget; anything above the floor goes back to the pool one turn after
    // the block finishes (_finishHeaders, the release-when-idle rule of
    // item 92) and is taken from there first, so a steady stream of large
    // blocks reuses one buffer instead of re-paying the allocation and the
    // growth copies per turn.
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

  // The pool serves the input side too: a buffer a finished block released is
  // a ready assembly buffer for the next one. Largest fit, not best fit: the
  // block's final size is not known at take time (the CONTINUATIONs follow),
  // so the biggest buffer on hand is the one that saves the growth copies --
  // measured, best fit took the 16 KiB buffer a 37.5 KB block then grew
  // through 32 and 64 KiB every request, largest fit takes the released 64 KiB
  // one and allocates nothing. The scan is _takeFromPool's, with its `largest`
  // arm; a pop-and-discard would lose a pooled buffer that is too small. The
  // pool's buffers are clean of socket claims by construction: they only enter
  // through the _canPool-gated return paths, and _hdr's own returns are
  // input-side, where no write boundary exists to respect.
  _takeHdr(cap) {
    return this._takeFromPool(this._pool, cap, true);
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
      // before the block is decoded.
      // allocUnsafeSlow, not allocUnsafe -- a pooled backing store could be
      // recycled while the header object still points into it.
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

  _finishHeaders() {
    const sid = this._hdrSid;
    const end = this._hdrEnd;
    // Release-when-idle (the rule of item 92): an assembly buffer above the
    // STAGE_MIN floor goes back to the pool one setImmediate after the block
    // finishes, unless the next block is already open at that moment. Every
    // finish re-arms, so the release lands on the first idle turn; the
    // callback allocates nothing, so firing on a destroyed session is
    // harmless. Nothing pins the backing store across the turn: the shape
    // cache stores copies of the block octets, never views into _hdr, and a
    // decode is synchronous -- nothing else holds the buffer's bytes.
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
      this._processBlockPieces(sid, end, pieces, 0, len);
      return;
    }
    const block = this._hdr.subarray(0, this._hdrLen);
    this._hdrSid = -1;
    this._hdrLen = 0;
    this._processHeaders(sid, end, block);
  }

  // The frozen headers object for one shape. Object.freeze is shallow and
  // node's toHeaderObject puts set-cookie in an array, so that array has to be
  // frozen too -- otherwise push() would corrupt every other request sharing it.
  // The sensitive list under the symbol is an array of the same kind, and
  // Object.keys skips symbol keys, so it is frozen here explicitly.
  _sharedObject(fields, count, sensitive) {
    const o = this._toObject(fields, count, sensitive);
    for (let i = 0; i < count; i += 2) {
      const v = o[fields[i]];
      if (Array.isArray(v)) {
        Object.freeze(v);
      }
    }
    Object.freeze(o[KSensitiveHeaders]);
    return Object.freeze(o);
  }

  // Validates a decoded request (or trailer) field list. Returns null when the fields
  // may go to the application exactly as they are, { problem } when the stream has to be
  // refused, or { fields } when only fields with illegal names were dropped. See the
  // block comment on the constants above for why each rule exists and where the
  // behaviour came from.
  //
  // `flags` is the decoder's never-indexed marker for the same block, or null. The
  // dropped lines must not reach the sensitive list either: node's list holds the
  // names that were DELIVERED, and a field this side refused never arrives at the
  // application (measured on node v26.12.1 with a never-indexed non-token name --
  // the list comes back empty). So the kept copy -- which already shifts the pair
  // indices when it drops a line -- carries a parallel flags array, sliced and
  // pushed at exactly the sites that copy and push the fields.
  _requestProblem(src, count, trailer, flags) {
    let method = null, path = null, scheme = null, authority = null, host = null;
    let protocol = null, contentLength = null;
    // RFC 9113 8.1: pseudo-header fields, if any, come before all regular fields. Once
    // one has been seen, a later pseudo-header is a violation -- and in a trailer block
    // no pseudo-header is allowed at all, so the flag starts in that state.
    let pseudoAllowed = !trailer;
    let kept = null; // copied list, only if something is dropped
    let keptFlags = null; // the never-indexed markers of the kept lines, only with flags

    for (let i = 0; i < count; i += 2) {
      const name = src[i];
      const value = src[i + 1];

      if (name.charCodeAt(0) === 58 /* : */) {
        if (!pseudoAllowed) {
          return { problem: `pseudo-header ${name} after a field` };
        }
        // check_pseudo_header() in nghttp2: a repeated pseudo-header, or one with an
        // empty value, is refused. An empty value is the smuggling case -- a receiver
        // that drops the field and one that keeps it disagree about the request.
        if (value.length === 0) {
          return { problem: `${name} with an empty value` };
        }
        switch (name) {
          case ':method':
            if (method !== null) {
              return { problem: ':method repeated' };
            }
            if (!VALID_METHODS.has(value)) {
              if (!TOKEN_RE.test(value)) {
                return { problem: `:method ${value} is not a token` };
              }
              if (value.length <= VALID_VALUE_MAX_LEN && VALID_METHODS.size < VALID_VALUE_MAX) {
                VALID_METHODS.add(value);
              }
            }
            method = value;
            break;
          case ':path':
            if (path !== null) {
              return { problem: ':path repeated' };
            }
            path = value;
            break;
          case ':scheme':
            if (scheme !== null) {
              return { problem: ':scheme repeated' };
            }
            if (!VALID_SCHEMES.has(value)) {
              if (!SCHEME_RE.test(value)) {
                return { problem: `:scheme ${value} is not a scheme` };
              }
              if (value.length <= VALID_VALUE_MAX_LEN && VALID_SCHEMES.size < VALID_VALUE_MAX) {
                VALID_SCHEMES.add(value);
              }
            }
            scheme = value;
            break;
          case ':authority':
            if (authority !== null) {
              return { problem: ':authority repeated' };
            }
            if (!VALID_AUTHORITIES.has(value)) {
              if (!AUTHORITY_RE.test(value)) {
                return { problem: `:authority ${value} has illegal characters` };
              }
              if (value.length <= VALID_VALUE_MAX_LEN && VALID_AUTHORITIES.size < VALID_VALUE_MAX) {
                VALID_AUTHORITIES.add(value);
              }
            }
            authority = value;
            break;
          case ':protocol': // RFC 8441/9220, extended CONNECT
            if (protocol !== null) {
              return { problem: ':protocol repeated' };
            }
            // Extended CONNECT has to be offered by us before a peer may use it, and we
            // advertise enableConnectProtocol off by default -- which is what makes node
            // refuse a :protocol it was never offered.
            if (!this.localSettings.enableConnectProtocol) {
              return { problem: ':protocol without enableConnectProtocol' };
            }
            // check_header_value_rfc9113() applies: see RFC9113_VALUE_BAD_RE above for
            // the class and the edges.
            if (RFC9113_VALUE_BAD_RE.test(value) || RFC9113_EDGE_WS_RE.test(value)) {
              return { problem: `:protocol ${value} has illegal characters` };
            }
            protocol = value;
            break;
          default:
            // RFC 9113 8.1: an unknown pseudo-header is a PROTOCOL_ERROR, and :status
            // lands here too -- a server never receives it on a request.
            return { problem: `unknown pseudo-header ${name}` };
        }
        continue;
      }

      pseudoAllowed = false;
      if (!VALID_INBOUND_NAMES.has(name)) {
        if (HAS_UPPER.test(name)) {
          return { problem: `field name is not lower-case: ${name}` };
        }
        if (!NAME_LOWER_RE.test(name)) {
          // Illegal character in a regular name: drop the field, keep the stream.
          if (kept === null) {
            kept = src.slice(0, i);
            if (flags !== null) {
              keptFlags = Array.from(flags.subarray(0, i >> 1));
            }
          }
          continue;
        }
        if (name.length <= VALID_VALUE_MAX_LEN && VALID_INBOUND_NAMES.size < VALID_VALUE_MAX) {
          VALID_INBOUND_NAMES.add(name);
        }
      }
      if (INBOUND_FORBIDDEN.has(name)) {
        return { problem: `${name} is a connection-specific field` };
      }
      if (name === 'te') {
        // RFC 9113 8.2.2: the TE field may appear only with the value "trailers". This is the
        // Transfer-Encoding hole of CVE-2020-8287 seen from the other side.
        if (value !== 'trailers') {
          return { problem: `te: ${value} is not "trailers"` };
        }
      } else if (name === 'content-length') {
        if (!NUM_RE.test(value)) {
          return { problem: `content-length ${value} is not numeric` };
        }
        // See CL_53 above: past 2^53 the promise cannot be compared exactly any more, so
        // it is refused here. node serves up to INT64_MAX; the gap is written down with
        // the constant.
        if (clPast53(value)) {
          return { problem: `content-length ${value} exceeds 2^53` };
        }
        // Two copies are the smuggling case itself; nghttp2 refuses a second one even
        // when both say the same thing, and node does too (measured).
        if (contentLength !== null) {
          return { problem: 'content-length repeated' };
        }
        contentLength = value;
      } else if (name === 'host') {
        // host is processed by the pseudo-header rules in nghttp2 (the HOST flag of
        // http_request_on_header), where an empty value is the hard error rather than a
        // dropped field -- measured on node (tools/probe-validation-parity.js host-empty).
        // check_authority("") itself passes, so it is the emptiness that refuses.
        if (value.length === 0) {
          return { problem: 'host with an empty value' };
        }
        if (!VALID_AUTHORITIES.has(value)) {
          if (!AUTHORITY_RE.test(value)) {
            if (kept === null) {
              kept = src.slice(0, i);
              if (flags !== null) {
                keptFlags = Array.from(flags.subarray(0, i >> 1));
              }
            } continue;
          }
          if (value.length <= VALID_VALUE_MAX_LEN && VALID_AUTHORITIES.size < VALID_VALUE_MAX) {
            VALID_AUTHORITIES.add(value);
          }
        }
        if (host !== null) {
          return { problem: 'host repeated' };
        }
        host = value;
      }
      // The last of the per-field rules, and the only one that looks at the value as a
      // whole: a character that may not appear in a field value, or an RFC 9113 edge
      // (SP/HTAB first or last), makes the field disappear, and the stream lives
      // (NGHTTP2_ERR_IGN_HTTP_HEADER, measured on node: bench/micro/probe-value-matrix.js
      // for the class, tools/probe-validation-parity.js value-* for the edges; an empty
      // value has no edges and is delivered, measured the same way). It sits after the
      // rules above because those win: a 'te' or a 'content-length' carrying a CR -- or a
      // leading space -- is a PROTOCOL_ERROR on node, not a dropped field
      // (bench/micro/probe-value-order.js, te-lead-ws / cl-lead-ws).
      if (RFC9113_VALUE_BAD_RE.test(value) ||
          (this._strictWhitespace && RFC9113_EDGE_WS_RE.test(value))) {
        if (kept === null) {
          kept = src.slice(0, i);
          if (flags !== null) {
            keptFlags = Array.from(flags.subarray(0, i >> 1));
          }
        }
        continue;
      }
      if (kept !== null) {
        kept.push(name, value);
        if (keptFlags !== null) {
          keptFlags.push(flags[i >> 1]);
        }
      }
    }

    if (trailer) {
      return kept === null ? null : { fields: kept, neverFlags: keptFlags };
    }

    if (method === null) {
      return { problem: 'missing :method' };
    }
    if (method === 'CONNECT' && protocol === null) {
      // RFC 9113 8.5: for CONNECT the :path and :scheme fields are not applicable, and
      // the authority is everything the request is about.
      if (scheme !== null || path !== null) {
        return { problem: 'CONNECT must not carry :scheme or :path' };
      }
      if (authority === null) {
        return { problem: 'CONNECT without :authority' };
      }
      return kept === null ? null : { fields: kept, neverFlags: keptFlags };
    }
    if (protocol !== null && method !== 'CONNECT') {
      return { problem: ':protocol requires CONNECT' };
    }
    if (path === null) {
      return { problem: 'missing :path' };
    }
    if (scheme === null) {
      return { problem: 'missing :scheme' };
    }
    // RFC 9113 8.3.1: a client request carries the target in :authority or in host.
    if (authority === null && host === null) {
      return { problem: 'missing :authority and host' };
    }
    // nghttp2_check_path() refuses anything outside 0x21-0x7e and 0x80-0xff; see
    // PATH_BAD_RE above for the measurement and the smuggling shape it closes.
    if (PATH_BAD_RE.test(path)) {
      return { problem: `:path ${path} has illegal characters` };
    }
    // check_path() in nghttp2: with an http or https scheme -- flagged case-insensitively,
    // see schemeHttpLike above -- the path is an absolute path, or "*" for a system-wide
    // OPTIONS. Anything else is refused -- a relative form is exactly what a downstream
    // HTTP/1 translator would resolve on its own.
    if (schemeHttpLike(scheme)
        && path.charCodeAt(0) !== 47 /* / */
        && !(method === 'OPTIONS' && path === '*')) {
      return { problem: `:path ${path} does not start with "/"` };
    }
    return kept === null ? null : { fields: kept, neverFlags: keptFlags };
  }

  // A header block that arrived whole and one that arrived in pieces are the
  // same block: the octets are the same, so the hash, the cache entry and the
  // verdict are the same. `block` is null for the split one, and the range
  // [from, to) of `pieces` is where the block sits in the views.
  _processHeaders(sid, end, block) {
    this._processBlock(sid, end, block, null, 0, 0);
  }

  _processBlockPieces(sid, end, pieces, from, to) {
    this._processBlock(sid, end, null, pieces, from, to);
  }

  _processBlock(sid, end, block, pieces, from, to) {
    const existing = this._streams.get(sid);
    // where this request's field list comes from: the scratch's backing array on
    // a decode, a cached copy on a shape hit. Both are read by index, so the
    // valid length travels next to the list (a FlatList's count, an array's
    // length) instead of being re-derived at every use.
    let fields;
    let fcount;
    let shared = null;
    let bytes = 0;
    // verdict of the inbound validator: null means the fields may go to the application
    let verdict;
    // the never-indexed markers of the DELIVERED lines: the decoder's list when
    // nothing was dropped, the verdict's parallel copy when it filtered the
    // fields, the cached snapshot on a shape hit -- null when no line was
    // never-indexed at all. neverNames() turns them into the names array the
    // header object hangs under node's `sensitiveHeaders` symbol.
    let blockFlags;

    try {
      if (decodeShape(this, block, pieces, from, to, FLAT, existing === undefined, false)) {
        const hit = BLOCK.hit;
        // the whole header block was seen before on this connection under the same table
        // state: neither decode nor rebuild -- and no re-validation either, because the
        // fields are the same ones that were checked when the entry was made
        bytes = hit.bytes;
        fields = hit.flat;
        fcount = fields.length;
        shared = hit.headers;
        verdict = hit.verdict;
        blockFlags = hit.flags;
      } else {
        fields = BLOCK.fields;
        fcount = BLOCK.fcount;
        const slot = BLOCK.slot;
        const shapes = existing === undefined ? this._shapes : null;
        const neverFlags = BLOCK.flags;
        for (let i = 0; i < fcount; i++) {
          bytes += fields[i].length;
        }
        // 'fields' is name, value, name, value: one entry overhead per field line
        bytes += (fcount >> 1) * ENTRY_OVERHEAD;
        verdict = this._requestProblem(fields, fcount, existing !== undefined, neverFlags);
        if (verdict !== null && verdict.fields !== undefined) {
          fields = verdict.fields;
          fcount = fields.length;
          blockFlags = verdict.neverFlags;
        } else {
          blockFlags = neverFlags;
        }
        if (shapes !== null) {
          // A client that varies one header per request (x-request-id) makes
          // every lookup a miss and every miss two allocations, which is worse
          // than never caching. Give up once the ratio proves that case. With
          // shareHeaders on, freezing stays uniform either way.
          if (++this._shapeMisses > 64 && this._shapeHits * 4 < this._shapeMisses) {
            this._shapes = null;
          } else {
            if (shapes.size >= MAX_SHAPES) {
              shapes.clear();
            } // bounded: clients vary
            const entry = {
              block: block !== null ? Buffer.from(block) : pieceConcat(pieces, from, to),
              flat: fields.slice(0, fcount), bytes, headers: null,
              verdict,
              // a snapshot copy, not the decoder's live array: the next decode
              // clears the array in place, and this entry must survive it
              flags: blockFlags !== null ? blockFlags.slice() : null
            };
            if (this._share) {
              entry.headers = this._sharedObject(fields, fcount,
                neverNames(fields, fcount, blockFlags));
              shared = entry.headers;
            }
            shapes.set(slot, entry);
          }
        }
      }
    } catch (err) {
      if (err instanceof HPackError) {
        this._fatal(COMPRESSION_ERROR, err.message);
      } else {
        throw err;
      }
      return;
    }
    this.state.inflateDynamicTableSize = this._decoder.size;

    // RFC 9113 5.1 puts the state of the stream a frame names ahead of anything the frame says, so
    // this is decided before the request is even looked at: a HEADERS that arrives after the peer
    // closed the message with its own END_STREAM is a connection error of type STREAM_CLOSED
    // whichever fields the block holds -- measured on node (probe cases U3, U9), where the second
    // block is not a valid request at all and the verdict is still GOAWAY(STREAM_CLOSED). 5.1 reads a
    // frame on a closed stream as "MAY ... treat ... as a connection error", and h2lean takes that
    // option for BOTH the still-present (half-closed(remote)) and the just-closed (_ended) shape: a
    // stream error would be the other reading of half-closed(remote), but node does not make that
    // distinction and h2spec's half-closed(remote) HEADERS check waits for the error, not the silence
    // a discard would give. Sitting above the trailer rule below is also what keeps a LEGAL trailer,
    // which arrives with the message still open, on that path.
    //
    // The arms that fail on BOTH stacks are not this one: they are the frames that arrive after the
    // answer closed the stream, which 5.1 lets the endpoint discard, and the tool's expectation for
    // those is RFC 7540's ("MUST treat that as a connection error of type STREAM_CLOSED") where
    // RFC 9113 says "MAY". Answering them with an error is not a fix -- it would end the connection
    // on a frame the RFC lets the server keep quiet about (AGENTS.md 10).
    if (existing !== undefined ? existing._state.remoteClose === 1
      : (!this._isGone(sid) && sid <= this._maxGoneSid && this._ended.has(sid))) {
      this._fatal(STREAM_CLOSED, 'HEADERS after the peer ended the stream');
      return;
    }
    if (existing === undefined) {
      if (sid <= this._maxInboundSid) {
        // An id at or below the highest one opened cannot open a NEW stream: 5.1.1 says a stream the
        // peer skipped past has already left "idle", so it cannot be established again here. Two
        // shapes reach this line. If this side has a record of the id -- refused, or ended by a
        // reset -- the frames that follow are that stream's, and the discard of 5.1 is right (probe
        // U15, U16, U19); node agrees. With no such record the peer is opening a stream on an id it
        // is not allowed to use: 5.1.1 names that an unexpected identifier and mandates a connection
        // error PROTOCOL_ERROR. node stays silent for it -- the deviation h2spec's 5.1.1 check flags
        // -- so this is the second place (after PRIORITY on stream 0) where we follow the RFC over
        // node. The id does not move either way, keeping the frames that follow in the same category.
        //
        // The discard is also what h2spec's two 'closed: ... after sending RST_STREAM frame' arms
        // fail on: RFC 9113 5.1 says of a frame that follows a reset "An endpoint MUST minimally
        // process and then discard any frames it receives in this state", where RFC 7540 made it a
        // stream error of type STREAM_CLOSED. node discards too (probe case U6: ACK), and the
        // conformance tool waits for the error -- on both stacks. Do not answer with an error to
        // satisfy it (AGENTS.md 10).
        if (this._isGone(sid)) {
          return; // refused or reset earlier: the discard of 5.1
        }
        this._fatal(PROTOCOL_ERROR, 'HEADERS on an id below the highest one opened');
        return;
      }
      // The id is taken before anything refuses the request, because the peer has opened it: the
      // frames it had already put on the wire for that id are then the in-flight frames of a stream
      // this side refused -- measured on node, probe case U17, where the DATA that follows the
      // refused HEADERS is ignored and the next request is served -- and not the 'idle' error of 5.1.
      this._maxInboundSid = sid;
      this.state.lastProcStreamID = sid;
    }

    // RFC 9113 8.1.1: a request that fails the message parsing rules is refused with
    // RST_STREAM(PROTOCOL_ERROR), before the application ever sees it. Checking here --
    // after decode, before any stream object or event -- is what makes the difference
    // between "the handler declined the request" and "the handler was never reached",
    // and only the second one denies a smuggling chain its second reader.
    if (verdict !== null && verdict.problem !== undefined) {
      // A live stream takes the stream error, not a bare reset: measured on node
      // (tools/probe-trailer-rst.js), a trailer block carrying a pseudo-header is
      // RST_STREAM(PROTOCOL_ERROR) on the wire AND ERR_HTTP2_STREAM_ERROR + 'close'
      // on the stream -- the same shape as the missing-END_STREAM refusal above --
      // and the closed stream is what keeps the unread-request auto-close
      // (Http2Stream[kMaybeDestroy], see lib/server/Http2ServerStream.js _maybeAutoClose) from
      // putting a second RST(NO_ERROR) on the wire behind the refusal's.
      //
      // The refusal is also a counted invalid frame (node's OnInvalidFrame counts
      // every NGHTTP2_ERR_HTTP_MESSAGING): the first maxSessionInvalidFrames + 1
      // are refused per stream, and the next one kills the session. Measured on a
      // live node 26 server (budget 3, five violations): the killing frame still
      // refuses a live stream -- RST_STREAM(PROTOCOL_ERROR), with
      // ERR_HTTP2_TOO_MANY_INVALID_FRAMES as the stream's error -- while a stream
      // the session never opened takes nothing, and the GOAWAY(INTERNAL_ERROR)
      // goes out alone.
      if (this._recordInvalidFrame()) {
        if (existing !== undefined) {
          this._streamError(existing, PROTOCOL_ERROR, TOO_MANY_INVALID_FRAMES,
            'ERR_HTTP2_TOO_MANY_INVALID_FRAMES');
        }
        this._fatalTooMany();
        return;
      }
      if (existing !== undefined) {
        this._streamError(existing, PROTOCOL_ERROR, verdict.problem);
      } else {
        this.sendRst(sid, PROTOCOL_ERROR);
      }
      return;
    }

    // node's maxHeaderListPairs is a per-block field count, pseudo-headers
    // included. Over the cap it is the same per-stream refusal as an oversized
    // block: RST_STREAM(ENHANCE_YOUR_CALM), no handler call, session still up.
    if ((fcount >> 1) > this._maxHeaderListPairs) {
      this.sendRst(sid, ENHANCE_YOUR_CALM);
      this._rememberRefused(sid);
      this._rejectedStreams++;
      if (this._rejectedStreams >= this._maxRejectedStreams) {
        return this._fatal(PROTOCOL_ERROR, 'too many rejected streams');
      }
      return;
    }

    if (existing !== undefined) {
      if (!end) {
        // RFC 9113 8.1: a HEADERS block after the request headers is the trailer block, and a
        // trailer closes the message -- it has to arrive with END_STREAM. Without it the body
        // would still be open with its tail already sent. Measured on node (h2spec http2/8.1):
        // RST_STREAM(PROTOCOL_ERROR), the connection untouched.
        //
        // Counted like the refusals above (measured on node, budget 3: four of these refused
        // per stream, the fifth trips) -- and the killing frame still takes its
        // RST_STREAM(PROTOCOL_ERROR), with the too-many code as its error.
        if (this._recordInvalidFrame()) {
          this._streamError(existing, PROTOCOL_ERROR, TOO_MANY_INVALID_FRAMES,
            'ERR_HTTP2_TOO_MANY_INVALID_FRAMES');
          this._fatalTooMany();
          return;
        }
        this._streamError(existing, PROTOCOL_ERROR, 'trailing HEADERS without END_STREAM');
        return;
      }
      const trailers = this._share
        ? this._sharedObject(fields, fcount, neverNames(fields, fcount, blockFlags))
        : this._toObject(fields, fcount, neverNames(fields, fcount, blockFlags));
      // node's inbound trailers callback delivers (trailers, flags, rawTrailers)
      // to compat. The compat dispatch takes one argument, so the flat raw
      // name/value list travels on a private event first; the merged map stays
      // the single argument of the public 'trailers' event. The slice owns the
      // pairs (the decoder reuses its backing array on the next block).
      if (existing._compatDispatch !== null) {
        existing.emit(Symbol.for('h2lean.compat.rawTrailers'), fields.slice(0, fcount));
      }
      existing.emit('trailers', trailers);
      if (end) {
        existing._remoteEnded();
      }
      return;
    }

    if (this._liveStreams >= this.localSettings.maxConcurrentStreams) {
      this.sendRst(sid, REFUSED_STREAM);
      this._rememberRefused(sid);
      this._rejectedStreams++;
      if (this._rejectedStreams >= this._maxRejectedStreams) {
        return this._fatal(PROTOCOL_ERROR, 'too many rejected streams');
      }
      return;
    }

    // The same refusal, for a limit the concurrency guard cannot express. Advertising no
    // SETTINGS_MAX_CONCURRENT_STREAMS (what node does, and now what this does) leaves the guard
    // above comparing against the unlimited default, so a peer that opens streams and then refuses
    // to grant credit is limited by nothing: every HEADERS it sends costs a live stream and an
    // unpromotable response, and that total is what this checks. Refusing at the accept decision is
    // the only place the total can still be kept small -- a stream that exists already has a handler
    // holding its object, and its parked body has to stay parked for the peer that may still open the
    // window. REFUSED_STREAM is the code for "this request was not processed", so the peer may retry
    // it elsewhere, and the connection and every stream already served on it are untouched. The
    // refusal clears itself: credit returns, _release drains, the charge drops below the bound.
    // What is bounded is the cost of accepting, not the total ever: an application that ignores
    // backpressure can still write into a stalled stream without limit.
    if (this._heldCost() >= this._holdLimit) {
      this.sendRst(sid, REFUSED_STREAM);
      this._rememberRefused(sid);
      this._rejectedStreams++;
      if (this._rejectedStreams >= this._maxRejectedStreams) {
        return this._fatal(PROTOCOL_ERROR, 'too many rejected streams');
      }
      return;
    }

    // the size limit is re-checked every request, not only when the shape was
    // first seen: the application may have lowered maxHeaderListSize since then.
    // RFC 9113 6.5.2 makes maxHeaderListSize advisory ("a lower limit than what is advertised
    // MAY be enforced") and 7 defines ENHANCE_YOUR_CALM as the code for a peer generating
    // excessive load -- that is what node answers, measured, together with the two things that
    // follow from it:
    // the refusal is per stream (a legal request on the same connection is still answered, and
    // an identical oversized block is refused again rather than served from the shape cache),
    // and the id joins the refused history so the peer's already-sent DATA for it is ignored
    // instead of becoming an error of ours.
    if (bytes > this.localSettings.maxHeaderListSize) {
      this.sendRst(sid, ENHANCE_YOUR_CALM);
      this._rememberRefused(sid);
      this._rejectedStreams++;
      if (this._rejectedStreams >= this._maxRejectedStreams) {
        return this._fatal(PROTOCOL_ERROR, 'too many rejected streams');
      }
      return;
    }

    // maxSessionMemory: node refuses a stream it cannot account for with the same
    // code and the same rejected-stream escalation as a concurrency refusal
    // (node_http2.cc:1073-1085). h2lean checks the bytes it actually holds here
    // -- after the block is decoded, before the stream is created, the only
    // place the peer is still refused without a handler holding its object.
    // A flood of tiny header-only streams does not cross the cap: node charges
    // sizeof(Http2Stream) for each, h2lean has no such object to charge.
    if (this._memUsed > this._memLimit) {
      // node compares the PRE-increment count (rejected_stream_count_++ > max)
      // and submits no RST on the frame that trips it: max+1 refusals go out,
      // the next opens nothing and ends the session.
      if (this._rejectedStreams++ > this._maxRejectedStreams) {
        return this._fatal(INTERNAL_ERROR, CALLBACK_FAILURE, 'ERR_HTTP2_ERROR', '');
      }
      this.sendRst(sid, ENHANCE_YOUR_CALM);
      this._rememberRefused(sid);
      return;
    }

    // The request object is built here only when a reader is already known: a
    // session 'stream' listener takes it as the event argument, and the compat
    // request materializes it at the first req.headers access (lib/server/compat.js),
    // so a handler that only consumes the body and routes on req.url pays no
    // per-request object -- the paired marginal is OPTIMIZATION.md item 49. The
    // build still happens eagerly under shareHeaders, whose frozen shared
    // objects are the point of that option.
    const sensitive = neverNames(fields, fcount, blockFlags);
    const headers = shared !== null || this.listenerCount('stream') > 0 || this._share
      ? (shared !== null ? shared
        : (this._share
          ? Object.freeze(this._toObject(fields, fcount, sensitive))
          : this._toObject(fields, fcount, sensitive)))
      : undefined;
    // What the stack reads without the object: :method (the HEAD checks in
    // lib/server/Http2ServerStream.js and the compat CONNECT check), :path (req.url) and
    // content-length (the promise checked below). When the object was built
    // these are its own property reads, exactly what the eager code did; the
    // one-pass scan is the lazy path's only walk, and it takes the first copy
    // of a repeated field, the way the single-value field lands in the object.
    let reqMethod;
    let reqPath;
    let promised;
    if (headers !== undefined) {
      reqMethod = headers[':method'];
      promised = headers['content-length'];
    } else {
      for (let i = 0; i < fcount; i += 2) {
        const name = fields[i];
        if (name === ':method') {
          reqMethod = fields[i + 1];
        } else if (name === ':path') {
          reqPath = fields[i + 1];
        } else if (name === 'content-length' && promised === undefined) {
          promised = fields[i + 1];
        }
      }
    }
    // The one shape in which the content-length promise is already broken before a single body
    // octet could have arrived: the field promises a body and the HEADERS frame ends the message.
    // Refusing at the accept decision -- the same place the parse failures and the size limits are
    // refused -- is what makes the verdict match node's: measured (probe case P7, and T4 of
    // tools/probe-inbound-limits.js for the reading handler), node answers RST_STREAM
    // (PROTOCOL_ERROR) and the application never sees the stream, so nothing is answered on it.
    // Letting it through to Http2ServerStream._remoteEnded() instead resets the stream and then hands
    // the handler a destroyed one, and a handler that answers it puts a response on the wire for a
    // request this side has already refused.
    if (end && promised !== undefined && +promised > 0) {
      this.sendRst(sid, PROTOCOL_ERROR);
      // The frame that carried the refusal also carried the peer's END_STREAM, so the message is
      // over: the DATA that follows it (or a second HEADERS) is the error of 5.1 and not the
      // in-flight frame of a refused stream. Measured on node, probe case U2: GOAWAY
      // (STREAM_CLOSED). The refusals above never get here without having ended the message, and
      // the one that has not ended it (a malformed request without END_STREAM, probe case U17) is
      // the discard, which is what the absence of this record gives.
      this._rememberEnded(sid);
      return;
    }
    const stream = new Http2ServerStream(this, sid);
    stream._reqMethod = reqMethod;
    stream._reqPath = reqPath;
    stream._reqSensitive = sensitive;
    // node's argument order; the field list is the session's shared decode array
    // or a cached one, so the raw list handed out is always a copy. Every plain
    // 'stream' delivery gets that copy as its fourth argument -- flat decoded pairs
    // including pseudo-headers, duplicates and wire order -- whether or not compat
    // is armed. In the compat path it is also the stable list the lazy request
    // object builds from (the scratch's backing array is cleared in place by the
    // next decode), so it travels with the stream even when no emit will carry it.
    // Sessions with neither listeners keep the old no-allocation path.
    const raw = this._wantRaw || this.listenerCount('stream') > 0
      ? fields.slice(0, fcount) : null;
    stream._reqFields = raw;
    if (headers !== undefined) {
      stream._requestHeaders = headers;
    }
    this._streams.set(sid, stream);
    this._liveStreams++;
    if (promised !== undefined) {
      stream._expLen = +promised;
    }
    // node reports END_STREAM while it parses the frame. That is safe here
    // because the readable events are deferred until a reader exists: the
    // handler attached inside the emit below still sees 'data' before 'end'.
    if (end) {
      stream._remoteEnded();
    }
    // Delivery turns on who is listening, not on whether an object was built:
    // with shareHeaders on the object exists even when no 'stream' listener
    // does, and emitting it into a listenerless session would drop the request
    // the compat callback was meant to receive.
    if (this.listenerCount('stream') > 0) {
      this.emit('stream', stream, headers, this._hdrFlags, raw);
    } else if (this._onStreamCompat !== null) {
      this._onStreamCompat(stream);
    }
  }

  // node's toHeaderObject semantics: null prototype, :status coerced to a
  // number, set-cookie always an array, repeats joined -- except the fields in
  // SINGLE_VALUE_FIELDS, of which the first copy is kept and the rest ignored.
  // content-encoding left that set on v26.14.0 and joins here with ", " like
  // any other list field (lib/headers.js).
  // The never-indexed names under node's `sensitiveHeaders` symbol are part of
  // that surface; the assignment comes FIRST, so the whole shape tree of these
  // objects shares one symbol transition -- the string-key transitions then all
  // hang off the one map the symbol creates, and the peer-driven name space
  // below it grows no larger than before (the §8 transition-tree bound).
  //
  // The map is a fast-properties object with a null prototype rather than a
  // { __proto__: null } literal: the literal is in V8's dictionary mode, and this
  // map is built once per request and read once per request by the application --
  // in the stream path and in the compat path alike (OPTIMIZATION.md item 4).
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
        // A true single-value field: node keeps the first copy, ignores the rest.
      } else {
        o[name] = `${have}, ${value}`;
      }
    }
    return o;
  }

  // The checks and the accounting a DATA frame gets before its payload is handed
  // over. Split out of _onDataFrame because a payload that straddles two reads is
  // delivered in as many pieces as it has reads, and it is still ONE frame: the
  // window, the content-length promise and the body's length are decided once, for
  // the whole payload, before the first piece reaches the application.
  // Answers the stream to deliver to, or undefined when the payload is not
  // delivered at all -- a discarded frame, or a fatal error.
  _accountData(sid, l) {
    const stream = this._streams.get(sid);
    if (stream === undefined) {
      // A stream we refused or that a reset ended can still have data in flight from
      // the peer -- it sent before our RST arrived. Ignore those bytes, but give
      // the connection window credit for them, or enough refused uploads would
      // slowly deadlock the session.
      if (this._isGone(sid)) {
        this._connRecvUsed += l;
        return undefined;
      }
      // RFC 9113 5.1 and 8.2: the peer already closed the message with its END_STREAM, so a DATA
      // that follows it names a stream that has nothing left to receive. h2lean ends the connection
      // with STREAM_CLOSED -- the discretion 5.1 grants a closed stream ("MAY ... treat ... as a
      // connection error") and what h2spec's closed checks wait for; a silent discard is legal by
      // the letter but the conformance tool times out on it, and this is the just-closed id (it left
      // the table in this read), not the never-opened id of the skip branch below. node agrees here
      // (measured: GOAWAY(STREAM_CLOSED), "DATA: stream in half-closed(remote)").
      //
      // Note what the tool wants here and what the RFC says: h2spec 2.6.0 quotes RFC 7540's
      // "MUST treat that as a connection error of type STREAM_CLOSED", RFC 9113 5.1 turned that
      // into a "MAY ... as a connection error", and both stacks answer this shape the same way.
      // The arm that fails on both stacks is the other one -- the frame that arrives AFTER the
      // answer closed the stream, which is discarded below -- and it is not to be "fixed" by
      // ending the connection here (AGENTS.md 10).
      if (sid <= this._maxGoneSid && this._ended.has(sid)) {
        this._fatal(STREAM_CLOSED, 'DATA after the peer ended the stream');
        return undefined;
      }
      // Neither refused, reset nor finished: an id this side has never been told about, which is
      // the 'idle' state of 5.1, and DATA is allowed in 'open' and 'half-closed (local)' only.
      // Measured on node (probe cases U5, U13, U14): GOAWAY(PROTOCOL_ERROR) -- including for the
      // connection-level sid 0 and for an even id, neither of which a client may ever open.
      // Even ids this side pushed are known (reserved-local): a late DATA for one that already
      // closed is the discard of 5.1, not the idle error. Only even ids above the highest push
      // id ever allocated are truly unknown.
      if (sid === 0 || ((sid & 1) === 0 && sid > this._nextPushSid - 2)
        || ((sid & 1) !== 0 && sid > this._maxInboundSid)) {
        this._fatal(PROTOCOL_ERROR, 'DATA on a stream in the idle state');
        return undefined;
      }
      // An id at or below the highest one opened that this side never saw: a peer may skip ids,
      // and 5.1's discard is what node answers for it (probe cases U18, U20). It is also the
      // answer for a frame that arrives after this side's own answer closed the stream: RFC 9113
      // 5.1 allows a closed stream to be discarded ("An endpoint MUST minimally process and then
      // discard any frames it receives in this state"), node stays silent there (probe case U1
      // with the two frames in separate reads: ACK ANSWERED), and h2spec's http2/5.1 'closed'
      // arms fail on both stacks because of it. Silence is the RFC's answer, not a bug -- do not
      // end the connection here to satisfy the tool (AGENTS.md 10).
      this._connRecvUsed += l;
      return undefined;
    }
    if (stream._state.remoteClose === 1) {
      // The same rule while the stream is still in the table, which is how it reaches a server that
      // has not answered yet: measured on node (probe cases U10, U11) in both batching shapes, the
      // connection ends. RFC 9113 6.1 reads a DATA on a stream outside "open"/"half-closed(local)"
      // as a stream error of type STREAM_CLOSED, and h2spec's half-closed(remote) DATA and 6.1 checks
      // accept the reset, the GOAWAY, or a closed connection -- but node makes no present/closed
      // distinction and answers the connection error below on BOTH stacks, so h2lean keeps node's
      // verdict here rather than the stream error (which regressed the tool's DATA echo). Leaving it
      // is the honest call: it is node's deviation, the parity rule keeps it, and 5.1's closed-state
      // read is the discretionary one ("MAY ... treat ... as a connection error"). The arms that
      // fail on both stacks are the ones the tool writes for a frame that arrives after the answer
      // closed the stream -- the discard above -- not this one.
      this._fatal(STREAM_CLOSED, 'DATA after the peer ended the stream');
      return undefined;
    }
    if (l > this.state.localWindowSize) {
      this._fatal(FLOW_CONTROL_ERROR, 'connection flow control window exceeded');
      return undefined;
    }
    // The per-stream half of the same rule. node's nghttp2 counts the bytes RECEIVED
    // against the stream window as frames arrive, and consumption only grants credit
    // back through WINDOW_UPDATE (node sets NO_AUTO_WINDOW_UPDATE in its own C++).
    // A stream that overruns its window therefore kills the connection with an empty
    // GOAWAY(FLOW_CONTROL_ERROR) and ERR_HTTP2_ERROR "Protocol error" on both the
    // session and the stream, whether or not the application is reading -- measured on
    // a live node server with a flowing window of 18 (two 18-byte chunks delivered,
    // GOAWAY last stream 13 on the third) and a paused window of 36 (no data delivered,
    // GOAWAY on the third). The stream error is reported without an RST_STREAM: the
    // connection error's GOAWAY is the only frame on the wire.
    if (l > stream._state.localWindowSize) {
      this._fatal(FLOW_CONTROL_ERROR, 'Protocol error', 'ERR_HTTP2_ERROR', '', -505);
      stream._tick(() => stream.emit('error', nghttpError(-505, 'Protocol error')));
      return undefined;
    }
    // RFC 9113 8.2 makes content-length a promise, and the body may not run past it. Measured
    // on node (h2spec http2/8.1.2.6): the frame that crosses the line ends the CONNECTION --
    // GOAWAY(INTERNAL_ERROR) -- rather than the stream, because nghttp2 reads an overflow as a
    // failure of the messaging layer, not of one request. The other direction, too few octets,
    // cannot be seen before the message ends: that one is caught in Http2ServerStream._remoteEnded()
    // and is a stream error. Both compare against the octets of this stream's body, padding
    // excluded, which is what `l` is here.
    if (stream._expLen >= 0 && stream._bodyLen + l > stream._expLen) {
      // The same refuse-time rule as _streamError, for the connection-level refusal:
      // nghttp2 discards the stream's queued answer here too (probe cases N1, N2,
      // P8 -- an open-time handler stages HEADERS in this same read batch), so only
      // the GOAWAY reaches the peer. Purging just this stream keeps answers to other
      // streams in the batch intact.
      this._purgeQueued(new Set([stream.id]));
      this._fatal(INTERNAL_ERROR, `body of ${stream._bodyLen + l} octets against ` +
        `content-length ${stream._expLen}`);
      return undefined;
    }
    stream._bodyLen += l;
    this.state.localWindowSize -= l;
    this.state.effectiveRecvDataLength += l;
    stream._state.localWindowSize -= l;
    return stream;
  }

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
    const stream = this._accountData(sid, l);
    if (stream === undefined) {
      return;
    }
    // The stream decides when the credit is released: at once if the application
    // is reading, later if it is not. Either way the buffer it takes is one it may
    // keep: a view of the chunk node read off the socket, which node never writes
    // into again (tools/probe-read-allocator.js). A padded frame's payload is a
    // view too -- the pad length and the padding are taken off the view before
    // this point, so the copy is gone from this path as well. Nothing here is
    // recycled underneath the application, so the receive path needs no copy.
    stream._recvData(buf.subarray(p, p + l));
    // 'end' must follow the last 'data'
    if (flags & F_END_STREAM) {
      stream._remoteEnded();
    }
  }


  _onWindowUpdate(sid, inc) {
    if (inc === 0) {
      this._fatal(PROTOCOL_ERROR, 'WINDOW_UPDATE with zero increment'); return;
    }
    if (sid === 0) {
      const win = this._connSendWin + inc;
      if (win > 0x7fffffff) {
        this._fatal(FLOW_CONTROL_ERROR, 'Flow control error', 'ERR_HTTP2_ERROR', '', -524);
        return;
      }
      this._connSendWin = win;
      this.state.remoteWindowSize = win;
      this._releaseAll();
      return;
    }
    const stream = this._streams.get(sid);
    if (stream === undefined) {
      // RFC 9113 5.1: an id above the highest one this side has ever opened names a stream in
      // the 'idle' state, and 6.9 lets WINDOW_UPDATE be sent only in 'open' and 'half-closed
      // (local)'. Measured on node (h2spec http2/5.1 and 6.9), WINDOW_UPDATE for an idle stream
      // is GOAWAY(PROTOCOL_ERROR). For an id at or below the highest one opened the stream has
      // been answered, refused or reset -- a credit note that arrived late -- and node drops it,
      // so this does too rather than turning the peer's own in-flight frame into an error.
      // Even push ids are compared against the highest push id allocated, not the inbound line.
      if (sid > ((sid & 1) !== 0 ? this._maxInboundSid : this._nextPushSid - 2)) {
        this._fatal(PROTOCOL_ERROR, 'WINDOW_UPDATE on an idle stream');
      }
      return;
    }
    const next = stream._sendWin + inc;
    if (next > 0x7fffffff) {
      // RFC 9113 6.9.1 makes a send-window overflow a connection error, and nghttp2
      // agrees for the per-stream window exactly as for the connection's (measured on
      // a live node v26.12.1 server: GOAWAY(FLOW_CONTROL_ERROR) with lastStreamID
      // naming the stream, no RST_STREAM, ERR_HTTP2_ERROR on the stream and the
      // session). A stream-level reset here would leave the connection alive for a
      // peer that has already broken its window budget.
      this._fatal(FLOW_CONTROL_ERROR, 'Flow control error', 'ERR_HTTP2_ERROR', '', -524);
      return;
    }
    stream._sendWin = next;
    if (stream._queued !== null) {
      this._release(stream);
    }
    if (this._outLen >= 32 * 1024) {
      this._flush();
    }
  }

  // What this connection currently costs in answers it cannot send. Two terms because the flood
  // that needs bounding is many small stalled responses, and charging only their payloads would let
  // 10 MB of bound stand for hundreds of thousands of live stream records -- see the charge comment
  // above for the measurement.
  _heldCost() {
    return this._heldBytes
      + (this._blocked === null ? 0 : this._blocked.size * STREAM_HOLD_CHARGE);
  }

  // The bytes this session actually holds, read on demand instead of maintained
  // as a counter: there is no calibration to keep in sync when one of the
  // buffers grows or is handed to the socket, and each term is the buffer's own
  // byteLength. Views of a socket read are not counted -- the session does not
  // own that memory (AGENTS.md §5) -- and a stage already queued belongs to the
  // socket queue, bounded separately by MAX_OUT_BATCH. The decoder's Huffman
  // scratch is one process-level buffer shared by every session, not connection
  // memory, so it is not counted here either.
  get _memUsed() {
    return this._fragHdr.byteLength
      + this._hdrPrefix.byteLength
      + (this._fragCtrl === null ? 0 : this._fragCtrl.byteLength)
      + (this._stage === null ? 0 : this._stage.byteLength)
      + (this._hdr === null ? 0 : this._hdr.byteLength)
      + this._heldBytes;
  }

  // Only streams that actually stalled are worth revisiting. Scanning every
  // stream on each connection-level WINDOW_UPDATE looks harmless at low load
  // and is quadratic under a large response body (OPTIMIZATION.md item 19).
  _releaseAll() {
    const blocked = this._blocked;
    if (blocked === null || blocked.size === 0) {
      return;
    }
    for (const s of blocked) {
      if (s._queued !== null) {
        this._release(s);
      }
    }
  }

  _release(stream) {
    const q = stream._queued;
    const max = this.remoteSettings.maxFrameSize;
    while (q.length > 0) {
      const buf = q[0];
      let sent = 0;
      while (sent < buf.length) {
        const room = Math.min(this._connSendWin, stream._sendWin, max,
          MAX_OUT_BATCH - this._outLen - HEADER_LEN);
        if (room <= 0) {
          // keep the unsent remainder where the next release can find it: that is a
          // WINDOW_UPDATE for a credit stall and a write callback for a full queue
          if (sent > 0) {
            q[0] = buf.subarray(sent);
          }
          return;
        }
        const take = Math.min(room, buf.length - sent);
        const last = q.length === 1 && sent + take === buf.length && stream._endQueued;
        // same whole-chunk skip as sendData(): take === buf.length means sent === 0
        this._frame(DATA, last ? F_END_STREAM : 0, stream.id,
          take === buf.length ? buf : buf.subarray(sent, sent + take), true);
        this._connSendWin -= take;
        stream._sendWin -= take;
        // DATA released by WINDOW_UPDATE credit counts as progress for the
        // write-in-progress idle guard, just as DATA sent by sendData() does.
        this._dataSentBytes += take;
        // the byte is no longer held once the frame is on its way to the socket
        this._heldBytes -= take;
        sent += take;
      }
      q.shift();
    }
    stream._queued = null;
    // the credit stall that set the Duplex needDrain report is over. Clearing
    // the same bit the deferred length reset reads keeps one drain per stall.
    stream._needDrain = false;
    if (stream._writableState !== undefined) {
      stream._writableState.needDrain = false;
    }
    this._blocked.delete(stream);
    this.state.outboundQueueSize = this._blocked.size;
    // A trailer block stashed by sendTrailers() belongs after the body it follows, and it
    // carries the END_STREAM the body was not allowed to send (RFC 9113 6.1: a trailing
    // HEADERS precedes the close -- measured against node: HEADERS/EH DATA HEADERS/ES/EH).
    // A zero-length stash is the marker for an empty trailer map: no HEADERS goes out at
    // all, the withheld END_STREAM rides on an empty DATA (lib/server/Http2ServerStream.js sendTrailers).
    if (stream._pendingTrailers !== null) {
      const trailers = stream._pendingTrailers;
      stream._pendingTrailers = null;
      if (trailers.length === 0) {
        this._frame(DATA, F_END_STREAM, stream.id, null);
      } else if (this._writeBlockAt(stream.id, trailers, { trailer: true },
        HEADERS, true, undefined, true)) {
        // The bound is checked when the block is framed, not when sendTrailers() stashed
        // it: nghttp2 compares the estimate at prep time, whenever that happens. Measured
        // on v26.12.1 with a 200 000-octet body ahead of a 64 KiB trailer: frameError
        // (1, 6, sid), rstCode 6, session close -- the transcript of the unstashed case.
        stream._blockRefused = true;
      }
      stream._endLocalSide();
    }
    // the writable side accepted bytes again: res.on('drain') is how an
    // application is allowed to resume writing after write() returned false
    stream._tick(emitDrainNT, stream);
    if (stream._endQueued) {
      stream._endLocalSide();
    }
    if (this._outLen >= 32 * 1024) {
      this._flush();
    }
  }

  _onRst(sid, code) {
    // The budget is charged per frame received, before anything else and whether or not
    // the stream is still known: what is being limited is the rate at which a peer can
    // make us do this work, not the work of one particular stream.
    //
    // The clock is sampled only when the bucket has run empty. Deferring it is exactly
    // equivalent to refilling every second: between two samples the balance only
    // decreases, and min(burst, v + g1 + g2) == min(burst, min(burst, v + g1) + g2) for
    // non-negative gains, so one catch-up grant gives the same balance as stepwise ones
    // (OPTIMIZATION.md item 20 for the measured share of Date.now()).
    if (this._rstTokens === 0) {
      const d = ((Date.now() / 1000) | 0) - this._rstSec;
      if (d > 0) {
        this._rstSec += d; // never behind the sample we just took
        const gained = RST_RATE * d;
        this._rstTokens = gained > RST_BURST ? RST_BURST : gained;
      }
      if (this._rstTokens === 0) {
        this._fatal(INTERNAL_ERROR, 'RST_STREAM: too many resets in a short period');
        return;
      }
    }
    this._rstTokens--;

    if (sid === 0) {
      // RFC 9113 6.4: RST_STREAM always applies to a stream, so 0 is not a value it may carry.
      // Measured on node (h2spec http2/6.4): GOAWAY(PROTOCOL_ERROR), not a reset of nothing.
      this._fatal(PROTOCOL_ERROR, 'RST_STREAM with stream id 0');
      return;
    }
    const stream = this._streams.get(sid);
    if (stream === undefined) {
      // As for WINDOW_UPDATE: an id this side never opened names an 'idle' stream, and 6.4
      // allows RST_STREAM in 'open' and 'half-closed (local)' only. Measured on node (h2spec
      // http2/5.1 and 6.4): GOAWAY(PROTOCOL_ERROR). A reset for a stream that has already been
      // answered or refused is the peer's own late frame and is dropped.
      // Even push ids are compared against the highest push id allocated, not the inbound line.
      if (sid > ((sid & 1) !== 0 ? this._maxInboundSid : this._nextPushSid - 2)) {
        this._fatal(PROTOCOL_ERROR, 'RST_STREAM on an idle stream');
        return;
      }
      // Below the line the reset lands, even if there is nothing left to reset: it is the peer
      // closing the stream, and whatever it had already put on the wire for that id is then the
      // discard of 5.1 rather than the error of a frame after the peer's END_STREAM (U12, U19).
      this._rememberKilled(sid);
      return;
    }
    // The peer's RST_STREAM closes both halves at once: same teardown as our own
    // reset. Whether the application hears 'aborted' is decided there, by
    // whether the response was still open (lib/server/Http2ServerStream.js, _destroy). The error it
    // hears is the code's own name, and codes 0 and 8 are not errors at all.
    stream._destroy(code, false, streamErrorOf(code), false, true);
  }

  get goawayCode() {
    return this._goawayCode === null ? NO_ERROR : this._goawayCode;
  }

  get goawayLastStreamID() {
    return this._goawayLastStreamID || 0;
  }

  _onGoaway(buf, start, len) {
    // node begins this handler with `if (session.destroyed) return;`, because its nghttp2 handle
    // can report a frame after the session was destroyed. h2lean cannot: _dispatch() answers with
    // `this._open` and the read batch stops at the frame that destroyed the session, so a
    // destroyed session has no frames left to reach. That stop is what is tested -- in
    // test/goaway.test.js, 'the read batch stops at the frame that destroyed the session' -- and
    // a second check down here would be a line no test can ever make fail.
    if (len < 8) {
      this._fatal(FRAME_SIZE_ERROR, 'GOAWAY payload too short'); return;
    }
    const lastStreamID = buf.readUInt32BE(start);
    // nghttp2 refuses an odd Last-Stream-ID on an inbound GOAWAY: measured on v26.12.1,
    // every odd id (1, 3, 5, 0x7fffffff) raises ERR_HTTP2_ERROR/"Protocol error" no matter
    // which streams the peer opened, while every even id -- even one above the highest
    // received -- is accepted. The check lives in the C layer, not in core.js's onGoawayData.
    if ((lastStreamID & 1) !== 0) {
      this._fatal(PROTOCOL_ERROR, 'Protocol error', 'ERR_HTTP2_ERROR',
        'GOAWAY: invalid last_stream_id', -505);
      return;
    }
    this._goawayLastStreamID = lastStreamID;
    this._goawayCode = buf.readUInt32BE(start + 4);
    // the debug data goes to the application, which may keep it: the same reason as
    // the PING payload above. allocUnsafe + copy instead of Buffer.from(subarray) for
    // the pooled allocation (lib/headers.js, block cache). Node's copy comes out of
    // the C++ layer as a fresh buffer, so it does not move under the application there.
    let debug;
    if (len > 8) {
      debug = Buffer.allocUnsafe(len - 8);
      f.copyInto(debug, 0, buf, start + 8, start + len);
    }
    this.emit('goaway', this._goawayCode, this._goawayLastStreamID, debug);
    // node's rule on receipt (onGoawayData in internal/http2/core): a GOAWAY with NO_ERROR
    // starts a graceful shutdown of our own -- no new streams, existing ones finish naturally,
    // and we answer with our GOAWAY -- while any other code destroys the session at once. The
    // destroy is asked for with NO_ERROR even then, because the code that arrived describes the
    // PEER's reason, not a failure of this side; `goawayCode` keeps what was received.
    //
    // Streams above the peer's lastStreamID are deliberately NOT torn down here. That is what a
    // GOAWAY means -- the sender will not process anything newer -- and the streams it names are
    // the ones the SENDER opened; a server told to stop at stream 0 still owes an answer for the
    // request already in front of it. We destroyed them with PROTOCOL_ERROR, which closed a live
    // request the moment the peer said goodbye: measured against node on that shape (a request
    // that is not answered, then GOAWAY(NO_ERROR, lastStreamID 0)), node reports
    // closed && !destroyed with the stream still open, us a finished teardown.
    if (this._goawayCode === NO_ERROR) {
      this.close(); return;
    }
    // Any other code: node destroys the session at once, telling the application with
    // ERR_HTTP2_SESSION_ERROR -- carrying the code that arrived, in node's own words -- and
    // putting GOAWAY(NO_ERROR) on the wire, because there was no failure on this side.
    this.destroy(errorOf('ERR_HTTP2_SESSION_ERROR',
      `Session closed with error code ${this._goawayCode}`), NO_ERROR);
  }

  // ---- flow control credit, released on consumption -------------------------
  // RFC 9113 5.2.2 and 6.9: flow control exists so that a receiver unable to process
  // one stream's data can still serve the rest of the connection, and WINDOW_UPDATE is
  // the only way to give that credit back. So credit returns when the application has
  // actually taken the bytes, not when they land. That is what backpressure means in
  // HTTP/2: a body nobody reads costs the sender, not our heap. The connection
  // window is accounted separately because it must be restored even for a stream
  // that is destroyed before anyone reads it -- see _abandon().
  _consume(stream, n) {
    stream._recvUsed -= n; // connection share, released below
    this._connRecvUsed += n;
    // The peer's stream window only grows when we grant it. node's nghttp2 grants
    // consumed bytes in half-window steps and lets only ONE window update per stream
    // be queued at a time: the queued flag clears when the frame is sent, which here
    // is _endBatch()/_flush(). That is why a burst of DATA overruns the stream window
    // after the first grant rather than after every frame (measured on a live node
    // server: two 18-byte chunks with a window of 18, three with a window of 36).
    stream._unannounced += n;
    if (!stream._wuQueued) {
      const owed = stream._streamInitialWindow - stream._state.localWindowSize;
      const inc = Math.min(stream._unannounced, owed);
      if (inc >= (stream._streamInitialWindow >> 1)) {
        stream._unannounced -= inc;
        stream._state.localWindowSize += inc;
        stream._wuQueued = true;
        // In a read batch _endBatch clears the flag once the batch is flushed.
        // Between batches _windowUpdate schedules its own flush and there is no
        // _endBatch coming, so it has to be cleared here or this stream could
        // never be granted credit again (a reader arriving on a timer stalls
        // the sender permanently).
        if (this._inBatch) {
          this._wuStreams.push(stream);
        } else {
          stream._wuQueued = false;
        }
        this._windowUpdate(stream.id, inc);
      }
    }
    // A reader that shows up between batches (a timer, an await) has to be able
    // to unblock the sender on its own: _endBatch() is not coming this turn.
    if (!this._inBatch) {
      this._creditConnection();
    }
  }

  // The connection-level half of the credit, coalesced into one frame.
  _creditConnection() {
    // Not every consumed octet is worth a frame. WINDOW_UPDATE is a signal about space, not an
    // accounting entry, and node's nghttp2 likewise lets the connection window run down before it
    // releases anything: measured on h2spec's http2/6.1 sequence (four octets discarded on a stream
    // that had already closed), our flush-per-read-batch put a WINDOW_UPDATE(sid 0) on the wire in
    // front of the frame the tool was waiting for, where node sent nothing at all. Measured on a
    // 640 KiB upload (tools/probe-conn-credit.js): node releases the connection window in steps of
    // 32768 octets -- half the 65535 it advertises -- and the same threshold here takes h2lean's
    // cadence from one frame per read batch to the same half-window steps, at the same throughput.
    // connectionWindowSize raises the connection's receive window, so the step has to follow the
    // effective window, not the per-stream SETTINGS value (measured with the option at 1048576:
    // node grants 524288 at a time after the start-of-session increase). A peer that keeps
    // sending is therefore credited before its window can run out, so the anti-deadlock rule that
    // this counter exists for still holds; below the threshold the bytes stay owed, and the next
    // batch pays them.
    if (this._connRecvUsed < this.state.effectiveLocalWindowSize >> 1) {
      return;
    }
    const inc = this._connRecvUsed;
    this._connRecvUsed = 0;
    this.state.localWindowSize += inc;
    this._windowUpdate(0, inc);
  }

  // Bytes that will never be read: the stream's own window no longer matters,
  // but the connection's share has to come back or the session deadlocks.
  _abandon(stream) {
    if (stream._recvUsed > 0) {
      this._connRecvUsed += stream._recvUsed;
      stream._recvUsed = 0;
      if (!this._inBatch) {
        this._creditConnection();
      }
    }
  }

  _endBatch() {
    this._creditConnection();
    this._flush();
    // The batch's WINDOW_UPDATE frames are on the wire now: node clears a stream's
    // queued-update flag when the frame is sent, so the next consumption may grant
    // that stream more credit. Leftover consumed bytes stay in _unannounced until
    // the application takes more data -- nothing is granted to a reader that stopped.
    for (const stream of this._wuStreams) {
      stream._wuQueued = false;
    }
    this._wuStreams.length = 0;
    if (this._closing && this._liveStreams === 0) {
      // The same finish the stream teardown uses, not a raw socket.end(): the
      // flush above only HANDS the batch to the socket (_frozenLen covers it
      // until the write callback), and ending here ahead of that callback put
      // the FIN in front of a response still in flight -- the write after end
      // was dropped and the peer never saw the HEADERS (measured on live node, the
      // upstream capture-rejection shape).
      // _maybeFinishClose waits for _outLen/_frozenLen/_stageLen to clear.
      this._maybeFinishClose();
    }
  }

  // ---- errors and lifecycle ---------------------------------------------------
  _onFrameError(err, sid) {
    if (err instanceof HPackError) {
      this._fatal(COMPRESSION_ERROR, err.message);
      return false;
    }
    const code = typeof err.code === 'string' ? err.code : '';
    if (code.startsWith('ERR_HTTP2') || code === 'ERR_INVALID_HTTP_TOKEN') {
      // the peer handed us something we refuse to interpret
      if (sid !== 0 && this._streams.has(sid)) {
        this._streamError(this._streams.get(sid), PROTOCOL_ERROR, err.message);
      } else {
        this._fatal(PROTOCOL_ERROR, err.message);
      }
      return false;
    }
    this._fatal(INTERNAL_ERROR, err.message);
    return false;
  }

  // Count an invalid frame from the peer. node's OnInvalidFrame (node_http2.cc)
  // increments for every counted refusal and trips only when the PRE-increment
  // count passes maxSessionInvalidFrames (`invalid_frame_count_++ >
  // max_invalid_frames`): with the default 1000 the 1002nd violation closes and
  // the first 1001 are refused per stream -- measured on a live node 26 server
  // (budget 3: four violations tolerated, the fifth trips). Returns true on the
  // killing frame; the caller still shapes that frame's own refusal (a live
  // stream takes its RST_STREAM(PROTOCOL_ERROR) with the too-many code as its
  // error, a stream the session never opened takes nothing) and then closes the
  // session with _fatalTooMany().
  _recordInvalidFrame() {
    return this._invalidFrames++ > this._maxInvalidFrames;
  }

  // The budget trip, measured on a live node 26 server (budget 3): the GOAWAY
  // carries INTERNAL_ERROR with EMPTY debug data and the highest id the peer
  // reached, and the session error is node's custom_recv_error_code_ --
  // ERR_HTTP2_TOO_MANY_INVALID_FRAMES -- not the ERR_HTTP2_SESSION_ERROR of an
  // ordinary fatal.
  _fatalTooMany() {
    this._fatal(INTERNAL_ERROR, TOO_MANY_INVALID_FRAMES,
      'ERR_HTTP2_TOO_MANY_INVALID_FRAMES', '');
  }

  _streamError(stream, code, msg, errCode) {
    // nghttp2 discards the stream's queued outbound state when it refuses it, so
    // the peer sees only the reset and never an answer staged in the same read
    // batch (tools/probe-inbound-limits.js M1, M1b, N1, N2, P6, P8 -- three runs
    // each, no variation). Every bare sendRst() site above runs before a stream
    // object exists, so nothing can be queued for that sid there: _streamError
    // is the only refuse-time point with an answer to discard.
    this._purgeQueued(new Set([stream.id]));
    this.sendRst(stream.id, code);
    this._flush();
    // The caller emits the specific inbound-refusal error itself below; do not let
    // _destroy synthesize a second one from the code.
    stream._destroy(code, false, undefined, true);
    // No 'frameError' here. node's onFrameError is the SEND-error path -- its own comment
    // says "Called by the native layer when an error has occurred sending a frame. This
    // should be exceedingly rare." (core.js:675) -- and it emits (type, code, id). An
    // inbound refusal is not that: measured on a live node 26 server for a trailer block
    // carrying a pseudo-header, a trailer block without END_STREAM, a WINDOW_UPDATE
    // overflowing the send window, a connection-specific request field and an unknown
    // request pseudo-header, node emitted no 'frameError' on the stream or the session in
    // any of the five. This used to emit one on the session with
    // the id and the code swapped and DATA hardcoded as the type; the outbound sites
    // (_refuseSend, the PUSH_PROMISE bound) are the ones that match node's event.
    stream._tick(() => stream.emit('error',
      errorOf(errCode !== undefined ? errCode : 'ERR_HTTP2_STREAM_ERROR', msg)));
  }

  _fatal(code, msg, errCode, debugData, ngerrno) {
    if (!this._open) {
      return;
    }
    // last-stream id names the far side of the retry boundary: a stream whose HEADERS
    // was accepted but whose block was refused was reached, and node names it (see
    // _reachedSid) -- naming only the streams a stream object was made for would tell
    // the peer it may retry a request that was already acted on
    const reached = this._maxInboundSid > this._reachedSid ? this._maxInboundSid : this._reachedSid;
    // debugData: the invalid-frame budget trip carries none on the wire (measured
    // on node: GOAWAY(INTERNAL_ERROR) with an empty debug field), while the error
    // the application sees still has node's message.
    const tail = debugData !== undefined ? debugData : msg;
    if (this._writing) {
      // A batch is already on the socket: staging the GOAWAY behind it loses it,
      // because _writePending() drops whatever is queued once _open goes false and
      // destroy() below sets _open false before the in-flight write completes --
      // measured on the invalid-frame budget trip, where the killing frame's own
      // RST_STREAM is the write in flight and the GOAWAY never reached the peer.
      // Socket writes keep their order, so the GOAWAY goes straight to the socket
      // and lands after that batch; anything still staged was produced before the
      // fatal and is dropped by _writePending(), as before.
      const tlen = tail ? Buffer.byteLength(tail) : 0;
      const buf = Buffer.allocUnsafe(HEADER_LEN + 8 + tlen);
      writeHeader(buf, 0, 8 + tlen, GOAWAY, 0, 0);
      buf.writeUInt32BE(reached >>> 0, HEADER_LEN);
      buf.writeUInt32BE(code, HEADER_LEN + 4);
      if (tlen) {
        buf.write(tail, HEADER_LEN + 8);
      }
      this._socket.write(buf);
      this._goawaySent = true;
    } else {
      this.sendGoaway(reached, code, tail);
      this._flush();
    }
    const err = ngerrno !== undefined
      ? nghttpError(ngerrno, msg)
      : errorOf(errCode !== undefined ? errCode : 'ERR_HTTP2_SESSION_ERROR', msg);
    err.http2Code = code;
    this.destroy(code, undefined, true);
    if (this.listenerCount('error') > 0) {
      this.emit('error', err);
    }
  }

  // Takes the stream object, not the id: the caller always holds it, and
  // Map.delete already reports whether the entry was there. `killed` says which of the two ways a
  // stream leaves the table it is: a reset (ours or the peer's) or the end of the message.
  _dropStream(stream, killed) {
    if (!this._streams.delete(stream.id)) {
      return;
    }
    this._liveStreams--;
    // _memUsed is read from the buffers themselves: the parked bytes this
    // stream may have held leave the charge with the stream object, so a
    // drained connection can open streams again.
    // inbound bytes the application never got still owe the connection window
    this._abandon(stream);
    if (killed) {
      // remember the id: DATA the peer already put on the wire will turn up next
      this._rememberKilled(stream.id);
    } else {
      // The other memory, and the shorter one by design: reaching here means both halves closed on
      // their own terms, so the remote half was closed by the peer's END_STREAM (it is the only
      // thing that sets remoteClose besides a reset, and a reset takes the path above). A frame for
      // that id is then the error of RFC 9113 5.1 -- until this read batch is over.
      this._rememberEnded(stream.id);
    }
    // a stalled stream that gets reset must not be kept alive by the blocked set
    if (this._blocked !== null) {
      this._blocked.delete(stream);
    }
    // and the bytes it was holding leave the charge with it, or the session would go on paying for
    // a queue that no longer exists and refuse requests it could now serve
    if (stream._queued !== null) {
      for (const b of stream._queued) {
        this._heldBytes -= b.length;
      }
      stream._queued = null;
    }
    // a closing session whose last stream has gone has nothing left to carry
    if (this._closing) {
      this._maybeFinishClose();
    }
  }

  // The three memories below all hold ids a peer may still have frames in flight for.
  // Membership is all anyone asks of them, so each is a Set, and _maxGoneSid lets a
  // never-seen id skip all of them before the first hash.

  // A request refused before a stream was created. The id is remembered so its in-flight
  // DATA is a discard (RFC 9113 5.1) instead of an error on an idle stream.
  _rememberRefused(sid) {
    this._refused.add(sid);
    if (sid > this._maxGoneSid) {
      this._maxGoneSid = sid;
    }
    if (this._refused.size > MAX_REFUSED_HISTORY) {
      this._refused.delete(this._refused.values().next().value);
    }
  }

  // A stream that ended on its own terms in this read batch: a frame for it is the error
  // of 5.1 until the next read clears the memory.
  _rememberEnded(sid) {
    if (this._ended.size < MAX_DROPPED_HISTORY) {
      this._ended.add(sid);
      if (sid > this._maxGoneSid) {
        this._maxGoneSid = sid;
      }
    }
  }

  // Recently finished stream ids: a peer that is mid-upload keeps sending DATA
  // for them, and those frames are ours to ignore, not to treat as an error.
  _isGone(sid) {
    if (sid > this._maxGoneSid) {
      return false;
    }
    return this._refused.has(sid) ||
           (this._dropped !== null && this._dropped.has(sid));
  }

  // An id that a reset ended. Reached from _dropStream for a stream that was still in the table,
  // and from _onRst for one that was not: a reset that arrives for a stream this side has already
  // finished is the peer telling it to stop, and the frames it had put on the wire before that are
  // then the discard of RFC 9113 5.4 rather than the "after the peer's own END_STREAM" error.
  // Measured: node answers nothing at all for HEADERS|END_STREAM, RST_STREAM, DATA (probe U12).
  _rememberKilled(sid) {
    if (this._dropped === null) {
      this._dropped = new Set();
    }
    this._dropped.add(sid);
    if (sid > this._maxGoneSid) {
      this._maxGoneSid = sid;
    }
    if (this._dropped.size > MAX_DROPPED_HISTORY) {
      this._dropped.delete(this._dropped.values().next().value);
    }
  }

  close() {
    // node bails on both flags: a destroyed session cannot be closed, and close() is not a way
    // to undo a destroy.
    if (this.closed || this.destroyed) {
      return this;
    }
    this.closed = true;
    this._closing = true;
    this.sendGoaway(this._maxInboundSid, NO_ERROR);
    this._flush();
    this._maybeFinishClose();
    return this;
  }

  // node's [kMaybeDestroy](), plus the graceful close that nghttp2 completes for it: once the
  // session has nothing left to carry the connection is let go, and a session that still has
  // streams or bytes on their way is not. It is looked at when close() is asked for and when the
  // last stream goes, because close() typically hands its GOAWAY over and finds `_frozenLen`
  // covering it -- and a session that is closed with a live stream has to be finished by the
  // stream's own teardown rather than left sitting in server.sessions with the listening server
  // waiting on it.
  _maybeFinishClose() {
    if (!this.closed || this.destroyed) {
      return;
    }
    // _stageLen counts bytes serialised into the staging buffer but not yet
    // committed to a write (_outLen only sees them once _writePending runs).
    // Without it a response staged in the same turn as close() -- the handler
    // answers and then calls server.close() -- was dropped: the FIN went out
    // ahead of the flush and the peer never saw the HEADERS (measured on live
    // node, the upstream capture-rejection shape).
    // With no streams left, only bytes stand between the close and its completion.
    // node's nghttp2 calls ongracefulclosecomplete once those bytes have drained;
    // here the write callback is that point. The request is one-shot and comes only
    // from a deferred predicate, so an ordinary write never looks at the close.
    if (this._liveStreams === 0) {
      this._closeAfterWrite = true;
    }
    if (this._liveStreams > 0 || this._outLen > 0 || this._frozenLen > 0 || this._stageLen > 0) {
      return;
    }
    this._closeAfterWrite = false;
    this._socket.end();
    this.destroy(NO_ERROR);
  }

  // node's routing for an async listener's rejection when EventEmitter
  // captureRejections is on (internal/http2/core.js:1668): a 'stream' listener's
  // rejection destroys that stream, every other event's destroys the session.
  [EventEmitter.captureRejectionSymbol](err, event, ...args) {
    if (event === 'stream') {
      args[0].destroy(err);
    } else {
      this.destroy(err);
    }
  }

  // node's signature is destroy(error = NGHTTP2_NO_ERROR, code): the first argument may be the
  // Error the application is handed, in which case the second is the code that goes on the wire.
  // That is exactly what a peer's GOAWAY does -- destroy(new ERR_HTTP2_SESSION_ERROR(code),
  // NO_ERROR) -- and the measurement below is what made the distinction visible: the application
  // is told WHY (the code that arrived) while the peer is told goodbye with NO_ERROR, because
  // this side did not fail. A number as the first argument is the numeric form of that same
  // call: core.js:1631-1635 turns any non-zero code into an ERR_HTTP2_SESSION_ERROR for
  // the application. The internal socket handlers and _fatal() pass `silent` to keep the
  // error they already report themselves (or their deliberate silence).
  destroy(error = NO_ERROR, code, silent) {
    // node's destroy() has no return statement (core.js:1622-1635).
    if (this.destroyed) {
      return;
    }
    let appError;
    if (typeof error === 'number') {
      code = error;
      if (!silent && code !== NO_ERROR) {
        appError = errorOf('ERR_HTTP2_SESSION_ERROR',
          `Session closed with error code ${code}`);
      }
    } else {
      appError = error;
      if (code === undefined) {
        code = INTERNAL_ERROR;
      }
    }
    // node's closeSession (internal/http2/core.js:1256-1267 on v26.15.0) calls
    // setTimeout(0) BEFORE setting SESSION_FLAGS_DESTROYED. setStreamTimeout's
    // destroyed guard then no longer swallows the clear, so `session.timeout`
    // reads 0 at 'close'. On v22.24.0/v24.24.0 the flag is set first and the
    // property still reads 30000 there; h2lean follows the reference binary.
    this.setTimeout(0);
    this.destroyed = true;
    // node hands the code to nghttp2 when the session is destroyed, and the peer receives a
    // GOAWAY carrying it -- measured against node 26: destroying an open session leaves the
    // peer with GOAWAY(NO_ERROR) on the wire and no local 'goaway' event on the session. The
    // frame has to be handed over before _open goes false, because _writePending() drops
    // whatever is queued once the session is not open. It is written even when a GOAWAY has
    // already arrived from the peer -- node answers one goodbye with one of its own -- and only
    // skipped when this side has already sent one (_fatal, close).
    if (this._open && !this._goawaySent) {
      this.sendGoaway(this._maxInboundSid, code);
      this._flush();
    }
    this._open = false;
    // `closed` is NOT touched here: node's closeSession() only sets the destroyed flag, so
    // `session.closed` keeps saying whether close() was asked for. Measured on a session
    // destroyed after a peer GOAWAY with a code: node reports closed:false destroyed:true.
    // _fatal already reports its own error on the session and on the stream, so
    // its silent destroy must not let the stream synthesize a second one from the
    // code. The flag is read by Http2ServerStream._destroy while the session is
    // still attached; the loop below is the one place every open stream is told.
    this._silentStreamDestroy = silent === true;
    for (const s of [...this._streams.values()]) {
      s._destroy(code, false, appError);
    }
    this._streams.clear();
    this._liveStreams = 0;
    if (this._idleTimer !== null) {
      idleClearTimeout(this._idleTimer);
      this._idleTimer = null;
    }
    // node's closeSession clears the 'timeout' listeners on teardown. The public
    // `timeout` property was cleared by the setTimeout(0) above, ahead of the
    // destroyed flag so setStreamTimeout's guard does not suppress it.
    this.removeAllListeners('timeout');
    // A ping whose pong can no longer arrive still owes its callback: node cancels the
    // outstanding ones with ERR_HTTP2_PING_CANCEL, and it does so off the synchronous path --
    // measured unfired both in destroy() and on process.nextTick, fired by setImmediate.
    if (this._pingQ.length > 0) {
      const pending = this._pingQ;
      this._pingQ = [];
      setImmediate(() => {
        for (const entry of pending) {
          entry.cb(pingCancelled());
        }
      });
    }
    // A settings submit whose ACK can no longer arrive still owes its callback: node cancels
    // the outstanding ones with ERR_HTTP2_SETTINGS_CANCEL, off the synchronous path -- same
    // shape as the ping cancellation above.
    if (this._settingsAcks.length > 0) {
      const pending = this._settingsAcks;
      this._settingsAcks = [];
      this._settingsPending = 0;
      setImmediate(() => {
        for (const entry of pending) {
          if (typeof entry.cb === 'function') {
            entry.cb(settingsCancelled());
          }
        }
      });
    }
    this._flush();
    // node's teardown shape (internal/http2/core.js, finishSessionClose): the socket is
    // ended first and the destroy waits for the write to be flushed, so the GOAWAY queued
    // above reaches the peer and the connection ends with a FIN instead of a reset.
    // h2lean used to destroy the socket outright, which threw that GOAWAY away and closed
    // the connection with a reset whenever the write had not reached the OS yet -- under
    // load that is what h2spec's http2/7 reads as a failure ("connection reset by peer"
    // where node's "connection closed" passes), measured in bench/micro/probe-goaway-ping.js.
    const socket = this._socket;
    if (socket.destroyed) {
      socket.destroy();
    } else if (this.closed) {
      // node's finishSessionClose ends the socket of a gracefully closing session,
      // resume()s it and waits for the peer rather than destroying it; 'close' is
      // emitted when the socket closes. Only a destroy of an open session destroys
      // the socket outright.
      socket.resume();
      socket.end();
    } else {
      socket.end(() => {
        setImmediate(() => socket.destroy());
      });
      // The bound: a peer that stopped reading holds the flush (and the FIN behind it)
      // forever, and the socket would stay on the heap with it. The timer is unref'd --
      // it must not keep the process alive -- and cleared as soon as the socket is gone.
      const grace = setTimeout(() => socket.destroy(), SOCKET_CLOSE_GRACE);
      if (typeof grace.unref === 'function') {
        grace.unref();
      }
      socket.once('close', () => clearTimeout(grace));
    }
    // node's closeSession() hands the streams their error first and the session gets it in
    // finishSessionClose() afterwards, which is the order the application sees: stream 'error',
    // stream 'close', session 'error', session 'close'.
    if (appError !== undefined) {
      this._tick(() => this.emit('error', appError));
    }
  }

  // The session's 'close', exactly once. node emits it when the SOCKET closes
  // (internal/http2/core.js, finishSessionClose: socket.on('close', () =>
  // emitClose(session, error))), and the server's own 'close' is emitted before it because
  // net.Server's handler was registered on the socket before this one.
  //
  // Moving it here is not optional. The socket half of node's teardown shape on its own (the
  // end-then-destroy in destroy()) left the session's 'close' coming out of destroy() on a
  // nextTick, where it OVERTOOK the server's own 'close' -- nine event-order traces went red
  // (simple, post, reset, clientReset, goaway, trailers, eof, eof-wait, eof-body) and all
  // twelve agree with node again only once the 'close' moved with it.
  _emitSessionClose() {
    if (this._closeEmitted) {
      return;
    }
    this._closeEmitted = true;
    // node's cleanupSession unbinds the proxy at session close; a saved proxy must
    // refuse use from this point, even if the socket's 'close' comes later.
    this._socketUnbound = true;
    this._proxySocket = undefined;
    this._tick(emitCloseNT, this);
  }

  _onSocketError(err) {
    // node ignores an ECONNRESET that arrives after a GOAWAY was received: "there's nothing we can
    // do and the other side is fully within its rights to do so" (socketOnError in
    // internal/http2/core). Telling the application about it turned a peer's ordinary hang-up
    // into a session error that node reports nothing for -- measured on the 'destroy' scenario,
    // where the peer destroys itself and the reset lands right behind its GOAWAY.
    if (err !== undefined && err.code === 'ECONNRESET' && this._goawayCode !== null) {
      this.destroy(NO_ERROR);
      return;
    }
    if (this.listenerCount('socketError') > 0) {
      this.emit('socketError', err);
    } else if (this.listenerCount('error') > 0) {
      this.emit('error', err);
    }
    this.destroy(NO_ERROR);
  }

  _onSocketClose() {
    // Restore the handle's original onread before the socket goes away. The slab
    // stays installed on the dying handle: useUserBuffer(null) crashes native.
    if (this._detachRead !== undefined) {
      this._detachRead();
      this._detachRead = undefined;
    }
    // node cleanupSession also unbinds the socket from the proxy: a Proxy saved by the
    // application refuses every further use with ERR_HTTP2_SOCKET_UNBOUND. Keep the real
    // socket for teardown bookkeeping and mark the proxy as unbound separately.
    this._socketUnbound = true;
    // release the ownership mark (node cleanupSession clears socket[kBoundSession])
    this._socket[kBoundSession] = undefined;
    // node cleanupSession also nulls the socket proxy so session.socket reads gone after close
    this._proxySocket = undefined;
    this._open = false;
    // node's socketOnClose (internal/http2/core.js:3653) sweeps every live and
    // pending stream with NGHTTP2_CANCEL *before* closeSession destroys the
    // session with NO_ERROR. closeStream records the code at entry and the later
    // destroy sees an already-closed stream, so rstCode stays 8. Do the same here;
    // the socket is already gone, and _destroy() skips sendRst once _open is false.
    for (const stream of [...this._streams.values()]) {
      stream.close(CANCEL);
    }
    if (!this.destroyed) {
      this.destroy(NO_ERROR);
    }
    this._emitSessionClose();
  }

  // Idle timeout, node's setTimeout semantics: it counts silence, so every read
  // batch refreshes the handle instead of allocating a new one, and calling
  // setTimeout twice replaces the previous timer rather than leaving it armed.
  //
  // Delays above 1 s are armed on the shared clock in lib/fast-timer.js: one 499 ms
  // libuv handle for the whole process instead of one per connection, and a
  // refresh() that is an array write rather than a uv_timer_reset syscall. The
  // cost is accuracy -- such a timeout fires within +/- 500 ms of the deadline.
  // Shorter delays keep a native handle, so a 600 ms timeout stays precise.
  setTimeout(ms, cb) {
    // node's setStreamTimeout (internal/stream_base_commons.js:245-249) returns
    // immediately on a destroyed session, then writes the raw delay onto it before
    // validating either argument. The clear on teardown is closeSession's explicit
    // setTimeout(0) in destroy(), made before the destroyed flag is set (v26.15.0).
    if (this.destroyed) {
      return this;
    }
    this.timeout = ms;
    ms = validateTimeout(ms, cb);
    if (this._idleTimer !== null) {
      idleClearTimeout(this._idleTimer);
      this._idleTimer = null;
    }
    if (ms === 0) {
      // node's setStreamTimeout removes the passed callback when disarming; re-arming with
      // a new callback instead leaves the old once-listener standing, the same way node's
      // clearTimeout leaves it -- only the timer is replaced, never the listeners.
      if (cb !== undefined) {
        this.removeListener('timeout', cb);
      }
      return this;
    }
    // node's setStreamTimeout registers the callback as a once('timeout') listener rather
    // than keeping it off to the side, so it runs in listener order, in the middle of the
    // emission. The server's arming (attachSession) depends on that position: node's
    // sessionOnTimeout reports to the server before any listener registered after it.
    if (cb !== undefined) {
      this.once('timeout', cb);
    }
    // the session is passed as the timer argument, which both the native and the
    // fast path forward to the callback: nothing is allocated per connection here
    const timer = idleSetTimeout(onIdleTimeout, ms, this);
    if (timer.unref) {
      timer.unref();
    } // the fast clock unrefs itself
    this._idleTimer = timer;
    return this;
  }

  _touchIdleTimer() {
    if (this._idleTimer !== null) {
      this._idleTimer.refresh();
    }
  }

  setLocalWindowSize(size) {
    if (this.destroyed) {
      throw invalidSession();
    }
    // Http2Session.prototype.setLocalWindowSize is shared by both halves in node; validateInt32
    // (core.js:1457) rejects non-numbers, non-integers and values outside [0, 0x7fffffff] before
    // the binding is touched, and the method returns undefined on a successful call.
    if (typeof size !== 'number') {
      throw extError('ERR_INVALID_ARG_TYPE',
        `The "windowSize" argument must be of type number. Received ${received(size)}`);
    }
    if (!Number.isInteger(size)) {
      throw rangeError('ERR_OUT_OF_RANGE',
        `The value of "windowSize" is out of range. It must be an integer. Received ${outOfRangeValue(size)}`);
    }
    if (size < 0 || size > 0x7fffffff) {
      throw rangeError('ERR_OUT_OF_RANGE',
        `The value of "windowSize" is out of range. It must be >= 0 && <= 2147483647. Received ${outOfRangeValue(size)}`);
    }
    // node's nghttp2 treats this as the connection receive window: a raise is granted
    // to the peer with one WINDOW_UPDATE(0, size - live) and moves the live window,
    // while a decrease moves only the advertised stream window -- nghttp2 never
    // reclaims connection credit. Measured on v26.14.0: 2^20 on 'session' sends
    // WU(0,983041) and reports eff/live 1048576/1048576; 20 leaves live at 65535
    // and reports 20/65535. Overwriting the live window on a raise made the release
    // step size>>1 (524288), unreachable against the peer's 65535 budget (timeout);
    // on a decrease it killed the next DATA frame with FLOW_CONTROL_ERROR.
    if (size > this.state.localWindowSize) {
      this._windowUpdate(0, size - this.state.localWindowSize);
      this.state.localWindowSize = size;
    }
    this.state.effectiveLocalWindowSize = size;
  }

  // Http2Session.setNextStreamID (core.js:1441-1452) moves the handle's next id,
  // which is also the id nghttp2 reserves for the next PUSH_PROMISE. h2lean's
  // reservation counter is _nextPushSid, so both have to move together; the
  // state field is the read-only view of the same handle value. node validates
  // and returns undefined on every session, server half included.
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
    this.state.nextStreamID = id;
    this._nextPushSid = id;
  }

  // Advertise new settings to the peer. node's session.settings() returns nothing -- measured
  // on a live session of node 26, `session.settings()` answers undefined, so this does not hand
  // out the session for chaining either; a caller that wants the current values has
  // session.localSettings, which both stacks expose.
  //
  // The callback fires on the peer's ACK, not on a tick: core.js settingsCallback calls
  // `cb(null, localSettings, duration)` -- three arguments, the duration being a monotonic
  // clock reading, not an elapsed time -- and emits 'localSettings' on the session. An
  // unanswered one is cancelled with ERR_HTTP2_SETTINGS_CANCEL when the session ends.
  settings(settings, cb) {
    // node's prologue, in its order (internal/http2/core.js settings(), shared with the
    // client half because ping() and settings() live on Http2Session and both classes
    // inherit them): the destroyed check comes first, so a bad argument on a dead session
    // reports ERR_HTTP2_INVALID_SESSION rather than the type error the same call raises
    // while it lives; then assertIsObject + validateSettings; then the callback, guarded by
    // `if (callback)` the way ping()'s unconditional validateFunction is not — so
    // settings({}, null) is legal and settings({}, 'nope') throws. Without the callback
    // check the bad value reached _tick and process.nextTick refused it with a message that
    // happens to be node's, but only after a SETTINGS frame had already gone out: node
    // throws before it submits anything.
    if (this.destroyed) {
      throw invalidSession();
    }
    checkSettings(settings);
    if (cb && typeof cb !== 'function') {
      throw extError('ERR_INVALID_ARG_TYPE',
        `The "callback" argument must be of type function. Received ${received(cb)}`);
    }
    // node's submitSettings (core.js:925-927): a false return from the handle's
    // settings() -- the pending-ACK budget is full -- destroys the session with
    // this error and submits nothing, so no SETTINGS frame leaves. The peer sees
    // GOAWAY(INTERNAL_ERROR=2) and reports "Session closed with error code 2".
    if (this._settingsPending >= this._maxSettingsAck) {
      // The session event that drives settings() can run while the connection's
      // first SETTINGS write is still in flight. Destroying inside that window
      // drops the GOAWAY with the queued batch; deferring one tick lets the
      // write land first, so the peer sees the same GOAWAY(INTERNAL_ERROR) it
      // gets from node, with the same error on this side.
      this._tick(() => this.destroy(errorOf('ERR_HTTP2_MAX_PENDING_SETTINGS_ACK',
        'Maximum number of pending settings acknowledgements')));
      return;
    }
    // node submits only the entries the CURRENT call names, ascending by setting id
    // (measured on a live node server: settings({maxFrameSize: 32768}) then
    // settings({maxConcurrentStreams: 5}) put 5=32768 then 3=5 on the wire), and
    // settings(undefined) submits an empty frame. localSettings keeps the accumulated
    // values the way node's settings buffer slots do -- a submission does not withdraw
    // an earlier one. maxHeaderSize is the deprecated alias of maxHeaderListSize: it
    // wins when the two differ, and node warns exactly then (submissionValues, the pack
    // both halves share). The call's customSettings ride the same pack: below the flags
    // slot they fold into the named settings, the rest forms the custom section and
    // accumulates into the view (buildSubmission, accumulateCustom).
    let body;
    let ackValues = [];
    if (settings) {
      const built = buildSubmission(submissionValues(settings), settings.customSettings);
      body = built.body;
      ackValues = built.ackValues;
      // the server half applies named values immediately (the callback-side divergence
      // documented above), so the fold-converted entries land the same way
      for (let i = 0; i < built.ackValues.length; i += 2) {
        this.localSettings[built.ackValues[i]] = built.ackValues[i + 1];
      }
      this._addCustomEntries(built.rest);
    } else {
      body = buildSubmission({}, undefined).body;
    }
    this._frame(SETTINGS, 0, 0, body, true);
    this.pendingSettingsAck = true;
    this._settingsPending++;
    this._flush();
    // Every submit occupies an ACK slot, with or without a callback (node's
    // settingsCallback decrements pendingAck on each ACK, not only on ones with
    // a cb). Measured on a live node 26 server: two ACKs produced two
    // 'localSettings' events and one callback, in the order event, callback.
    // The duration is a monotonic clock reading in milliseconds.
    this._settingsAcks.push({ cb, values: ackValues });
  }

  ping(opaque, cb) {
    if (this.destroyed) {
      throw invalidSession();
    }
    const [payload, callback] = checkPing(opaque, cb);
    // A falsy payload sends eight zero octets: node lets nghttp2 choose them, and nothing
    // depends on the choice, since the pong is matched by position in the queue rather than by
    // value (see _pingQ in lib/client/Http2ClientSession.js for the measurement that fixes the rule).
    const body = payload ? Buffer.allocUnsafe(8) : Buffer.alloc(8);
    if (payload) {
      // The only two shapes are a caller's Buffer, which copyInto indexes directly, and any
      // other view, which has to be re-based onto a Buffer first: a DataView has no numeric
      // indexing, and reading a TypedArray's backing store would copy the wrong octets. The
      // length is exactly 8, checked above, so there is nothing to clamp and no tail left to
      // fall through to whatever the pool held before this body was handed out.
      const src = Buffer.isBuffer(payload)
        ? payload
        : Buffer.from(payload.buffer, payload.byteOffset, 8);
      f.copyInto(body, 0, src, 0, 8);
    }
    // maxOutstandingPings: node caps the unanswered-ping queue (initializeOptions, util.js).
    // A full queue is not an error: nghttp2's submit fails, node's ping() answers false and
    // the callback is never registered (core.js: `if (duration !== false) this[kQueue].push`).
    // The refused submit still calls its callback SYNCHRONOUSLY with ERR_HTTP2_PING_CANCEL
    // ("HTTP2 ping cancelled", duration and pong undefined) before ping() returns false,
    // exactly as on the client half (measured on a live node server with cap 1 and 3).
    if (this._pingQ.length >= this._maxPingQ) {
      callback(pingCancelled());
      return false;
    }
    this._pingQ.push({ cb: callback, at: process.hrtime.bigint() });
    this._frame(PING, 0, 0, body, true);
    this._flush();
    // node hands back what nghttp2's submit returned (measured: a live node session answers
    // true), not the session -- ping() is not a chaining method.
    return true;
  }

  goaway(code = NO_ERROR, lastStreamID = this._maxInboundSid, reason) {
    if (this.destroyed) {
      throw invalidSession();
    }
    // Http2Session.goaway (internal/http2/core.js:1602-1610) validates opaqueData
    // first, then code, then lastStreamID, through validateBuffer/validateNumber.
    if (reason !== undefined && !ArrayBuffer.isView(reason)) {
      throw extError('ERR_INVALID_ARG_TYPE',
        'The "opaqueData" argument must be an instance of Buffer, TypedArray, ' +
        `or DataView. Received ${received(reason)}`);
    }
    if (typeof code !== 'number') {
      throw extError('ERR_INVALID_ARG_TYPE',
        `The "code" argument must be of type number. Received ${received(code)}`);
    }
    if (typeof lastStreamID !== 'number') {
      throw extError('ERR_INVALID_ARG_TYPE',
        `The "lastStreamID" argument must be of type number. Received ${received(lastStreamID)}`);
    }
    // node_http2.cc Http2Session::Goaway: `if (lastStreamID <= 0) lastStreamID =
    // nghttp2_session_get_last_proc_stream_id(session)`. For a server that is the highest
    // stream id received from the peer, so an explicit 0 keeps an open request alive.
    if (lastStreamID <= 0) {
      lastStreamID = this._maxInboundSid;
    }
    this.sendGoaway(lastStreamID, code, reason);
    this._flush();
  }

  // node's initOriginSet (internal/http2/core.js): the set is seeded once, from the peer's
  // identity as the TLS socket reports it -- the SNI name the client offered, or its address -- as
  // an https origin. It is only ever reached through the encrypted getter or an ORIGIN frame, so
  // an h2c session never builds one. getURLOrigin re-serialises the string; a socket with no
  // servername and no remote address yields the origin of 'https://null', which is what node gets
  // too, so this follows node field for field rather than second-guessing it.
  _initOriginSet() {
    let set = this._originSet;
    if (set === undefined) {
      const socket = this._socket;
      set = this._originSet = new Set();
      let hostName = socket.servername;
      if (hostName === null || hostName === false || hostName === undefined) {
        hostName = socket.remoteFamily === 'IPv6'
          ? `[${socket.remoteAddress}]`
          : socket.remoteAddress;
      }
      let originString = `https://${hostName}`;
      if (socket.remotePort != null) {
        originString += `:${socket.remotePort}`;
      }
      set.add(urlOrigin(originString));
    }
    return set;
  }

  // node's `session.originSet` getter: a fresh ArrayFrom of the seeded set, or undefined for a
  // cleartext or destroyed session (measured on a live node h2c server: reads undefined there).
  get originSet() {
    if (!this.encrypted || this.destroyed) {
      return undefined;
    }
    return [...this._initOriginSet()];
  }

  // node's Http2Session.origin(...origins): one ORIGIN frame listing the given origins, or nothing
  // at all for no arguments. Returns undefined like node (it is not a chaining method).
  origin(...origins) {
    if (this.destroyed) {
      throw invalidSession();
    }
    const payload = buildOriginPayload(origins);
    if (payload === null) {
      return;
    }
    this._frame(ORIGIN, 0, 0, payload, true);
    this._flush();
  }

  // node's Http2Session.altsvc(alt, originOrStream): an ALTSVC frame naming either a URL origin
  // (stream 0) or a live stream id (empty origin). Returns undefined like node. The one divergence
  // from node is written beside checkAltSvc: a call with no origin and no stream -- which node's
  // C++ CHECK aborts on -- throws ERR_HTTP2_ALTSVC_INVALID_ORIGIN here instead of ending the
  // process, since a pure-JS library has no abort to fall back to.
  altsvc(alt, originOrStream) {
    if (this.destroyed) {
      throw invalidSession();
    }
    const { sid, origin, alt: value } = checkAltSvc(alt, originOrStream);
    // latin1 truncates every code unit to its low byte and is one octet per code
    // unit, so the byte lengths come from the string lengths and the two strings
    // go straight into the payload -- no intermediate buffers to allocate or copy.
    const originLen = origin.length;
    const payload = Buffer.allocUnsafe(2 + originLen + value.length);
    payload.writeUInt16BE(originLen, 0);
    latin1Into(payload, 2, origin);
    latin1Into(payload, 2 + originLen, value);
    this._frame(ALTSVC, 0, sid, payload, true);
    this._flush();
  }

  ref() {
    // node's Http2Session.ref()/unref() have no return statement and forward to
    // the socket only when it has the method (a generic Duplex may not).
    if (typeof this._socket.ref === 'function') {
      this._socket.ref();
    }
  }

  unref() {
    if (typeof this._socket.unref === 'function') {
      this._socket.unref();
    }
  }

  // node's session.socket: the safe Proxy, built once and cached. After _onSocketClose drops
  // it, this reads undefined -- matching node's cleanupSession, which nulls the proxy.
  get socket() {
    if (this._proxySocket === null) {
      this._proxySocket = new Proxy(this, proxySocketHandler);
    }
    return this._proxySocket;
  }
}

module.exports = { Http2ServerSession, OUR_DEFAULTS, PEER_DEFAULTS, SETTINGS_BY_ID,
  ID_BY_SETTING, MAX_OUT_BATCH, STREAM_HOLD_CHARGE, BODY_MIN,
  STAGE_MIN, MAX_SHAPES, MAX_SEND_BLOCK, PRIORITY_SPECLEN,
  strictSingleValueFields, validateConnectionWindowSize, hashBlock, hashPieces, decodeShape,
  SHAPE_BLOCK: BLOCK, kBoundSession,
  proxySocketHandler, extError, urlOrigin, checkAltSvc, buildOriginPayload,
  checkPing, invalidSession, pingCancelled, checkSettings, buildSubmission,
  submissionValues, accumulateCustom, customView, validateRemoteCustomSettings,
  checkRemoteCustomEntries, parseAltSvc, parseOrigins, received, outOfRangeValue };

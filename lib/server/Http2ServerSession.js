// HTTP/2 connection state machine (server side, h2c).
// Role-neutral skeleton (fields, inbound delivery, outbound write, peer SETTINGS) on
// lib/Http2Session.js; server keeps role-specific state and field order around super(),
// plus role-local teardown, GOAWAY, flow control, purge and window updates.
// One staging buffer per connection, batch drained per read: #15 in OPTIMIZATION.md.
// Frames parsed in place, never objects (#17); a frame split across reads is not assembled
// into a session buffer -- each read's payload view reaches the app in its callback, as on
// node (tools/probe-chunking.js). Header blocks accumulate for lib/hpack.js decodePieces;
// fixed-size control frames use bounded scratch. Padded DATA: no copy, RFC 9113 6.1 puts pad
// length first and padding last, so each read emits its slice; no array of pieces survives.
'use strict';

const { EventEmitter } = require('node:events');
const tls = require('node:tls');
const f = require('../frames');
const { Decoder, Encoder, HPackError, latin1Into } = require('../hpack');
const { Http2ServerStream } = require('./Http2ServerStream');
const { errorOf, streamErrorOf, nghttpError, emitCloseNT, emitDrainNT, emitLateFatalNT } = require('../Http2Stream');
const { attachRead } = require('../socket-read');
const { pieceConcat } = require('../pieces');
const { isolateAppCallback, isolateEmit4, isolateCall1 } = require('../Readable');
const { neverNames, KSensitiveHeaders } = require('../headers');
const hdr = require('../headers');
// Role-neutral helpers/constants on lib/Http2Session.js, shared with the client
// (which no longer imports this module), re-imported for the server-side parts.
const {
  OUR_DEFAULTS, PEER_DEFAULTS, SETTINGS_BY_ID, ID_BY_SETTING, BODY_MIN, MAX_OUT_BATCH,
  MAX_SHAPES, PRIORITY_SPECLEN, strictSingleValueFields,
  SHAPE_BLOCK: BLOCK, Http2Session, kBoundSession, urlOrigin,
  parseAltSvc, parseOrigins, received, outOfRangeValue, extError,
  pingCancelled, invalidSession, checkSettings, buildSubmission, submissionValues,
  checkRemoteCustomEntries, hashBlock,
  MAX_ADDITIONAL_SETTINGS, tooManyCustomSettings, FLAT, MAX_SETTINGS_ENTRIES,
  MAX_CONTINUATIONS,
  TOO_MANY_INVALID_FRAMES, kOwnedHead, walkStagedFrames, purgeableType, purgePlan,
  DEFAULT_WINDOW, DEFAULT_MAX_SESSION_MEMORY, NGHTTP2_ERR_FLOODED, ACK_FLOOD_MSG
} = require('../Http2Session');

// Shared 499 ms idle clock, not a libuv handle per connection: #21 in OPTIMIZATION.md.
// Vendored verbatim (lib/fast-timer.js).
const { setTimeout: idleSetTimeout, clearTimeout: idleClearTimeout } =
  require('../fast-timer');

const {
  DATA, HEADERS, PRIORITY, RST_STREAM, SETTINGS, PUSH_PROMISE, PING, GOAWAY,
  WINDOW_UPDATE, CONTINUATION, ALTSVC, ORIGIN,
  F_END_STREAM, F_ACK, F_END_HEADERS,
  NO_ERROR, CANCEL, PROTOCOL_ERROR, INTERNAL_ERROR, FLOW_CONTROL_ERROR, STREAM_CLOSED,
  FRAME_SIZE_ERROR, REFUSED_STREAM, COMPRESSION_ERROR, ENHANCE_YOUR_CALM,
  PREFACE_LEN, HEADER_LEN, writeHeader
} = f;

// Plain-'stream' request header object, built on first observable use (audit M1,
// item 49's continuation). The Proxy target stays empty: every trap forwards to the
// object the real _toObject builds on demand, so no field is copied and the visible
// surface -- keys and their order, values, null prototype, sensitiveHeaders symbol,
// descriptors and mutation behaviour -- is the eager object's. State hangs off the
// target under a private symbol the ownKeys trap never reports; one handler is shared
// by every request. freeze/seal is the only path that also puts the built properties
// on the target, because a non-extensible Proxy must report its target's own keys.
// The call site keeps shareHeaders and cached shared objects eager.
const LAZY_STATE = Symbol('lazy request headers');
const frozenLazyBuilt = new WeakMap();
const toHeaderObject = Http2Session.prototype._toObject;
function lazyBuilt(target) {
  const s = target[LAZY_STATE];
  if (s === undefined) {
    return frozenLazyBuilt.get(target);
  }
  return s.built === undefined
    ? (s.built = toHeaderObject(s.fields, s.count, s.sensitive)) : s.built;
}
const lazyHeadersTraps = {
  get(target, key) {
    return lazyBuilt(target)[key];
  },
  set(target, key, value) {
    return Reflect.set(lazyBuilt(target), key, value);
  },
  has(target, key) {
    return Reflect.has(lazyBuilt(target), key);
  },
  ownKeys(target) {
    return Reflect.ownKeys(lazyBuilt(target));
  },
  getOwnPropertyDescriptor(target, key) {
    return Reflect.getOwnPropertyDescriptor(lazyBuilt(target), key);
  },
  deleteProperty(target, key) {
    return Reflect.deleteProperty(lazyBuilt(target), key);
  },
  defineProperty(target, key, desc) {
    const built = lazyBuilt(target);
    const ok = Reflect.defineProperty(built, key, desc);
    // Object.freeze() defines every key as non-configurable before calling
    // preventExtensions: the target must carry those definitions too, or the
    // Proxy invariant on a successful defineProperty is violated.
    if (ok && desc.configurable === false) {
      Object.defineProperty(target, key, Object.getOwnPropertyDescriptor(built, key));
    }
    return ok;
  },
  getPrototypeOf(target) {
    return Reflect.getPrototypeOf(lazyBuilt(target));
  },
  setPrototypeOf(target, proto) {
    Reflect.setPrototypeOf(lazyBuilt(target), proto);
    return Reflect.setPrototypeOf(target, proto);
  },
  preventExtensions(target) {
    const built = lazyBuilt(target);
    // A non-extensible Proxy must report every own key of its target, so the
    // private state symbol has to go -- keep the built object in a WeakMap for
    // the traps that run afterwards, and mirror the visible keys onto the target.
    frozenLazyBuilt.set(target, built);
    delete target[LAZY_STATE];
    Reflect.preventExtensions(built);
    for (const key of Reflect.ownKeys(built)) {
      Object.defineProperty(target, key, Object.getOwnPropertyDescriptor(built, key));
    }
    return Reflect.preventExtensions(target);
  },
  isExtensible(target) {
    return Reflect.isExtensible(target);
  }
};
function makeLazyHeaders(fields, count, sensitive) {
  const target = Object.create(null);
  target[LAZY_STATE] = { fields, count, sensitive, built: undefined };
  return new Proxy(target, lazyHeadersTraps);
}

// ---- ALTSVC (RFC 7838 4) / ORIGIN (RFC 8336 2): the shared parts of the two sessions ----------
//
// Wire layout, error codes/messages and receive behaviour read from node v26.12.1 JS
// (internal/http2/core.js Http2Session.altsvc/.origin, onAltSvc/onOrigin/initOriginSet)
// and confirmed against a live node server's frames and client's events (AGENTS.md 3).
//   ALTSVC payload: [uint16 originLen][origin octets][field-value octets]
//     origin form -> stream 0, originLen = origin.length, origin = URL origin
//     stream form -> that stream id, originLen = 0, no origin octets
//     (RFC 7838 4; C++ asserts (originLen != 0 && id == 0) || (originLen == 0 &&
//      id != 0), so altsvc(alt) alone aborts node. h2lean cannot reproduce an abort:
//      throws ERR_HTTP2_ALTSVC_INVALID_ORIGIN, closest node error; documented divergence.)
//   ORIGIN payload: repeated [uint16 len][origin octets], always stream 0
//     (RFC 8336 2; node joins origins with NUL plus a count for the C++.)
// Outbound cap: neither frame may exceed the peer's SETTINGS_MAX_FRAME_SIZE (RFC 7540 4.1).
//   ORIGIN splits at entry boundaries (RFC 8336 2.2 unions successive frames); ALTSVC is
//   one record per frame (RFC 7838 4) and is refused when it cannot fit. node aborts on both.
// Field-value uses node's exact kQuotedString class; kMaxALTSVC = 2**14 - 2 is node's too.
const kQuotedString = /^[\x09\x20-\x5b\x5d-\x7e\x80-\xff]*$/;
const kMaxALTSVC = (2 ** 14) - 2;

// node's ERR_OUT_OF_RANGE is a RangeError, unlike the ERR_INVALID_ARG_TYPE above;
// the code and the message are not the whole surface, the constructor is too.
function rangeError(code, msg) {
  const err = new RangeError(msg);
  err.code = code;
  return err;
}

function settingsCancelled() {
  const err = new Error('HTTP2 settings cancelled');
  err.code = 'ERR_HTTP2_SETTINGS_CANCEL';
  return err;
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

// Validate origin() and build its ORIGIN payloads; null when no frame to send
// (node returns no frame for zero arguments). Mirrors node's join-with-NUL loop,
// writes the RFC 8336 length-prefixed list the C++ emits. The list is split at
// entry boundaries: RFC 8336 2.2 makes successive ORIGIN frames additive, so
// every frame can be held to the peer's SETTINGS_MAX_FRAME_SIZE (RFC 7540 4.1).
function buildOriginFrames(origins, maxFrameSize) {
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
  // An Origin-Entry carries one 16-bit Origin-Len (RFC 8336 2.1): a single entry
  // cannot be split, so refuse before sending any frame. node aborts here instead.
  for (const origin of list) {
    if (origin.length + 2 > maxFrameSize) {
      throw extError('ERR_HTTP2_ORIGIN_LENGTH',
        `HTTP/2 ORIGIN entries must fit within the peer max frame size (${maxFrameSize} bytes)`);
    }
  }
  // latin1: one octet per code unit, so byte length = string length and total suffices.
  // latin1Into() writes straight into the payload: no per-origin buffer to allocate or copy.
  const payload = Buffer.allocUnsafe(total + 2 * list.length);
  let off = 0;
  for (const origin of list) {
    payload.writeUInt16BE(origin.length, off);
    off = latin1Into(payload, off + 2, origin);
  }
  // Never cut an entry in half. The slices are views of one buffer we own and
  // never rewrite, so _frame() can pass each one by reference like any owned body.
  const frames = [];
  let start = 0;
  off = 0;
  for (const origin of list) {
    const end = off + 2 + origin.length;
    if (end - start > maxFrameSize) {
      frames.push(payload.subarray(start, off));
      start = off;
    }
    off = end;
  }
  frames.push(payload.subarray(start, off));
  return frames;
}

// validateSessionOptions' remoteCustomSettings check (core.js), run where node runs it:
// synchronously, before a socket exists -- connect() (core.js calls validateSessionOptions
// before createConnection), createServer, performServerHandshake (both via initializeOptions).
// undefined passes; null/non-object/non-array -> assertIsArray TypeError; more than
// MAX_ADDITIONAL_SETTINGS -> plain Error. Array copied ([...remoteCustomSettings]), so a
// later caller mutation does not reach the session. Per-entry checks do NOT run here;
// node defers them to setupHandle per connection (checkRemoteCustomEntries).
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

const MAX_REFUSED_HISTORY = 32;
const MAX_DROPPED_HISTORY = 256;
// connectionWindowSize, validated by validateSessionOptions (internal/http2/core.js)
// with validateInt32(value, name, 1, kMaxInitialWindowSize): type, integer, then range.
// undefined skips all checks, so null reaches the type check; errors use received() and
// outOfRangeValue(), as the other validated options here do.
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

// RFC 7541 4.1: entry size = name + value + 32, the unit RFC 9113 6.5.2 gives
// SETTINGS_MAX_HEADER_LIST_SIZE. v26.12.1 (tools/probe-inbound-limits.js): 4 fields, 46
// octets -> REFUSED under limit 48 (46 + 4*32 = 174); a 5-field block's served/refused line
// is 87-93 octets (250 - 5*32 = 90). Plain octet sums missed node's verdict by 128 entry
// octets (3 blocks served that node refuses). test/inbound-limits.test.js pins both sides.
const ENTRY_OVERHEAD = 32;

// Charge for bodies flow control will not pass: parked per stream, unbounded per connection
// (a client never sending WINDOW_UPDATE keeps a live stream plus body per HEADERS).
// tools/probe-stream-concurrency.js: 200 000 streams, 14-byte answers, no credit -> 195 319
// live, 170 MB after collection, 892 bytes per parked stream (queue entry 23 bytes): the
// stream record costs, not the payload. Same ceiling as node's maxSessionMemory for queued
// bytes (node_http2.cc DoWrite): 100 x 139837-byte answers all sent at m=1000 where a fixed
// 8 MiB refused 39; counts agree at m=1/10/100/1000 with the caller's option (default 10 MB).
// Socket-queue retention not counted: bounded by the session's out-batch cap.
const STREAM_HOLD_CHARGE = 1024;

// Grace before the socket is taken away after GOAWAY: the FIN is queued behind our
// writes, so a peer that stopped reading would hold it; node's data sits in nghttp2
// until the window allows it (no such problem). The wait makes closed differ from
// reset (h2spec http2/7): one second, three orders above the flush for a reading peer.
const SOCKET_CLOSE_GRACE = 1000;

// ---- inbound request validation ---------------------------------------------
// RFC 9113 8.1, 8.2.2, 8.3, 8.5 are not style advice: these fields are translated into
// HTTP/1.1 line by line, and each rule prevents two readers disagreeing (request smuggling,
// CVE-2020-8287: node took the first of two header copies). Frame-level pair: CVE-2020-11080
// (SETTINGS entry flood), CVE-2024-28182 (CONTINUATION flood), bounded by MAX_SETTINGS_ENTRIES
// and MAX_CONTINUATIONS in lib/Http2Session.js.
// Reference: nghttp2 (lib/nghttp2_http.c check_pseudo_header(), http_request_on_header(),
// nghttp2_http_on_request_headers()); every rule checked against a live node:http2 server and
// asserted in test/request-validation.test.js (measured, not an RFC reading).
// Distinct actions: pseudo-header missing, repeated, empty, unknown, out of order, or a
// connection-specific / te / content-length violation -> RST_STREAM PROTOCOL_ERROR, stream
// never reaches the app. nghttp2: "we are strict for pseudo header field. One bad character
// should lead to fail". A regular name with a disallowed character that is not upper case ->
// field dropped, stream lives ("bad name" arrives as nothing on node); NGHTTP2_ERR_IGN_
// HTTP_HEADER: illegal regular headers float around the public internet in quantity. Upper-
// case is NOT that class: hard error. A regular VALUE with a disallowed character -> dropped,
// stream lives; bench/micro/probe-value-matrix.js: every control char but HTAB, and DEL, drops
// it. Same class lib/headers.js refuses outbound: a CR is a line two readers may disagree
// about (CVE-2020-8287).
const TOKEN_RE = /^[!#$%&'*+\-.^_`|~0-9A-Za-z]+$/; // RFC 9110 9: method is a token
const SCHEME_RE = /^[A-Za-z][A-Za-z0-9+\-.]*$/; // RFC 3986 3.1
const NUM_RE = /^[0-9]+$/; // RFC 9110 8.6: Content-Length = 1*DIGIT
// 2^53 = 9007199254740992: past it JS cannot distinguish unit steps, yet stream._expLen =
// +promised consumes the promise as one. nghttp2 counts int64 up to INT64_MAX (parse_uint(),
// nghttp2_http.c), so this is a divergence: tools/probe-validation-parity.js shows
// 9007199254740993 and 18 nines served on node, refused here. Hybrid, in nghttp2's order:
// <16 digits need no arithmetic; skip leading zeros ("000...0009007199254740992" and 16
// zeros are served shapes); 17 significant digits are past the bound; exactly 16 use BigInt,
// the slice keeping it off a padded giant. Oracle on 200 080 digit strings, zero mismatches
// (tools/cl53-oracle.js); without the zero skip every padded form misclassifies.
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
// RFC 9113 8.3.1 :authority is host/pport (RFC 3986 3.2). Character set = check_authority()
// in nghttp2_http.c -- "Same as the array in nghttp2_helper.c, but '@' is not allowed": userinfo
// is an HTTP/1.1 shape; disagreement about the request target is the desync class.
// tools/probe-validation-parity.js: ':authority' with '@' -> RST_STREAM(PROTOCOL_ERROR), a host
// with '@' is dropped (handler sees no field) while the request is served. host shares the
// predicate; the drop stays at its call site, making the actions differ.
const AUTHORITY_RE = /^[A-Za-z0-9._~%!$&'()*+,;=:[\]-]+$/;
// check_path() (nghttp2_helper.c): 0x21-0x7e and 0x80-0xff, no space, no control, no DEL.
// tools/probe-validation-parity.js: space, 0x01, CR LF or 0x7f in :path ->
// RST_STREAM(PROTOCOL_ERROR) before the handler; CR LF is the smuggling shape itself
// (CVE-2020-8287's class). All 0x80-0xff are in the class, including 0x8d (measured: served).
const PATH_BAD_RE = /[\u0000-\u0020\u007f]/;
// check_header_value_rfc9113() (nghttp2_http.c) applies to :protocol and all regular
// values: nghttp2_check_header_value()'s class (no control but HTAB, no DEL) plus RFC
// 9113 edges (no leading/trailing SP/HTAB). Regular fields: ignore-rule (disappears,
// stream lives); :protocol: hard error.
const { VALUE_BAD_RE: RFC9113_VALUE_BAD_RE, VALUE_EDGE_WS_RE: RFC9113_EDGE_WS_RE } = hdr;
// check_scheme() uses memieq(), case-insensitively; the flag turns on the absolute-path
// rule. tools/probe-validation-parity.js: ':scheme "HTTP"' with relative :path ->
// RST_STREAM(PROTOCOL_ERROR), absolute sibling served: letter case, not exact match, decides.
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
// Field names must be lower case (RFC 9113 8.2.1). Two tests: the halves have different
// consequences (above).
const NAME_LOWER_RE = /^[!#$%&'*+\-.^_`|~0-9a-z]+$/;
const HAS_UPPER = /[A-Z]/;
// RFC 9113 8.2.2: connection-specific fields may not be sent at all. Same five names
// lib/headers.js refuses outbound; separate here: refuse the stream, not throw at the app.
const INBOUND_FORBIDDEN = new Set(['connection', 'keep-alive', 'proxy-connection',
  'transfer-encoding', 'upgrade']);

// Bounded Sets for passing validator strings: #50 in OPTIMIZATION.md, same trade as #7 for
// VALID_NAMES (lib/headers.js) -- validators are pure, a passing string passes forever.
// Only passing strings cached: sets never hold refused/dropped lines; decisions stay at the
// call sites. Length cap is the memory guard: peer-fed, unlike app-chosen VALID_NAMES; a legal
// ~100 KiB authority would be retained for the process life. 1024 entries of at most 512
// octets bound all four sets to ~2 MiB; longer strings still validate, re-running the regex.
// content-length deliberately not cached: workload-shaped, almost never repeats, miss path
// (hash + regex) worse than NUM_RE while still occupying the bound.
const VALID_VALUE_MAX = 1024; // VALID_NAMES_MAX's number, same shape and reason
const VALID_VALUE_MAX_LEN = 512; // only strings this short are retained
const VALID_METHODS = new Set(); // TOKEN_RE values: :method
const VALID_SCHEMES = new Set(); // SCHEME_RE values: :scheme
// Shared by :authority (refuse) and host (drop): same predicate, both actions at call sites.
const VALID_AUTHORITIES = new Set(); // AUTHORITY_RE values
const VALID_INBOUND_NAMES = new Set(); // clean names: no upper case, NAME_LOWER_RE

// The rapid-reset budget (CVE-2023-44487) and its nghttp2 numbers now live in the shared
// base (lib/Http2Session.js RST_BURST/RST_RATE, _chargeRst): live node v26.15.0 serves
// 1 000 resets and closes on the 1 001st with GOAWAY(last=<highest received>, code=2), so a
// peer allowed that must not be throttled harder here, nor get more work from a session
// that exhausts node. _onRst below only charges the frame before judging it.

// The other unbounded-work-per-peer limit (SECURITY §8B): node bounds it, h2lean must
// do the same so a peer's budget against node is its budget here. The shared defaults
// live in lib/Http2Session.js. This one is 100 (kSessionMaxRejectedStreams, core.js:1161).
const DEFAULT_MAX_REJECTED_STREAMS = 100;

// node charges sizeof(Http2Stream) (360 octets against v26.12.1), its per-stream nghttp2
// allocation, name.length + value.length + 32 per field and full queued buffer lengths
// (node_http2.cc:915/925, :2745, current_session_memory()). h2lean has none of those C++
// objects and does not invent equivalents: it charges JS bytes actually held -- HPACK scratch,
// split frame header, header assembly, staging plus bodies parked while the peer withholds
// credit. Trip point is h2lean's real memory, not node's; DIVERGENCES.md records the difference.
// maxSessionMemory is expressed in decimal megabytes by node's JS layer (util.js:279) and
// multiplied by 1 000 000 by the C++ layer (node_http2.cc:210), default 10 000 000
// (node_http2.h:40): the shared constant in lib/Http2Session.js.
// nghttp2 answers a failed stream-open callback with this session error
// (node_http2.cc:1073-1085, NGHTTP2_ERR_CALLBACK_FAILURE). Measured on a live
// node 26 server: ERR_HTTP2_ERROR with this message on both 'sessionError' and
// the session's 'error', and GOAWAY(INTERNAL_ERROR) with empty debug data.
const CALLBACK_FAILURE = 'The user callback function failed';

// Idle callback takes the session: both setTimeout and FastTimer forward a timer
// argument, which lets setTimeout() allocate nothing per connection.
function onIdleTimeout(session) {
  session._idleTimer = null;
  // node's callTimeout: bytes sent since the last check with output parked on credit
  // means data IS flowing, so refresh instead of firing (timeout-large-write.test.js).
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

class Http2ServerSession extends Http2Session {
  constructor(socket, options) {
    super(socket, options);
    const opts = options || {};
    // undefined until a server attaches itself; a performServerHandshake session has
    // no server, and node's `session.server` getter reads undefined there (core.js).
    this.server = undefined;
    this.type = 0; // NGHTTP2_SESSION_SERVER
    this.connecting = false;
    this._connectEmitted = false;
    // Derived from the socket in _start once connected (node setupHandle; getters read
    // undefined before). h2c: no encryption, protocol 'h2c'; h2s with no ALPN: false,
    // not a name -- h2 with prior knowledge on TLS.
    this.encrypted = undefined;
    this.alpnProtocol = undefined;
    // node's getters answer NO_ERROR / 0 with no GOAWAY (`this[kState].goawayCode ||
    // NGHTTP2_NO_ERROR`), so session.goawayCode is 0, not null, on a live connection.
    // Nulls kept as _goawayCode: destroy() must know whether the peer said anything --
    // node's goawayCode says nothing about a teardown this side started, which is why
    // destroy() does not write it.
    this._goawayCode = null;
    this._goawayLastStreamID = null;
    // node seeds a stream's receive window from initialWindowSize at open: 65535 until our
    // SETTINGS is acked (C++ default), then the advertised value. v26.12.1 with
    // { initialWindowSize: 18 }: HEADERS before ACK reports 65535, after it 18, so a client
    // writing a default-window burst before SETTINGS is not punished. h2lean applies
    // opts.settings at construction (callback-side divergence at settings()), so track the
    // pre-ACK default explicitly.
    this._settingsAcked = false;
    // maxOriginSetSize (default 128) bounds ORIGIN reception on the CLIENT only: connect()
    // assigns session[kMaxOriginSetSize]; a ServerHttp2Session never has it, so
    // `size >= undefined` is always false and a server never bounds what a peer drives it
    // to. Matching node (AGENTS.md 8B): server default undefined; client overrides from options.
    this._maxOriginSetSize = undefined;
    // node's setupHandle, per session: import declared remote ids first
    // (remoteCustomSettingsToBuffer), then options.settings through settings() --
    // validateSettings and the packer. A refused value throws HERE, at accept, uncaught in
    // connectionListener (measured: settings.customSettings {0: 5} dies on the first
    // connection with an uncaught RangeError; performServerHandshake throws out of its call).
    checkRemoteCustomEntries(opts.remoteCustomSettings);
    checkSettings(opts.settings);
    this.localSettings = { ...OUR_DEFAULTS, ...opts.settings };
    // getSettings mirror: maxHeaderSize always reports maxHeaderListSize. A numeric
    // maxHeaderSize alias moves the ADVERTISED value only (submissionValues); node's
    // inbound bound is options.maxHeaderListSize, read from localSettings in the request loop.
    this.localSettings.maxHeaderSize = this.localSettings.maxHeaderListSize;
    // Only application-asked values go on the wire, in order. Live node: no options -> empty first
    // SETTINGS; settings {maxConcurrentStreams: 100, maxFrameSize: 32768} -> exactly those two in
    // that order and no others (node's getDefaultSettings emits on a flag bit). Not cosmetic: a
    // peer plans around advertised numbers; h2spec sends the advertised limit plus one HEADERS,
    // so advertising the unlimited default makes its check four billion streams. Silence loses
    // nothing: local values still guard inbound, and push is kept by the frame rule, not the
    // advertisement (PUSH_PROMISE -> GOAWAY(PROTOCOL_ERROR) in _onFrame).
    // Set = INITIAL-frame membership only, built from opts.settings (updateSettings merges the
    // same object); settings() submits only the current call's entries (live node two calls gave
    // 5=32768 then 3=5), pinned in test/settings-validation.test.js.
    this._advertised = new Set((opts.advertised !== undefined
      ? opts.advertised : Object.keys(opts.settings || {}))
      .map((k) => k === 'maxHeaderSize' ? 'maxHeaderListSize' : k)
      .filter((k) => ID_BY_SETTING[k] !== undefined));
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
    // connectionWindowSize is the connection-level RECEIVE window (validated at
    // createServer/connect/handshake). v26.12.1 reports eff=1/local=65535 for
    // { connectionWindowSize: 1 } and sends no WINDOW_UPDATE: the live window cannot
    // shrink; larger options raise both and announce the difference with one
    // WINDOW_UPDATE(stream 0) in _start().
    const connectionWindowSize = opts.connectionWindowSize === undefined
      ? DEFAULT_WINDOW : opts.connectionWindowSize;
    this.state = {
      // SETTINGS_INITIAL_WINDOW_SIZE is per-stream: it does not move either
      // connection window (measured at 'session' with { initialWindowSize: 16384 });
      // connectionWindowSize does.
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

    // Streams granted a WINDOW_UPDATE in the current read batch; only these need
    // their queued flag cleared at _endBatch(), not every live stream.
    this._wuStreams = [];
    // maxSettings: no creation-time validation; finite numbers clamp to at least 1,
    // else the 32-entry default. Live node: 0/1/1.5 refuse a two-entry SETTINGS frame;
    // NaN, Infinity, string fall back to 32, still refusing the 33rd entry.
    this._maxSettings = typeof opts.maxSettings === 'number' && Number.isFinite(opts.maxSettings)
      ? Math.max(1, opts.maxSettings) : MAX_SETTINGS_ENTRIES;
    // Server counts HTTP-messaging refusals (bad field list, trailer block without
    // END_STREAM); budget shared with the client in the base constructor. First limit+1
    // refused per stream, next closes (nghttp2 kSessionMaxInvalidFrames, node OnInvalidFrame).
    this._invalidFrames = 0;
    // maxSessionRejectedStreams: refuse new streams when concurrency/hold/memory limits hit;
    // close the connection once the peer has been refused this many times
    // (nghttp2 kSessionMaxRejectedStreams).
    this._rejectedStreams = 0;
    this._maxRejectedStreams = typeof opts.maxSessionRejectedStreams === 'number'
      ? opts.maxSessionRejectedStreams : DEFAULT_MAX_REJECTED_STREAMS;
    // node's inbound header-pair cap (initializeOptions, internal/http2/util.js): 128
    // default, clamped to four fields at the C layer, pseudo-headers counted. Over it:
    // RST_STREAM(ENHANCE_YOUR_CALM) per stream (v26, cap 4: four accepted, five refused).
    this._maxHeaderListPairs = typeof opts.maxHeaderListPairs === 'number'
      ? Math.max(4, opts.maxHeaderListPairs) : 128;
    // maxSessionMemory: refuse a new stream with ENHANCE_YOUR_CALM when held bytes cross
    // the budget. Unlike node, no per-stream sizeof() charge: live byteLength of h2lean's
    // own buffers plus bodies parked without credit (_memUsed getter). A drained connection
    // releases parked bytes and can open streams again.
    this._memLimit = typeof opts.maxSessionMemory === 'number'
      ? Math.max(1, opts.maxSessionMemory) * 1000000 : DEFAULT_MAX_SESSION_MEMORY;
    // nghttp2 charges queued bytes against the SAME session budget as stream records
    // and headers (node_http2.cc DoWrite / CanAddStream): the parked-body ceiling is
    // maxSessionMemory, not a separate fixed number (v26.12.1: 100 x 139837-byte answers
    // all sent at m=1000; a fixed 8 MiB refused 39; counts agree at m=1/10/100/1000).
    this._holdLimit = this._memLimit;
    this._decoder = new Decoder(this.localSettings.headerTableSize);
    // HPACK halves, neither shared, each bounded by its owner's SETTINGS: decoder holds
    // the peer's table for us (ceiling = what WE advertised); encoder builds theirs
    // (ceiling = what THE PEER advertised, RFC 7541 4.2). Encoder-index blocks cached per session.
    this._encoder = new Encoder(this.remoteSettings.headerTableSize,
      this.localSettings.headerTableSize);
    // shareHeaders: frozen headers object, identical HPACK blocks get the SAME object:
    // #22 in OPTIMIZATION.md. No per-request construction for repeats; any write through
    // req.headers mutates other requests, so app objects are frozen and setters throw.
    this._share = opts.shareHeaders === true;
    // Default false: stream.respond() takes its sentHeaders snapshot from an unfrozen
    // object map inside the call, like node's prepareResponseHeadersObject
    // (internal/http2/core.js:2671). Option restores the getter-time view (entry 11).
    this._lazySentHeaders = opts.lazySentHeaders === true;
    // origins option: origin strings announced via ORIGIN as soon as up (node's setupHandle,
    // type SERVER). Held raw; origin() validates at send time, so a bad entry surfaces on
    // the session exactly as through a direct session.origin() call.
    this._origins = opts.origins;
    // Compat needs the decoded list as it came off the wire. Copying costs a per-request
    // allocation, so it only happens for servers that listen for 'request'.
    this._wantRaw = opts.compat === true;
    // Compat entry point called directly by the accept path with the stable field list
    // (server.js _setupCompat); null with no owning server or 'stream'-only listener --
    // the object is then built for the 'stream' emit and delivered by the event chain.
    this._onStreamCompat = null;

    this._heldBytes = 0; // bytes of response parked on streams that lack credit
    this._unreadBytes = 0; // inbound DATA the applications have not read yet (DIVERGENCES.md 49)
    // node's callTimeout suppresses a timeout while a write is in progress and
    // chunks were actually sent since the last check (core.js:2622-2644).
    this._dataSentBytes = 0;
    this._lastTimeoutSentBytes = 0;
    this._frozenLen = 0; // bytes handed over, callback still owed
    // Where a stream's END_STREAM DATA sits in the unwritten outbound queue, keyed by id.
    // nghttp2 queues PUSH_PROMISE as a control frame and flushes control before DATA
    // (nghttp2_session.c nghttp2_session_send): on node's wire a PUSH_PROMISE from the
    // same turn as the parent's end() (respond({})/end()/pushStream()) precedes END_STREAM.
    // An nghttp2 client refuses a push whose parent already closed (END_STREAM first):
    // measured -- PUSH_PROMISE before parent DATA/ES surfaces the push, after it draws
    // RST_STREAM(CANCEL) for the promised stream, no push event. sendPushPromise moves
    // END_STREAM behind itself while the bytes are still ours; cleared when the batch
    // leaves for the socket. Frames already cut from the queue wait in _esRequeue.
    this._esMarkers = new Map();
    this._esRequeue = [];
    this._blocked = null; // streams waiting on credit

    this._prefaceSeen = 0;
    // Peer's first frame must be SETTINGS (_allowFrame); the flag clears once one frame
    // has been judged, costing one boolean test per frame header thereafter.
    this._firstFramePending = true;

    this._maxInboundSid = 0;
    // The next even stream id to reserve for a PUSH_PROMISE (RFC 9113 5.1.1: server-initiated
    // streams are even). Starts at 2; _allocPushSid increments by 2 and throws
    // ERR_HTTP2_OUT_OF_STREAMS when the 31-bit space is exhausted.
    this._nextPushSid = 2;
    // Highest accepted HEADERS id. nghttp2 opens the stream in prep_frame after length,
    // padding and priority checks but BEFORE block decode/verdict, and moves
    // last-proc-stream-id (state.lastProcStreamID, GOAWAY's last id) there. A GOAWAY for
    // a frame refused after that point names that stream: v26.12.1 gives last=1 for an
    // undecodable block or a list over maxHeaderListSize (h2lean had 0) -- a lower id
    // makes a client resend an already-acted-on request. Control frames never move it
    // (WINDOW_UPDATE, RST_STREAM, DATA refused above the line: last=1, the served stream,
    // on BOTH stacks), nor frames refused before acceptance (over max frame size,
    // malformed padding/priority, even id: nghttp2 fails before the open). Only _fatal
    // reads it; idle-state rules stay on _maxInboundSid, whose raise waits for the
    // skip-record check (5.1.1) to see the line as at frame arrival.
    this._reachedSid = 0;
    // Set membership, not a scan of the history arrays: #78 in OPTIMIZATION.md. Browser
    // open/reset loops kept both histories full and each frame paid 32 + 256 Array.includes
    // probes. Insertion order makes evicting the first value the same oldest-first trim.
    this._refused = new Set();
    this._dropped = null; // ids a reset ended, newest last
    // Highest id ever put in any of the three histories. Stream ids only grow, so a fresh
    // id above this line cannot be in one of them and needs no lookup at all.
    this._maxGoneSid = 0;
    // Ids whose message ended in this read batch (_dropStream). Next read clears them:
    // after the batch a frame for the answered, forgotten stream is 5.1's discard, not a
    // connection error -- node's verdict too (GAP= in tools/probe-inbound-limits.js, U1/U3/U8/U9).
    this._ended = new Set();
    // The one stream that closed on its own terms in this batch, kept for the
    // error node still reports on a DATA frame that arrives for it before the
    // batch ends (the object is otherwise dropped from _streams on close).
    this._lastClosedStream = null;
    this._closing = false;
    this._closeAfterWrite = false;
    this._closeEmitted = false;
    this._liveStreams = 0;
    this._goawaySent = false;
    this._idleTimer = null;
    this._inBatch = false;

    socket.on('error', (err) => this._onSocketError(err));
    socket.on('end', () => {
      // node has no socket 'end' teardown: socketOnClose (core.js:3653) sweeps live
      // streams with NGHTTP2_CANCEL before closeSession destroys. Here 'end' is the
      // first half of that close, so the sweep precedes the NO_ERROR destroy below.
      for (const stream of [...this._streams.values()]) {
        stream.close(CANCEL);
      }
      this.destroy(NO_ERROR);
    });
    // 'finish': everything written reached the OS, so close()'s GOAWAY is not cut off by
    // destroy -- but the session is not over. node keeps reading until the PEER closes,
    // receiving and reporting its answer to the GOAWAY; the wait ends at peer FIN ('end'
    // above) or 'close'.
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
    // node defers setupHandle until the socket reports connected ("socket.connecting ||
    // socket.secureConnecting", core.js). Accepted server sockets are; a handshake socket
    // may still be connecting, and under TLS ALPN is unknown until 'secureConnect'.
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

  // Server setupHandle (node core.js): advertise SETTINGS, fill encryption/ALPN getters,
  // tell the app the session is up. 'connect' (session, socket) fires on the next tick so
  // a later listener still catches it -- at setup, before any peer octet, NOT at the preface.
  // v26.12.1 (tools/probe-handshake.js CASE1/CASE6): both arguments, createServer and handshake.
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
    // setupHandle raises the connection receive window with one WINDOW_UPDATE(stream 0)
    // after SETTINGS, before 'connect' (v26.12.1: 1048576 -> increment 983041). The default
    // or lower cannot shrink a live window, so nothing is sent then.
    if (this.state.effectiveLocalWindowSize > DEFAULT_WINDOW) {
      this._windowUpdate(0, this.state.effectiveLocalWindowSize - DEFAULT_WINDOW);
      this._flush();
    }
    // setupHandle announces `origins` with one ORIGIN frame, server sessions only and only
    // for an array, after SETTINGS before 'connect'. A bad entry throws from origin()
    // synchronously, uncaught on live node (non-URL -> ERR_INVALID_URL), so this lets it stand.
    if (Array.isArray(this._origins)) {
      this.origin(...this._origins);
    }
    this._connectEmitted = true;
    this._tick(() => this.emit('connect', this, this._socket));
  }

  // ---- outbound queue --------------------------------------------------------
  // END_STREAM DATA is marked when staged so a later pushStream can cut it from the batch
  // (_stagedEndStream/_stagedEndStreamStaged). Padding, staging, pool take, commit and
  // socket write live in the base class; only marker forms and close/requeue guards differ.
  _stagedEndStream(sid, head, q0) {
    this._esMarkers.set(sid, { q0, head });
  }
  // stage-form markers point into the buffer that is about to leave; turn them into
  // buffer-relative ones so a later pushStream can still cut the frame out
  _stagedCommitted(chunk) {
    if (this._esMarkers.size) {
      for (const m of this._esMarkers.values()) {
        if (m.stage) {
          m.buf = chunk;
          m.stage = false;
        }
      }
    }
  }
  _stagedEndStreamStaged(sid, off, len) {
    this._esMarkers.set(sid, { stage: true, off, len });
  }

  // Hands queued frames to the socket. Written corked, so one _writev carries it on both
  // transports (net.Socket cork() bumps state.corked -> clearBuffer vector path): HEADERS +
  // DATA + WINDOW_UPDATE stay in one TCP segment with no concatenation.
  // One batch at a time: handed buffers belong to the socket until the callback (TLS encrypts
  // at flush time, possibly after the next read), so an app writing to a buffer passed to end()
  // would change promised bytes. The queue fills behind the write; sendData()'s cap defers
  // streams until _onWritten() restarts them.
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
    const batch = this._takeWriteBatch();
    // from here the bytes belong to the socket; there is nothing left to reorder
    this._esMarkers.clear();
    // END_STREAM frames cut out for a push go last: nghttp2 flushes control before DATA,
    // and this point, after the staging commit, is the tail of the turn's output.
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
    this._writeBatch(batch);
  }

  // The in-flight byte count and streams stalled for lack of queue room are both
  // released before the next write can refill them.
  _beforeWriteAgain() {
    this._frozenLen = 0;
    // Room in the queue is a reason to stall a stream, so its release is also a
    // reason to restart one: without this, a stream deferred for lack of room has
    // no event that ever looks at it again unless the peer also owes it credit.
    this._releaseAll();
  }

  // The one write-path re-check, one-shot: only a predicate deferred while bytes were in
  // flight asks for it. Re-checking on every write broke 17 event-order traces that agree
  // with node; deferring the whole look-over with setImmediate (node's stream teardown)
  // broke 7. Both failures were the socket destroyed before the peer's answer was read.
  // A gracefully closing session now ends and resumes its socket, so 'close' waits for
  // that answer and the traces keep node's order.
  _afterWriteDrained() {
    if (this._closeAfterWrite) {
      this._closeAfterWrite = false;
      this._maybeFinishClose();
    }
  }

  // The connection's own first SETTINGS occupies a pending-ACK slot, exactly
  // as it does in nghttp2 (the client half queues its ACK with the applied values).
  // On this half a submit takes effect now and leaves in the current batch.
  _settingsSentTail() {
    this._flush();
  }

  // Single-scratch outbound block: prepare() reads the caller's map (getters and all) BEFORE
  // reserving room, writePrepared() writes HPACK straight into staging: no module-level scratch,
  // subarray or memcpy; 9-octet headers inserted in place from the last CONTINUATION backwards
  // (#68 in OPTIMIZATION.md). END_STREAM rides the first frame even with CONTINUATIONs (RFC
  // 9113 6.2/5.1/8.1, measured on node). prefixSid adds PUSH_PROMISE's four-octet promised id;
  // priority adds the HEADERS allowance; prep skips a second parse (respondWithFD). Over-estimate
  // refused at prep time, not thrown (nghttp2_session.c session_prep_frame): node emits
  // 'frameError' and closes a turn later; v26.12.1 oversize trailer: frameError(1, 6, sid),
  // rstCode 6, RST_STREAM(6) then GOAWAY(0).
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
      // Padding is opt-in, so the in-place single-stage layout stays on the common path.
      // A padded frame needs a leading pad-length octet and a zero tail in every frame,
      // which cannot shift written CONTINUATION headers, so encode into one owned buffer
      // and let _frame() pad each HEADERS/CONTINUATION (CONTINUATION not padding-eligible,
      // RFC 9113 6.3).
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
      // The first payload octet is the prefix, not HPACK: later frames start max octets
      // after the FIRST frame's payload, prefix octets before payloadOff.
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

  // `prep`: optional hdr.prepare() plan made when the status was needed before framing
  // (bodyless 204/205/304 ends inside respond()). Passing it through keeps one parse of
  // the caller's header object.
  sendHeadersAt(sid, headers, opts, end, prep) {
    return this._writeBlockAt(sid, headers, opts, HEADERS, end, undefined, true, prep);
  }

  // node's onFrameError (internal/http2/core.js): emitter is the stream while the session
  // holds it, session otherwise; 'frameError' is synchronous, close deferred a turn (node:
  // let a GOAWAY in flight arrive first). stream.close(code) is guarded by closed, so a
  // stream finished on its own terms keeps its rstCode: an oversize *informational* block
  // is refused, the final response still goes out with NO_ERROR before this runs.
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

  // PUSH_PROMISE half: the whole verdict is deferred, not just the close. pushStream
  // hands its callback to process.nextTick (core.js:3048), so node's 'frameError' from
  // the send loop is measured AFTER the callback with no error; sync would put it first.
  // The promised stream does not exist yet either (constructed after this returns).
  _refusePush(parentSid, promisedSid) {
    // Parent captured now, not in the deferred turn: node's onFrameError looks it up in
    // the send loop with close still pending, so 'frameError' lands on the parent even
    // though it finishes NO_ERROR a moment later. h2lean's stream leaves _streams at its
    // close, synchronous inside the app's end() -- a setImmediate lookup would miss it
    // and emit on the session (measured).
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

  // PUSH_PROMISE (RFC 9113 6.6): 4-octet promised id (R=0) + block fragment. Frame on
  // the PARENT (odd) id, promised id inside even; CONTINUATION split mirrors sendHeaders,
  // first frame carries the prefix. Returns true when refused, so pushStream marks the
  // promised stream before its callback (sendHeaders' contract with respond()).
  sendPushPromise(parentSid, promisedSid, headers) {
    // nghttp2 flushes control before DATA, so a PUSH_PROMISE from the same turn as the
    // parent's end() rides ahead of its END_STREAM; a client refuses a push with a closed
    // parent (RST(CANCEL), measured above), so the parent's unwritten END_STREAM moves
    // behind the promise frames. After the batch leaves (_writePending clears markers)
    // the stream is closed nghttp2-side too and pushStream no longer reaches this line.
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
    // node's prep estimate gives PUSH_PROMISE no priority allowance
    // (session_estimate_headers_payload passes 0), hence priority=false. v26.12.1 with
    // {':path':'/pushed', ':authority':'a', 'x-big':'X'.repeat(n)}: node fills :method
    // and :scheme, so five fields, estimate 121+n; bound 150 pushes n=29, refuses n=30,
    // default 65415/65416 (test/outbound-bound.test.js). Refusal lands on the PARENT's
    // 'frameError' and closes the PROMISED stream with INTERNAL_ERROR while the parent's
    // answer still goes out (nghttp2_session_close_stream(promised_sid,
    // NGHTTP2_INTERNAL_ERROR)). Promised id is the first frame's four-octet prefix;
    // _writeBlockAt splits the rest into CONTINUATIONs.
    return this._writeBlockAt(parentSid, headers, { request: true },
      PUSH_PROMISE, false, promisedSid, false);
  }

  // Remove a not-yet-committed END_STREAM staged by _frame: stage-form half of the
  // pushStream cut. Not out in a batch, so a trailer after end() can supersede it
  // (stream._recallStagedEnd). False with no marker, or once the frame is queued/on the
  // wire (octets gone, caller keeps its state). While stream._esStaged is set the
  // marker is stage-form: compat's end() caller runs only its sync turn and nextTicks
  // before the 'wantTrailers' tick (write() after end() throws; pushStream cuts its own),
  // and the committing flush is a microtask behind both.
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


  // Carves dead streams' frames out of the outbound queue: one committed chunk holds every
  // stream that wrote while the batch was open, so a "dead" event (GOAWAY refusal, teardown)
  // cannot reach them through the queue before uncork flies the mixed batch. Each frame names
  // its stream, so boundaries are walked from the bytes (walkStagedFrames): live _stage compacted
  // with _cutStagedES's copyWithin, committed chunks re-sliced like sendPushPromise. Kept frames
  // keep order, dropped DATA refunds its window (_purgeRefund); nothing runs on the write path,
  // and a region that does not walk as whole frames stays untouched (old behaviour, never
  // corruption). Frames handed to the socket (in-flight batch, _returning) are past recall for
  // everyone, node included; only _outQ and live _stage are carved.
  // No in-flow caller yet: the server has no GOAWAY-refusal rule (its streams are the peer's),
  // so callers are app-driven teardown -- session.close() drain, shutdown, aborted request.
  // The client wires its refusal (Http2ClientSession _onGoaway), the measured shape.
  _purgeQueued(dead) {
    const max = this.remoteSettings.maxFrameSize;
    let dropped = 0;
    // Dead streams' END_STREAM markers go with their frames; survivors ride the surgery below.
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
          // Stage-form markers move down by the dead octets ahead of them; survivors
          // are in kept frames.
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
        // Owned pair: head is the whole frame header, body behind it; both leave or stay.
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
        stream._heldLen += buf.length;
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
      // Queue room is a third limit beside the two windows. Without it every stream
      // staged its whole body while a write was in flight (_flush does nothing while
      // writing): 64 connections serving 256 KB staged 16 MB each, put 8 MB in one
      // write(), moved 251 KB per request through the now-removed compaction.
      const room = Math.min(this._connSendWin, stream._sendWin,
        this._maxOutBatch - this._outLen - HEADER_LEN);
      const take = Math.min(room, max, total - off);
      if (take <= 0) {
        break;
      }
      const last = end && off + take === total;
      // Owned: a view of the app's buffer, not copied. Whole-body frames need no view
      // (take === total only at off === 0, take bounded by total - off); the view object
      // is the ~28 ns #57 in OPTIMIZATION.md. lib/server/Http2ServerStream.js's pump
      // and the client's _pending loop already make the same skip.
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
      stream._heldLen = total - off;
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
    // RFC 9113 6.4: RST_STREAM payload is exactly the 4-octet code. The old reason
    // tail wrote an illegal frame a strict peer must answer with FRAME_SIZE_ERROR -- this
    // stack's own client does (test/inbound-limits.test.js).
    const body = Buffer.allocUnsafe(4);
    body.writeUInt32BE(code >>> 0, 0);
    this._frame(RST_STREAM, 0, sid, body, true);
  }

  sendGoaway(lastStreamID, code, reason) {
    // Writing GOAWAY is not an event: node emits 'goaway' only on RECEIPT
    // (internal/http2/core.js:769; "sending a goaway frame has no other effect"), so a
    // listener is the peer's decision, never our own shutdown. Announcing ours fired it
    // on a shutdown it had no part in.
    // node's validateBuffer admits Buffer and any TypedArray/DataView as opaqueData,
    // written verbatim (v26.12.1); keep the older string form too -- callers use it.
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
  // Shared parse loop calls this before any frame; only the server has work here (client
  // preface is outbound).
  _onSocketDataPrologue(chunk, n) {
    // Dropped, not length-cleared: reassignment beats the right-trim (#38 in OPTIMIZATION.md).
    this._ended = new Set(); // the last batch's finished streams are no longer here
    this._lastClosedStream = null;
    this._touchIdleTimer();

    if (this._prefaceSeen < PREFACE_LEN) {
      const take = Math.min(PREFACE_LEN - this._prefaceSeen, n);
      const expected = f.PREFACE.subarray(this._prefaceSeen, this._prefaceSeen + take);
      if (!chunk.subarray(0, take).equals(expected)) {
        this._fatal(PROTOCOL_ERROR, 'Received bad client magic byte string',
          'ERR_HTTP2_ERROR', '', -903);
        return -1;
      }
      this._prefaceSeen += take;
      // the chunk stopped inside the preface: nothing was produced, but the
      // batch flag must not leak into whatever the peer sends next
      if (take >= n) {
        this._endBatch();
        return -1;
      }
      return take;
    }
    return 0;
  }

  // A throw out of the frame handler is a frame error on this half; the client has no such handler.
  _dispatchFrame(type, flags, sid, buf, start, len) {
    try {
      this._handle(type, flags, sid, buf, start, len);
    } catch (err) {
      return this._onFrameError(err, sid);
    }
    return this._open;
  }

  // RFC 9113 3.4: the client's first frame is SETTINGS. nghttp2 (lib/nghttp2_session.c
  // v1.70.0, NGHTTP2_IB_READ_FIRST_SETTINGS) enforces it literally: no ACK, else
  // GOAWAY(PROTOCOL_ERROR) with debug "SETTINGS expected". Live node gives exactly that
  // for HEADERS, PING and SETTINGS-with-ACK, which this accepted. Worth checking:
  // settings parameterise the initial window, header table size and concurrency, so a
  // request answered before them uses numbers that may still move.
  _firstFrameCheck(type, flags) {
    if (this._firstFramePending) {
      this._firstFramePending = false;
      if (type !== SETTINGS || (flags & F_ACK) !== 0) {
        this._fatal(PROTOCOL_ERROR, 'SETTINGS expected');
        return false;
      }
    }
    return true;
  }
  // Server reports the same violation with its own debug data and ERR_HTTP2_ERROR;
  // client half keeps a different message.
  _frameTooLarge() {
    this._fatal(FRAME_SIZE_ERROR, 'Protocol error', 'ERR_HTTP2_ERROR',
      'too large frame size', -505);
  }

  // Two CONTINUATION failures here: opening-frame mismatch names "a matching HEADERS",
  // overrun is INTERNAL_ERROR; both read from nghttp2, measured on node.
  _fatalContinuation(overflow) {
    return this._fatal(overflow ? INTERNAL_ERROR : PROTOCOL_ERROR, overflow
      ? 'CONTINUATION: too many frames for one block'
      : 'CONTINUATION without a matching HEADERS');
  }

  // A throw while feeding a straddling frame is a frame error here, the whole-frame handler.
  _feedFragPayload(piece, payloadOff) {
    const sid = this._fragSid;
    try {
      return super._feedFragPayload(piece, payloadOff);
    } catch (err) {
      return this._onFrameError(err, sid);
    }
  }

  _finishFragFrame() {
    const sid = this._fragSid;
    try {
      return super._finishFragFrame();
    } catch (err) {
      return this._onFrameError(err, sid);
    }
  }

  _handle(type, flags, sid, buf, start, len) {
    // RFC 9113 6.10: only CONTINUATION may follow a header block; interruption is a
    // connection error, not a skip. nghttp2: GOAWAY(PROTOCOL_ERROR) 'unexpected
    // non-CONTINUATION frame or stream_id is invalid', measured on node for SETTINGS,
    // PING, WINDOW_UPDATE, RST_STREAM and DATA; this also covers HEADERS (once separate).
    if (this._hdrSid !== -1 && type !== CONTINUATION) {
      this._fatal(PROTOCOL_ERROR, 'frame interleaved with an unfinished header block');
      return;
    }
    switch (type) {
      case SETTINGS:
        // RFC 9113 6.5: SETTINGS names no stream, an ACK carries no entries. Node
        // (h2spec http2/6.5): SETTINGS on stream 1 -> GOAWAY(PROTOCOL_ERROR), SETTINGS|ACK
        // with one octet -> GOAWAY(FRAME_SIZE_ERROR); this used to ACK both and keep the
        // connection up, so the peer never heard about its own misframing.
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
          // Oldest outstanding submit: node's settingsCallback gets (null, localSettings,
          // duration) in ms on a monotonic clock, and 'localSettings' fires on EVERY ack,
          // including our own first SETTINGS. Live node 26: two ACKs -> two events, one
          // callback, event before callback.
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
          // node isolates a listener throw here (C++ MakeCallback TryCatch in
          // settingsCallback, internal/http2/core.js): one uncaughtException, session
          // survives, no GOAWAY. Measured v26.15.0, raw-socket probe.
          isolateAppCallback(() => this.emit('localSettings', this.localSettings));
          return;
        }
        if (this._ackFlooded()) {
          return;
        }
        this._applySettings(buf, start, len);
        // Refused block: no remoteSettings event, no ACK. node's protocol error ends the
        // session here (maxSettings 1: one session, no stream/remoteSettings, GOAWAY(11, 0)).
        if (!this._open) {
          return;
        }
        // node isolates a listener throw here (onSettings, MakeCallback): measured
        // v26.15.0, one uncaughtException per SETTINGS, session survives, no GOAWAY.
        isolateAppCallback(() => this.emit('remoteSettings', this.remoteSettings));
        this._frame(SETTINGS, F_ACK, 0, null);
        return;
      case PING: {
        // RFC 9113 6.7: stream 0, exactly 8 octets, both ways. Node (h2spec http2/6.7,
        // 5.4.1): PING on stream 3 -> GOAWAY(PROTOCOL_ERROR), PING|ACK with 4 octets ->
        // GOAWAY(FRAME_SIZE_ERROR); this ACKed the first (echoing an identifier it must
        // not interpret) and ignored the second.
        if (sid !== 0) {
          this._fatal(PROTOCOL_ERROR, 'PING with a non-zero stream id'); return;
        }
        if (len !== 8) {
          this._fatal(FRAME_SIZE_ERROR, 'PING payload must be 8 octets'); return;
        }
        // Payload goes to the app, which may keep it: a straddling PING gets its own
        // fresh buffer, never reused, so the view cannot change (AGENTS.md 5: issued
        // buffers stay valid). Node's C++ payload is fresh and stable too.
        // allocUnsafe, not Buffer.from(subarray): app and ACK each need a fresh buffer;
        // pooled small allocation is cheaper (lib/headers.js block cache measures the same).
        // f.copyInto, not buf.copy: at 8 octets the native validation floor is the whole
        // cost (26.0 ns vs 12.1, #56 in OPTIMIZATION.md). The length check above is
        // load-bearing: copy clamps an overrun, the stores do not.
        const payload = Buffer.allocUnsafe(8);
        f.copyInto(payload, 0, buf, start, start + 8);
        if (flags & F_ACK) {
          // PING|ACK answering our own ping is not an event: node's onPing only sees
          // PING without ACK (peer's PING|ACK leaves the 'ping' listener count untouched).
          // It resolves ping()'s entry with (null, durationInMilliseconds, pong).
          const entry = this._pingQ.shift();
          if (entry !== undefined) {
            entry.cb(null, Number(process.hrtime.bigint() - entry.at) / 1e6, payload);
          } else {
            // ACK with no PING outstanding: live node gives ERR_HTTP2_ERROR "Protocol
            // error" on the session, close and GOAWAY(error 2, last 0) with empty debug
            // and no 'goaway' event. nghttp2 puts INTERNAL_ERROR on the wire, not
            // PROTOCOL_ERROR, with node's own error shape rather than the default
            // ERR_HTTP2_SESSION_ERROR a fatal would report.
            this._fatal(INTERNAL_ERROR, 'Protocol error', 'ERR_HTTP2_ERROR', '', -505);
          }
          return;
        }
        // The frame is answered before the application sees it, and the same fresh buffer
        // serves both: _frame copies eight octets into the staging buffer rather than keeping
        // the reference, so what the application holds afterwards is nobody else's to move.
        if (this._ackFlooded()) {
          return;
        }
        this._frame(PING, F_ACK, 0, payload);
        // node isolates a listener throw here (onPing, MakeCallback): measured v26.15.0,
        // one uncaughtException, session survives, no GOAWAY, later frames still delivered.
        isolateAppCallback(() => this.emit('ping', payload));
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
        // CVE-2024-28182: one block, not an unbounded number of frames. Counted here,
        // not by size: the bounded cost is frame handling; _appendHdr's byte bound stays.
        if (++this._hdrCont > MAX_CONTINUATIONS) {
          this._fatal(INTERNAL_ERROR, 'CONTINUATION: too many frames for one block');
          return;
        }
        this._headerContinuationFlags(flags);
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
        // RFC 9113 6.3: payload fixed 5 octets, frame always names a stream; stream 0
        // MUST get a connection error PROTOCOL_ERROR. Contents are deprecated (RFC 9218)
        // and ignored, but length and stream id are not: node (h2spec http2/6.3) gives
        // GOAWAY(FRAME_SIZE_ERROR) for 4 octets and silently drops stream 0 -- the one
        // place parity and the RFC disagree, so follow the RFC. Self-dependency was a
        // stream PROTOCOL_ERROR in RFC 7540 5.3.1; RFC 9113 5.3.2 deprecated priority and
        // 6.3 keeps only the two rules above. Both stacks drop self-dependent PRIORITY
        // (probe K4: ACK ANSWERED, frame ignored) while h2spec's http2/5.3.1 arm still
        // asks for RFC 7540's error -- do not bend to the tool (AGENTS.md 10).
        if (len !== 5) {
          this._fatal(FRAME_SIZE_ERROR, 'PRIORITY payload must be 5 octets'); return;
        }
        if (sid === 0) {
          this._fatal(PROTOCOL_ERROR, 'PRIORITY on stream 0'); return;
        }
        // nghttp2 1.71 session_update_glitch_ratelim charges this deprecated frame even
        // though its contents are ignored; an empty bucket ends the session here.
        this._chargeGlitch();
        return; // RFC 9218: weight-only, ignored
      case PUSH_PROMISE:
        this._fatal(PROTOCOL_ERROR, 'peer sent PUSH_PROMISE');
        break;
      case ALTSVC: {
        // RFC 7838 4. A malformed ALTSVC is discarded, never fatal: measured on node, a 1-octet
        // type-10 frame leaves the connection up and the next request served (the unknown-frame
        // case in test/inbound-limits.test.js sends exactly that and still expects ANSWERED).
        const a = parseAltSvc(buf, start, len);
        if (a !== null) {
          this.emit('altsvc', a.alt, a.origin, sid);
        }
        return;
      }
      case ORIGIN: {
        // RFC 8336 2: malformed discarded, never fatal (5-octet type-12 leaves node up).
        // TLS-gated like node's onOrigin: over h2c parsed then ignored, no event, no set
        // change. 'origin' carries the whole array, as node emits. Overflow of
        // maxOriginSetSize destroys with ERR_HTTP2_TOO_MANY_ORIGINS; a server has no cap
        // (undefined), so `size >= undefined` stays silent.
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
        // RFC 9113 5.5: "Implementations MUST discard frames that have unknown or
        // unsupported types." Live node (tools/probe-inbound-limits.js): type 99 and 0xff
        // with a 4 KiB payload leave the connection up, next request served; h2lean same.
        // A fatal here would break every unannounced extension frame. ALTSVC (10) and
        // ORIGIN (12) are parsed above, their malformed forms discarded there too, so a
        // named type never tears the connection down. What is NOT ignored is a frame
        // interrupting a field block (5.5 forbids it, case above).
        // nghttp2 1.71 charges unknown types to its glitch bucket before discarding
        // them; the frame is still ignored, but the 10001st inside one second is fatal.
        this._chargeGlitch();
                                        // unknown frame types are ignored
    }
  }

  // CVE-2020-11080: the frame-size limit exempts SETTINGS (_allowFrame, RFC 9113 6.2),
  // so without an entry bound a peer can hand us any number of entries. 32 is node's
  // default; maxSettings moves it per session (_maxSettings above). node's error:
  // ERR_HTTP2_ERROR "Protocol error" with the count reason as GOAWAY debug data, not
  // a session error named after the reason.
  _checkSettingsCount(len) {
    if (len / 6 > this._maxSettings) {
      this._fatal(ENHANCE_YOUR_CALM, 'Protocol error', 'ERR_HTTP2_ERROR',
        'SETTINGS: too many setting entries', -505);
      return false;
    }
    return true;
  }

  // The server applies stricter value ranges than the client: the peer is untrusted
  // here, and each refusal is the one nghttp2/node report for that setting.
  _validatePeerSetting(id, value) {
    if (id === 0x5 && (value < 16384 || value > 16777215)) {
      this._fatal(PROTOCOL_ERROR, 'SETTINGS_MAX_FRAME_SIZE out of range');
      return false;
    }
    if (id === 0x4 && value > 0x7fffffff) {
      this._fatal(FLOW_CONTROL_ERROR, 'SETTINGS_INITIAL_WINDOW_SIZE out of range');
      return false;
    }
    if (id === 0x1 && value > 0x7fffffff) {
      this._fatal(COMPRESSION_ERROR, 'SETTINGS_HEADER_TABLE_SIZE out of range');
      return false;
    }
    // RFC 9113 6.5.2: ENABLE_PUSH is boolean; 6.5.1 makes an out-of-definition value
    // a PROTOCOL_ERROR. Node (h2spec http2/6.5.2): =2 ends the connection; unknown ids ignored.
    if (id === 0x2 && value > 1) {
      this._fatal(PROTOCOL_ERROR, 'SETTINGS_ENABLE_PUSH must be 0 or 1');
      return false;
    }
    return true;
  }

  // State getter mirrors the client's connection window as numbers; no stream needs
  // restarting (inbound DATA is released by its reader).
  _afterSettings() {
    this.state.remoteWindowSize = this._connSendWin;
  }

  // ---- HEADERS assembly -------------------------------------------------------
  // Server-only checks: a priority dependency naming the stream itself is a connection
  // error; only a client may open an even id. node passes opening HEADERS flags to
  // 'stream' as its third argument.
  _priorityDependsOnSelf(head, base, p, sid) {
    return (head.readUInt32BE(base + p) & 0x7fffffff) === sid;
  }

  _headerStart(sid) {
    if ((sid & 1) === 0) {
      this._fatal(PROTOCOL_ERROR, 'even-numbered stream id from a client');
      return false;
    }
    return true;
  }

  _headerFlagsStart(flags) {
    this._hdrFlags = flags;
  }

  _headerAccepted(sid, _flags) {
    // Frame accepted: nghttp2 opens its stream here, before the block is decoded (_reachedSid).
    if (sid > this._reachedSid) {
      this._reachedSid = sid;
    }
  }


  // Frozen headers object for one shape. Object.freeze is shallow: node's toHeaderObject
  // puts set-cookie in an array, so freeze it too or push() corrupts every sharing request.
  // The sensitive list under the symbol is the same kind; Object.keys skips symbols, so
  // freeze it explicitly.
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

  // Validates a decoded request (or trailer) list: null = fields may go to the app
  // as-is, {problem} = refuse the stream, {fields} = only illegal-name lines dropped.
  // The constants above carry each rule's reason and source.
  // flags = decoder's never-indexed marker for this block, or null. Dropped lines must
  // not reach the sensitive list: node's list holds DELIVERED names, and a refused field
  // never arrives (v26.12.1 never-indexed non-token name -> empty list). The kept copy,
  // which shifts indices when it drops a line, carries a parallel flags array sliced and
  // pushed at exactly the copy/push sites.
  _requestProblem(src, count, trailer, flags) {
    let method = null, path = null, scheme = null, authority = null, host = null;
    let protocol = null, contentLength = null;
    // RFC 9113 8.1: pseudo-headers, if any, come before regular fields; a later one
    // is a violation. A trailer block allows none, so the flag starts in that state.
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
        // check_pseudo_header() (nghttp2): repeated pseudo-header or empty value refused.
        // Empty is the smuggling case: drop vs keep disagree about the request.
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
            // Extended CONNECT must be offered by us first; enableConnectProtocol is off
            // by default, which is what makes node refuse an unoffered :protocol.
            if (!this.localSettings.enableConnectProtocol) {
              return { problem: ':protocol without enableConnectProtocol' };
            }
            // check_header_value_rfc9113() applies: RFC9113_VALUE_BAD_RE above, class and edges.
            if (RFC9113_VALUE_BAD_RE.test(value) || RFC9113_EDGE_WS_RE.test(value)) {
              return { problem: `:protocol ${value} has illegal characters` };
            }
            protocol = value;
            break;
          default:
            // RFC 9113 8.1: an unknown pseudo-header is a PROTOCOL_ERROR; :status lands
            // here too (a server never receives it on a request).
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
        // RFC 9113 8.2.2: TE only with value "trailers" -- CVE-2020-8287's
        // Transfer-Encoding hole from the other side.
        if (value !== 'trailers') {
          return { problem: `te: ${value} is not "trailers"` };
        }
      } else if (name === 'content-length') {
        if (!NUM_RE.test(value)) {
          return { problem: `content-length ${value} is not numeric` };
        }
        // CL_53: past 2^53 the promise cannot be compared exactly, so refuse here.
        // node serves up to INT64_MAX; the gap is written down with the constant.
        if (clPast53(value)) {
          return { problem: `content-length ${value} exceeds 2^53` };
        }
        // Two copies are the smuggling case: nghttp2 refuses a second even when both
        // agree, and node does too (measured).
        if (contentLength !== null) {
          return { problem: 'content-length repeated' };
        }
        contentLength = value;
      } else if (name === 'host') {
        // host goes through nghttp2's pseudo-header rules (HOST flag in
        // http_request_on_header): empty is a hard error, not a drop (node:
        // tools/probe-validation-parity.js host-empty). check_authority("") passes;
        // emptiness refuses.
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
      // Last per-field rule, the only one looking at the whole value: a disallowed
      // character or RFC 9113 edge (SP/HTAB first/last) drops the field, stream lives
      // (NGHTTP2_ERR_IGN_HTTP_HEADER; node measured in bench/micro/probe-value-matrix.js
      // for the class, tools/probe-validation-parity.js value-* for edges; an empty value
      // has no edges and is delivered). It sits after the rules above because those win:
      // a 'te' or 'content-length' carrying CR or a leading space is a PROTOCOL_ERROR on
      // node, not a drop (bench/micro/probe-value-order.js, te-lead-ws / cl-lead-ws).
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
      // RFC 9113 8.5: CONNECT has no applicable :path/:scheme; authority is the request.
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
    // nghttp2_check_path() refuses outside 0x21-0x7e and 0x80-0xff; PATH_BAD_RE above
    // has the measurement and the smuggling shape it closes.
    if (PATH_BAD_RE.test(path)) {
      return { problem: `:path ${path} has illegal characters` };
    }
    // check_path() (nghttp2): with http/https scheme (flagged case-insensitively, see
    // schemeHttpLike) the path is absolute, or "*" for system-wide OPTIONS. Anything else
    // is refused -- a relative form is what a downstream HTTP/1 translator resolves itself.
    if (schemeHttpLike(scheme)
        && path.charCodeAt(0) !== 47 /* / */
        && !(method === 'OPTIONS' && path === '*')) {
      return { problem: `:path ${path} does not start with "/"` };
    }
    return kept === null ? null : { fields: kept, neverFlags: keptFlags };
  }

  _processBlock(sid, end, block, pieces, from, to) {
    const existing = this._streams.get(sid);
    // Field list source: scratch's backing array on a decode, cached copy on a shape
    // hit. Both read by index, so the valid length travels next to the list (FlatList
    // count, array length) instead of being re-derived at each use.
    let fields;
    let fcount;
    let shared = null;
    let bytes = 0;
    // Verdict: null means fields may go to the application.
    let verdict;
    // blockFlags: never-indexed markers of DELIVERED lines -- decoder's list with no
    // drops, verdict's copy when filtered, cached snapshot on a hit, null if none.
    // neverNames() turns them into the array under node's `sensitiveHeaders` symbol.
    let blockFlags;

    try {
      if (this.decodeShape(block, pieces, from, to, FLAT, existing === undefined, false)) {
        const hit = BLOCK.hit;
        // Whole block seen before on this connection under the same table state: no
        // decode, rebuild or re-validation -- the fields were checked when entered.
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
          // A client varying one header (x-request-id) makes every lookup a miss and
          // every miss two allocations, worse than no cache: give up once the ratio
          // proves it. With shareHeaders, freezing stays uniform either way.
          if (++this._shapeMisses > 64 && this._shapeHits * 4 < this._shapeMisses) {
            this._shapes = null;
          } else {
            if (shapes.size >= MAX_SHAPES) {
              shapes.clear();
            } // bounded: clients vary
            // Owned snapshot for the shape cache: allocUnsafe + copyInto, not Buffer.from (#18).
            let blockCopy = null;
            if (block !== null) {
              blockCopy = Buffer.allocUnsafe(block.length);
              f.copyInto(blockCopy, 0, block, 0, block.length);
            }
            const entry = {
              block: blockCopy !== null ? blockCopy : pieceConcat(pieces, from, to),
              flat: fields.slice(0, fcount), bytes, headers: null,
              verdict,
              // Snapshot copy, not the decoder's live array: the next decode clears it
              // in place, and this entry must survive.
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

    // RFC 9113 5.1: a stream's state precedes the frame, so this is decided before the request.
    // HEADERS after the peer's END_STREAM is a connection error STREAM_CLOSED whatever the fields:
    // node (probe U3, U9) gives GOAWAY(STREAM_CLOSED) even for an invalid second block. 5.1 says
    // "MAY ... treat ... as a connection error"; h2lean takes it for BOTH half-closed(remote) and
    // just-closed _ended. A stream error is the other reading of half-closed(remote), but node
    // makes no distinction and h2spec waits for the error, not a discard's silence. Sitting above
    // the trailer rule keeps a LEGAL trailer (message still open) on that path.
    // The arms failing on BOTH stacks are frames after the answer closed the stream, which 5.1
    // lets the endpoint discard, where the tool expects RFC 7540's "MUST treat that as a connection
    // error of type STREAM_CLOSED" against 9113's "MAY". An error there is not a fix: it ends the
    // connection over a frame the RFC lets the server ignore (AGENTS.md 10).
    if (existing !== undefined ? existing._state.remoteClose === 1
      : (!this._isGone(sid) && sid <= this._maxGoneSid && this._ended.has(sid))) {
      // node discards an answer staged for this id in the same batch before it
      // terminates the session, so the GOAWAY is the only frame the peer sees.
      this._purgeQueued(new Set([sid]));
      this._fatal(STREAM_CLOSED, 'HEADERS after the peer ended the stream');
      return;
    }
    if (existing === undefined) {
      if (sid <= this._maxInboundSid) {
        // An id at or below the highest opened cannot open a NEW stream: 5.1.1 says
        // a skipped stream left "idle" cannot be established. With a record
        // (refused/reset), following frames are that stream's and 5.1's discard is
        // right (probes U15, U16, U19; node agrees); with none, the peer is opening a
        // forbidden id, which 5.1.1 makes a PROTOCOL_ERROR. node stays silent (h2spec
        // 5.1.1 flags it), so this is the second place after PRIORITY on stream 0
        // following the RFC over node; the id does not move, so following frames keep
        // their category.
        // The discard also fails h2spec's two 'closed: ... after sending RST_STREAM
        // frame' arms: RFC 9113 5.1 says "An endpoint MUST minimally process and then
        // discard any frames it receives in this state", RFC 7540 made it a stream
        // STREAM_CLOSED. node discards too (probe U6: ACK) and the tool waits for the
        // error on both -- do not answer with one (AGENTS.md 10).
        if (this._isGone(sid)) {
          return; // refused or reset earlier: the discard of 5.1
        }
        this._fatal(PROTOCOL_ERROR, 'HEADERS on an id below the highest one opened');
        return;
      }
      // Id taken before any refusal, because the peer opened it: frames already on the
      // wire for it are in-flight frames of a refused stream (node probe U17: DATA after
      // refused HEADERS ignored, next request served), not the 'idle' error of 5.1.
      this._maxInboundSid = sid;
      this.state.lastProcStreamID = sid;
    }

    // RFC 9113 8.1.1: a request failing message parsing gets RST_STREAM(PROTOCOL_ERROR)
    // before the app sees it. Checking here -- after decode, before stream object or
    // event -- makes "handler never reached", the only verdict that denies a smuggling
    // chain its second reader.
    if (verdict !== null && verdict.problem !== undefined) {
      // A live stream takes the stream error, not a bare reset: node
      // (tools/probe-trailer-rst.js) gives a trailer with a pseudo-header
      // RST_STREAM(PROTOCOL_ERROR) on the wire AND ERR_HTTP2_STREAM_ERROR + 'close' on
      // the stream, like the missing-END_STREAM refusal above; the closed stream keeps
      // unread-request auto-close (Http2Stream[kMaybeDestroy],
      // lib/server/Http2ServerStream.js _maybeAutoClose) from putting a second
      // RST(NO_ERROR) behind it.
      // The refusal is also a counted invalid frame (node's OnInvalidFrame counts every
      // NGHTTP2_ERR_HTTP_MESSAGING): first maxSessionInvalidFrames + 1 per stream, next
      // kills the session. Live node 26 (budget 3, five violations): the killing frame
      // still refuses a live stream -- RST_STREAM(PROTOCOL_ERROR) with
      // ERR_HTTP2_TOO_MANY_INVALID_FRAMES -- an unopened stream takes nothing, and
      // GOAWAY(INTERNAL_ERROR) goes out alone.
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

    // maxHeaderListPairs: per-block field count, pseudo-headers included. Over the cap:
    // same per-stream refusal as an oversized block -- RST_STREAM(ENHANCE_YOUR_CALM),
    // no handler call, session up.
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
        // RFC 9113 8.1: a HEADERS after request headers is the trailer block, which
        // closes the message and must carry END_STREAM. Node (h2spec http2/8.1):
        // RST_STREAM(PROTOCOL_ERROR), connection untouched. Counted like the refusals
        // above (budget 3: four per stream, fifth trips); the killing frame still takes
        // its RST with the too-many code as its error.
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
      // node's trailers callback delivers (trailers, flags, rawTrailers) to compat. The
      // one-argument dispatch sends the flat raw list on a private event first; the map
      // stays the public 'trailers' argument. The slice owns the pairs (the decoder
      // reuses its backing array).
      if (existing._compatDispatch !== null) {
        existing.emit(Symbol.for('h2lean.compat.rawTrailers'), fields.slice(0, fcount));
      }
      // node isolates a listener throw here (onStreamTrailers, MakeCallback): measured
      // v26.15.0, one uncaughtException, session survives, no GOAWAY.
      isolateAppCallback(() => existing.emit('trailers', trailers));
      if (end) {
        existing._endRead();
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

    // Same refusal for a limit the concurrency guard cannot express: with no advertised
    // SETTINGS_MAX_CONCURRENT_STREAMS (node's default, now ours) the guard compares against
    // the unlimited default, so a peer opening streams then withholding credit is unbounded:
    // each HEADERS costs a live stream and an unpromotable response. Refusing at accept is
    // the only place the total is still small (an existing stream has a handler holding
    // its object and its body must stay parked). REFUSED_STREAM = "not processed", so the
    // peer may retry elsewhere; connection and served streams are untouched, and credit
    // returning drains the charge. Bounded is the cost of accepting, not the total ever:
    // an app ignoring backpressure can still write into a stalled stream without limit.
    if (this._heldCost() >= this._holdLimit) {
      this.sendRst(sid, REFUSED_STREAM);
      this._rememberRefused(sid);
      this._rejectedStreams++;
      if (this._rejectedStreams >= this._maxRejectedStreams) {
        return this._fatal(PROTOCOL_ERROR, 'too many rejected streams');
      }
      return;
    }

    // Size limit re-checked every request, not just on shape entry: the app may have
    // lowered maxHeaderListSize. RFC 9113 6.5.2 makes it advisory ("a lower limit than
    // what is advertised MAY be enforced") and 7 defines ENHANCE_YOUR_CALM for excessive
    // load -- node's measured answer. Refusal is per stream (a legal request is still
    // answered; an identical oversized block is refused again, not served from the shape
    // cache), and the id joins refused history so the peer's in-flight DATA is ignored.
    if (bytes > this.localSettings.maxHeaderListSize) {
      this.sendRst(sid, ENHANCE_YOUR_CALM);
      this._rememberRefused(sid);
      this._rejectedStreams++;
      if (this._rejectedStreams >= this._maxRejectedStreams) {
        return this._fatal(PROTOCOL_ERROR, 'too many rejected streams');
      }
      return;
    }

    // maxSessionMemory: node's refusal uses the concurrency code and escalation
    // (node_http2.cc:1073-1085). h2lean checks actual held bytes here -- after decode,
    // before stream creation, the only place with no handler holding the object. A flood
    // of tiny header-only streams does not cross it: node charges sizeof(Http2Stream),
    // h2lean has none. The charge includes inbound DATA the applications have not read
    // (_unreadBytes): node's documented contract counts "inbound DATA frames retained by
    // undrained streams" toward the limit and rejects new streams while it is exceeded
    // (measured node keeps reading instead, DIVERGENCES.md 49).
    if (this._memUsed > this._memLimit) {
      // node compares the PRE-increment count (rejected_stream_count_++ > max) and sends
      // no RST on the tripping frame: max+1 refusals go out, the next ends the session.
      if (this._rejectedStreams++ > this._maxRejectedStreams) {
        return this._fatal(INTERNAL_ERROR, CALLBACK_FAILURE, 'ERR_HTTP2_ERROR', '');
      }
      this.sendRst(sid, ENHANCE_YOUR_CALM);
      this._rememberRefused(sid);
      return;
    }

    const emitStream = this.listenerCount('stream') > 0;
    const sensitive = neverNames(fields, fcount, blockFlags);
    // node's argument order; the field list is shared decode or cached, so raw is always
    // a copy. Plain 'stream' deliveries get it as the fourth argument -- flat pairs with
    // pseudo-headers, duplicates and wire order -- compat armed or not. In compat it is
    // also the stable list the lazy request builds from (decoder clears its backing
    // array), so it travels even with no emit. With no listeners, no allocation.
    const raw = this._wantRaw || emitStream ? fields.slice(0, fcount) : null;
    // Request object built here only when a reader is known: a 'stream' listener takes
    // it as the event argument, compat materializes it at first req.headers
    // (lib/server/compat.js), so a body-only handler routing on req.url pays no object
    // (#49 in OPTIMIZATION.md). A plain listener now gets the same object lazily (M1):
    // a handler that never reads a header pays no _toObject build. shareHeaders and a
    // cached shared object stay eager -- frozen shared objects are the point of that
    // option, and their identity is shared with earlier requests.
    const lazy = emitStream && shared === null && !this._share;
    const headers = shared !== null ? shared
      : this._share ? Object.freeze(this._toObject(fields, fcount, sensitive))
        : lazy ? makeLazyHeaders(raw, fcount, sensitive)
          : undefined;
    // Without the object the stack reads :method (HEAD checks in
    // lib/server/Http2ServerStream.js, compat CONNECT check), :path (req.url) and
    // content-length. With the eager object those are own-property reads; the lazy path
    // takes the one-pass scan instead, so it never triggers a build. The scan takes the
    // first copy of a repeated field like the single-value field in the object.
    let reqMethod;
    let reqPath;
    let promised;
    if (headers !== undefined && !lazy) {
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
    // One shape with the promise broken before any body octet: content-length promises
    // a body but HEADERS ends the message. Refuse at accept (where parse failures and
    // size limits go) to match node (probe P7, tools/probe-inbound-limits.js T4:
    // RST_STREAM(PROTOCOL_ERROR), app never sees the stream). Letting it reach
    // Http2ServerStream._endRead resets the stream and hands the handler a destroyed
    // one, whose answer would put a response on the wire for an already-refused request.
    if (end && promised !== undefined && +promised > 0) {
      this.sendRst(sid, PROTOCOL_ERROR);
      // The refusal frame also carried the peer's END_STREAM, so the message is over:
      // following DATA or HEADERS is 5.1's error, not an in-flight frame (node probe U2:
      // GOAWAY(STREAM_CLOSED)). Refusals above never reach here without ending the
      // message; the one that has not (U17) is the discard this absent record gives.
      this._rememberEnded(sid);
      return;
    }
    const stream = new Http2ServerStream(this, sid);
    stream._reqMethod = reqMethod;
    stream._reqPath = reqPath;
    stream._reqSensitive = sensitive;
    stream._reqFields = raw;
    if (headers !== undefined) {
      stream._requestHeaders = headers;
    }
    this._streams.set(sid, stream);
    this._liveStreams++;
    if (promised !== undefined) {
      stream._expLen = +promised;
    }
    // node reports END_STREAM while parsing the frame; safe here because readable
    // events are deferred until a reader exists, so a handler attached inside the emit
    // sees 'data' before 'end'.
    if (end) {
      stream._endRead();
    }
    // Delivery depends on listeners, not object presence: with shareHeaders the object
    // exists with no 'stream' listener, and emitting into a listenerless session would
    // drop the request the compat callback was meant to receive.
    if (emitStream) {
      // App callbacks are isolated at this boundary: a handler throw becomes an
      // uncaughtException on a plain nextTick, the batch and session survive, and
      // later streams' handlers still run (DIVERGENCES #50). _dispatchFrame's catch
      // therefore only ever sees codec/validation throws. The arity-shaped variant
      // avoids a per-request closure (OPTIMIZATION.md item 103).
      isolateEmit4(this, 'stream', stream, headers, this._hdrFlags, raw);
    } else if (this._onStreamCompat !== null) {
      isolateCall1(this, this._onStreamCompat, stream);
    }
  }


  // DATA on a stream whose message the peer already ended: nghttp2_session.c:5325
  // names it "DATA: stream in half-closed(remote)" and terminates the connection
  // with STREAM_CLOSED; node's JS error is NghttpError(-505) ERR_HTTP2_ERROR
  // "Protocol error" on stream and session, with an internal rstCode 2. Any answer
  // or refusal staged for this stream in the same read batch is discarded, as nghttp2
  // does when it tears the session down before those frames leave.
  _fatalDataAfterEos(sid) {
    const live = this._streams.get(sid);
    const stream = live !== undefined ? live
      : (this._lastClosedStream !== null && this._lastClosedStream.id === sid
        ? this._lastClosedStream : undefined);
    const err = nghttpError(-505, 'Protocol error');
    if (stream !== undefined) {
      if (stream._destroyed) {
        // A local end() in the same batch can close both halves before the fatal
        // DATA arrives; the application still owes node's error and reset code.
        // The close delivery is still queued in that batch: node's stream gets its
        // error from the session destroy, between the readable EOF and the close
        // that destroy delivers (measured node v26.15.0: end, error, close, then
        // session.error). The queued delivery carries the error at that position;
        // the fallback tick only fires when the delivery cannot report an error.
        stream.rstCode = INTERNAL_ERROR;
        if (stream._closeDelivered) {
          stream._tick(() => stream.emit('error', err));
        } else {
          stream._fatalError = err;
          stream._tick(emitLateFatalNT, stream);
        }
      } else {
        stream._destroy(INTERNAL_ERROR, false, err, true);
      }
    }
    this._purgeQueued(new Set([sid]));
    this._fatal(STREAM_CLOSED, 'Protocol error', 'ERR_HTTP2_ERROR',
      'DATA: stream in half-closed(remote)', -505);
  }
  // Checks and accounting before a DATA payload is handed over, split from _onDataFrame:
  // a straddling payload arrives in as many pieces as reads but is ONE frame, so window,
  // content-length and length are decided once before the first piece reaches the app.
  // Returns the stream, or undefined when not delivered (discard or fatal). _flags is
  // part of the shared _accountData(sid, len, flags) signature: the client needs it for
  // its zero-length-frame invalid-frame check, the server does not.
  _accountData(sid, l, _flags) {
    const stream = this._streams.get(sid);
    if (stream === undefined) {
      // A refused/reset stream can still have data in flight -- the peer sent before our
      // RST arrived. Ignore the bytes but credit the connection window, or enough
      // refused uploads slowly deadlock the session.
      if (this._isGone(sid)) {
        this._connRecvUsed += l;
        return undefined;
      }
      // RFC 9113 5.1/8.2: DATA after the peer's END_STREAM names a stream with nothing
      // left to receive. h2lean ends the connection with STREAM_CLOSED -- 5.1's "MAY ...
      // treat ... as a connection error", what h2spec waits for (a discard is legal by
      // the letter but times out the tool); this is the just-closed id, not the skip
      // branch's never-opened id. node agrees (GOAWAY(STREAM_CLOSED), "DATA: stream in
      // half-closed(remote)"). h2spec 2.6.0 quotes RFC 7540's "MUST treat that as a
      // connection error of type STREAM_CLOSED"; 9113 5.1 made it "MAY", both stacks
      // answer the same. The failing arm is the other shape (after our answer), discarded
      // below -- not to be "fixed" here (AGENTS.md 10).
      if (sid <= this._maxGoneSid && this._ended.has(sid)) {
        this._fatalDataAfterEos(sid);
        return undefined;
      }
      // Neither refused, reset nor finished: an 'idle' id (5.1), where DATA is allowed
      // only in open/half-closed(local). Node (probes U5, U13, U14): GOAWAY(PROTOCOL_ERROR),
      // including sid 0 and even ids a client may not open. Even ids this side pushed are
      // reserved-local: late DATA for a closed one is 5.1's discard, not idle; only even
      // ids above the highest push id are truly unknown.
      if (sid === 0 || ((sid & 1) === 0 && sid > this._nextPushSid - 2)
        || ((sid & 1) !== 0 && sid > this._maxInboundSid)) {
        this._fatal(PROTOCOL_ERROR, 'DATA on a stream in the idle state');
        return undefined;
      }
      // Id at or below the highest opened that this side never saw: a peer may skip ids,
      // and 5.1's discard is node's answer (probes U18, U20). Also the answer after our
      // own answer closed the stream: 5.1 allows it ("An endpoint MUST minimally process
      // and then discard any frames it receives in this state"), node is silent (probe U1,
      // frames in separate reads: ACK ANSWERED), and h2spec's 'closed' arms fail on both.
      // Silence is the RFC's answer, not a bug -- do not end the connection (AGENTS.md 10).
      this._connRecvUsed += l;
      return undefined;
    }
    if (stream._state.remoteClose === 1) {
      // Same rule while the stream is still in the table (server has not answered):
      // node (U10, U11, both batchings) ends the connection. RFC 9113 6.1 reads DATA
      // outside open/half-closed(local) as a stream STREAM_CLOSED and h2spec accepts
      // reset, GOAWAY or close, but node makes no present/closed distinction and answers
      // the connection error on BOTH stacks, so h2lean keeps it (the stream error
      // regressed the tool's DATA echo). Node's deviation, kept by parity; 5.1's
      // closed-state read is discretionary ("MAY ... treat ... as a connection error").
      // The arms failing on both are frames after the answer, discarded above, not this.
      this._fatalDataAfterEos(sid);
      return undefined;
    }
    if (l > this.state.localWindowSize) {
      this._fatal(FLOW_CONTROL_ERROR, 'connection flow control window exceeded');
      return undefined;
    }
    // Per-stream half: nghttp2 counts bytes RECEIVED against the window as frames arrive,
    // credit back only through WINDOW_UPDATE (node sets NO_AUTO_WINDOW_UPDATE). An overrun
    // kills the connection with empty GOAWAY(FLOW_CONTROL_ERROR) and ERR_HTTP2_ERROR
    // "Protocol error" on session and stream, reading or not: live node flowing window 18
    // (two 18-byte chunks delivered, GOAWAY last stream 13 on third) and paused window 36
    // (no data, GOAWAY on third). No RST_STREAM: the GOAWAY is the only wire frame.
    if (l > stream._state.localWindowSize) {
      this._fatal(FLOW_CONTROL_ERROR, 'Protocol error', 'ERR_HTTP2_ERROR', '', -505);
      stream._tick(() => stream.emit('error', nghttpError(-505, 'Protocol error')));
      return undefined;
    }
    // RFC 9113 8.2: content-length is a promise the body may not pass. Node
    // (h2spec http2/8.1.2.6): the crossing frame ends the CONNECTION with
    // GOAWAY(INTERNAL_ERROR), an overflow being a messaging-layer failure; too few
    // octets are caught later in Http2ServerStream._endRead as a stream error. Both
    // compare body octets, padding excluded -- `l` here.
    if (stream._expLen >= 0 && stream._bodyLen + l > stream._expLen) {
      // Same refuse-time rule as _streamError: nghttp2 discards the stream's queued
      // answer (probes N1, N2, P8 -- an open-time handler stages HEADERS in this batch),
      // so only the GOAWAY reaches the peer. Purging just this stream keeps others intact.
      this._purgeQueued(new Set([stream.id]));
      // nghttp2_http.c:537-548 fails the stream before the session: node reports the stream
      // error before the stream close and the session error its terminate delivers at
      // SendPendingData (measured node v26.15.0: stream.error, stream.close, session.error).
      // The stream error is queued before _fatal so the tick drain keeps that order; the
      // stream close comes from the silent destroy inside _fatal, the session error from the
      // deferred emit there.
      stream._tick(() => stream.emit('error', nghttpError(-505, 'Protocol error')));
      this._fatal(INTERNAL_ERROR, 'Protocol error', 'ERR_HTTP2_ERROR', '', -505);
      return undefined;
    }
    stream._bodyLen += l;
    this.state.localWindowSize -= l;
    this.state.effectiveRecvDataLength += l;
    stream._state.localWindowSize -= l;
    return stream;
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
      // RFC 9113 5.1/6.9: an id above the highest opened is idle, and WINDOW_UPDATE is
      // allowed only in open/half-closed(local) (node, h2spec http2/5.1 and 6.9:
      // GOAWAY(PROTOCOL_ERROR)). At or below, the credit note is late for an
      // answered/refused/reset stream and is dropped, as node does. Even push ids compare
      // against the highest push id, not the inbound line.
      if (sid > ((sid & 1) !== 0 ? this._maxInboundSid : this._nextPushSid - 2)) {
        this._fatal(PROTOCOL_ERROR, 'WINDOW_UPDATE on an idle stream');
      }
      return;
    }
    const next = stream._sendWin + inc;
    if (next > 0x7fffffff) {
      // RFC 9113 6.9.1: send-window overflow is a connection error, per-stream as for
      // the connection (nghttp2). Live node v26.12.1: GOAWAY(FLOW_CONTROL_ERROR) with
      // lastStreamID naming the stream, no RST_STREAM, ERR_HTTP2_ERROR on stream and
      // session; a stream reset would leave the connection alive for a broken peer.
      this._fatal(FLOW_CONTROL_ERROR, 'Flow control error', 'ERR_HTTP2_ERROR', '', -524);
      return;
    }
    stream._sendWin = next;
    if (stream._queued !== null) {
      // CVE-2019-9511: the octets are credited above; the WAKE is paced (shared base).
      this._creditWake(stream, inc);
    }
    if (this._outLen >= 32 * 1024) {
      this._flush();
    }
  }

  // This connection's cost in answers it cannot send. Two terms: the flood to bound is
  // many small stalled responses, and charging only payloads lets 10 MB stand for
  // hundreds of thousands of live stream records (charge comment above for measurement).
  _heldCost() {
    return this._heldBytes
      + (this._blocked === null ? 0 : this._blocked.size * STREAM_HOLD_CHARGE);
  }

  // Bytes the session actually holds, read on demand instead of a counter: no calibration
  // to sync when a buffer grows or goes to the socket; each term is its own byteLength.
  // Socket-read views not counted (session does not own that memory, AGENTS.md §5); a
  // queued stage belongs to the socket queue, bounded by the session's out-batch cap; the
  // decoder's process-level Huffman scratch is not connection memory, so not counted either.
  get _memUsed() {
    return this._fragHdr.byteLength
      + this._hdrPrefix.byteLength
      + (this._fragCtrl === null ? 0 : this._fragCtrl.byteLength)
      + (this._stage === null ? 0 : this._stage.byteLength)
      + (this._hdr === null ? 0 : this._hdr.byteLength)
      + this._heldBytes
      + this._unreadBytes;
  }

  // Only stalled streams are worth revisiting: scanning every stream per connection
  // WINDOW_UPDATE is quadratic under a large response (#19 in OPTIMIZATION.md).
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

  // Role hook for the shared CVE-2019-9511 guard: only a stream with a parked answer
  // is worth waking. _release() assumes _queued; a stream dropped while its small
  // credit was pending must not be revisited.
  _liveWake(stream) {
    return stream._queued !== null && this._streams.get(stream.id) === stream;
  }
  _wakeSmallTail(stream) {
    return stream._heldLen <= Math.max(1, this.remoteSettings.maxFrameSize >> 1);
  }
  _wakeByCredit(stream) {
    this._release(stream);
  }

  _release(stream) {
    const q = stream._queued;
    stream._wakeDebt = 0;
    const max = this.remoteSettings.maxFrameSize;
    while (q.length > 0) {
      const buf = q[0];
      let sent = 0;
      while (sent < buf.length) {
        const room = Math.min(this._connSendWin, stream._sendWin, max,
          this._maxOutBatch - this._outLen - HEADER_LEN);
        if (room <= 0) {
          // Keep the unsent remainder where the next release finds it: credit stall
          // -> WINDOW_UPDATE, full queue -> write callback.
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
        // DATA released via WINDOW_UPDATE counts as progress for the idle guard,
        // like sendData()'s DATA.
        this._dataSentBytes += take;
        // the byte is no longer held once the frame is on its way to the socket
        this._heldBytes -= take;
        stream._heldLen -= take;
        sent += take;
      }
      q.shift();
    }
    stream._queued = null;
    stream._heldLen = 0;
    // Credit stall that set needDrain is over; clearing the bit the deferred length
    // reset reads keeps one drain per stall.
    stream._needDrain = false;
    if (stream._writableState !== undefined) {
      stream._writableState.needDrain = false;
    }
    this._blocked.delete(stream);
    this.state.outboundQueueSize = this._blocked.size;
    // A stashed trailer block belongs after the body it follows and carries the
    // END_STREAM the body could not send (RFC 9113 6.1: trailing HEADERS precedes close;
    // node: HEADERS/EH DATA HEADERS/ES/EH). Zero-length stash marks an empty map: no
    // HEADERS, END_STREAM on empty DATA (lib/server/Http2ServerStream.js sendTrailers).
    if (stream._pendingTrailers !== null) {
      const trailers = stream._pendingTrailers;
      stream._pendingTrailers = null;
      if (trailers.length === 0) {
        this._frame(DATA, F_END_STREAM, stream.id, null);
      } else if (this._writeBlockAt(stream.id, trailers, { trailer: true },
        HEADERS, true, undefined, true)) {
        // Bound checked when framed, not when stashed: nghttp2 compares the estimate at
        // prep time (v26.12.1, 200 000-octet body before 64 KiB trailer: frameError(1,
        // 6, sid), rstCode 6, session close -- the unstashed transcript).
        stream._blockRefused = true;
      }
      stream._endLocalSide();
    }
    // Writable side accepted bytes again: res.on('drain') resumes writing after
    // write() returned false.
    stream._tick(emitDrainNT, stream);
    if (stream._endQueued) {
      stream._endLocalSide();
    }
    if (this._outLen >= 32 * 1024) {
      this._flush();
    }
  }

  _onRst(sid, code) {
    // Budget charged per frame received, before anything else and whether or not the
    // stream is known: the limited rate is the peer's work, not one stream's.
    if (!this._chargeRst()) {
      return;
    }

    if (sid === 0) {
      // RFC 9113 6.4: RST_STREAM always applies to a stream; 0 is invalid. Node
      // (h2spec http2/6.4): GOAWAY(PROTOCOL_ERROR), not a reset of nothing.
      this._fatal(PROTOCOL_ERROR, 'RST_STREAM with stream id 0');
      return;
    }
    const stream = this._streams.get(sid);
    if (stream === undefined) {
      // As for WINDOW_UPDATE: an idle id, and 6.4 allows RST only in
      // open/half-closed(local) (node, h2spec http2/5.1 and 6.4: GOAWAY(PROTOCOL_ERROR));
      // a reset for an answered/refused stream is a late frame and is dropped. Even push
      // ids compare against the highest push id, not the inbound line.
      if (sid > ((sid & 1) !== 0 ? this._maxInboundSid : this._nextPushSid - 2)) {
        this._fatal(PROTOCOL_ERROR, 'RST_STREAM on an idle stream');
        return;
      }
      // Below the line the reset lands even with nothing left to reset: the peer closing
      // the stream, and its in-flight frames are 5.1's discard (U12, U19).
      this._rememberKilled(sid);
      return;
    }
    // A peer's RST closes the stream before the send loop runs, so nghttp2 drops whatever
    // this stream queued in the read batch: HEADERS and DATA staged while the request was
    // being handled never reach the wire (measured with 30 x 1 KiB echoed in the one write
    // that carried the RST -- node emitted no stream frames, h2lean emitted HEADERS + 30 KiB).
    // An unanswered peer can otherwise make the server echo its whole upload after it has
    // walked away: the amplification this carve prevents.
    // Our own reset purges in _destroy (sendRst=true); the peer's path passes false, so it
    // has to carve the batch here. Only this stream's frames go: _purgeQueued walks the
    // contiguous staging buffer and re-slices committed chunks, leaving peers untouched.
    this._purgeQueued(new Set([sid]));
    // Peer's RST closes both halves, same teardown as our reset: 'aborted' depends on
    // whether the response was open (lib/server/Http2ServerStream.js _destroy). The error
    // is the code's own name; codes 0 and 8 are not errors.
    stream._destroy(code, false, streamErrorOf(code), false, true);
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
    // node isolates a listener throw here (onGoawayData, MakeCallback): measured v26.15.0,
    // one uncaughtException, session survives, no GOAWAY, teardown still runs.
    isolateAppCallback(() => {
      this.emit('goaway', this._goawayCode, this._goawayLastStreamID, debug);
    });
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
  // RFC 9113 5.2.2/6.9: flow control lets one unread stream not block the connection,
  // and WINDOW_UPDATE is the only way back. Credit returns when the app takes bytes,
  // not when they land: an unread body costs the sender, not our heap. The connection
  // window is separate so credit returns even for a stream destroyed unread (_abandon()).
  _consume(stream, n) {
    stream._recvUsed -= n; // connection share, released below
    this._connRecvUsed += n;
    // Peer's stream window grows only on our grant. nghttp2 grants in half-window steps,
    // one queued update per stream (flag clears when sent, here _endBatch/_flush), so a
    // burst overruns after the first grant, not each frame: live node, window 18 -> two
    // 18-byte chunks, window 36 -> three.
    stream._unannounced += n;
    if (!stream._wuQueued) {
      const owed = stream._streamInitialWindow - stream._state.localWindowSize;
      const inc = Math.min(stream._unannounced, owed);
      if (inc >= (stream._streamInitialWindow >> 1)) {
        stream._unannounced -= inc;
        stream._state.localWindowSize += inc;
        stream._wuQueued = true;
        // In a batch _endBatch clears the flag after flush; between batches _windowUpdate
        // flushes itself, so clear here or the stream can never be granted again (a
        // timer reader stalls the sender permanently).
        if (this._inBatch) {
          this._wuStreams.push(stream);
        } else {
          stream._wuQueued = false;
        }
        this._windowUpdate(stream.id, inc);
      }
    }
    // A reader showing up between batches (timer, await) must unblock the sender itself:
    // no _endBatch this turn.
    if (!this._inBatch) {
      this._creditConnection();
    }
  }

  // The connection-level half of the credit, coalesced into one frame.
  _creditConnection() {
    // Not every consumed octet earns a frame: WINDOW_UPDATE signals space, not an
    // accounting entry, and nghttp2 lets the connection window run down first. On
    // h2spec http2/6.1 (four octets discarded on a closed stream) our per-batch flush
    // put WINDOW_UPDATE(sid 0) before the awaited frame; node sent nothing. Live 640 KiB
    // upload (tools/probe-conn-credit.js): node releases in 32768-octet steps -- half
    // the 65535 advertised -- and this threshold gives h2lean the same cadence and
    // throughput. The step follows the effective window, not per-stream SETTINGS
    // (option 1048576: node grants 524288 at a time after the start increase). A peer
    // still sending is credited before it runs out, so the anti-deadlock rule holds;
    // below the threshold the bytes stay owed to the next batch.
    if (this._connRecvUsed < this.state.effectiveLocalWindowSize >> 1) {
      return;
    }
    const inc = this._connRecvUsed;
    this._connRecvUsed = 0;
    this.state.localWindowSize += inc;
    this._windowUpdate(0, inc);
  }

  // Bytes never read: the stream window no longer matters, but the connection's share
  // must return or the session deadlocks.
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
    // Batch WINDOW_UPDATEs are on the wire now: node clears a stream's queued flag when
    // sent, allowing more credit; leftover consumed bytes stay in _unannounced until
    // the app takes more data -- nothing is granted to a reader that stopped.
    for (const stream of this._wuStreams) {
      stream._wuQueued = false;
    }
    this._wuStreams.length = 0;
    if (this._closing && this._liveStreams === 0) {
      // Same finish as stream teardown, not raw socket.end(): the flush only HANDS the
      // batch to the socket (_frozenLen covers it until the callback), so ending here
      // put the FIN ahead of an in-flight response and the peer never saw HEADERS
      // (live node, upstream capture-rejection shape). _maybeFinishClose waits for
      // _outLen/_frozenLen/_stageLen to clear.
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


  // Budget trip on live node 26 (budget 3): GOAWAY INTERNAL_ERROR with EMPTY debug and
  // the highest id reached; session error is node's custom_recv_error_code_ --
  // ERR_HTTP2_TOO_MANY_INVALID_FRAMES, not ERR_HTTP2_SESSION_ERROR of an ordinary fatal.
  _fatalTooMany() {
    this._fatal(INTERNAL_ERROR, TOO_MANY_INVALID_FRAMES,
      'ERR_HTTP2_TOO_MANY_INVALID_FRAMES', '');
  }

  // The PING/SETTINGS flood guard (shared _ackFlooded). Same wire and error shape as node:
  // GOAWAY(INTERNAL_ERROR) with empty debug, ERR_HTTP2_ERROR with nghttp2's -904 errno.
  _fatalAckFlood() {
    this._discardFloodOutput();
    return this._fatal(INTERNAL_ERROR, ACK_FLOOD_MSG, 'ERR_HTTP2_ERROR', '', NGHTTP2_ERR_FLOODED);
  }

  // Glitch bucket (shared _chargeGlitch): node's wire is GOAWAY(ENHANCE_YOUR_CALM) with no
  // debug data; the session error is ERR_HTTP2_ERROR "Protocol error" with nghttp2's -505.
  _fatalGlitch() {
    return this._fatal(ENHANCE_YOUR_CALM, 'Protocol error', 'ERR_HTTP2_ERROR', '', -505);
  }

  // `err` carries node's already-built stream error for the cases where the message
  // is not derived from the reset code (a short request body names the code, but
  // through node's generic ERR_HTTP2_STREAM_ERROR template). Passing it to _destroy
  // also puts 'error' ahead of 'close', as node's closeStream does.
  _streamError(stream, code, msg, errCode, err) {
    // nghttp2 discards a refused stream's queued outbound state: the peer sees only the
    // reset, never an answer staged in the same batch (tools/probe-inbound-limits.js
    // M1/M1b/N1/N2/P6/P8, three runs each, no variation). Bare sendRst sites above run
    // before a stream exists; _streamError is the only refuse-time point with an answer.
    this._purgeQueued(new Set([stream.id]));
    this.sendRst(stream.id, code);
    this._flush();
    // The caller emits the specific refusal error below; don't let _destroy synthesize
    // a second one from the code.
    stream._destroy(code, false, err, true);
    // No 'frameError' here: node's onFrameError is the SEND path ("Called by the native
    // layer when an error has occurred sending a frame. This should be exceedingly rare.",
    // core.js:675), emitting (type, code, id). An inbound refusal is not that: live node
    // 26 emitted none on stream or session for a trailer with a pseudo-header, a trailer
    // without END_STREAM, a send-window overflow, a connection-specific field or an
    // unknown pseudo-header (all five). This used to emit one with id/code swapped and
    // DATA hardcoded; outbound sites (_refuseSend, the PUSH_PROMISE bound) match node's event.
    if (err === undefined) {
      stream._tick(() => stream.emit('error',
        errorOf(errCode !== undefined ? errCode : 'ERR_HTTP2_STREAM_ERROR', msg)));
    }
  }

  // Returns false like the client's _fatal so the shared inbound path can do
  // `return this._fatal(...)` on both halves; _processBlock and socket handlers discard it.
  _fatal(code, msg, errCode, debugData, ngerrno) {
    if (!this._open) {
      return false;
    }
    // last-stream id is the retry boundary's far side: a stream whose HEADERS was
    // accepted but block refused was reached, and node names it (_reachedSid). Naming
    // only streams with objects would tell the peer to retry an already-acted request.
    const reached = this._maxInboundSid > this._reachedSid ? this._maxInboundSid : this._reachedSid;
    // debugData: the invalid-frame budget trip carries none on the wire (node:
    // GOAWAY(INTERNAL_ERROR), empty debug); the app error still has node's message.
    const tail = debugData !== undefined ? debugData : msg;
    if (this._writing) {
      // A batch is on the socket: staging the GOAWAY behind it loses it -- _writePending
      // drops the queue once _open goes false, and destroy() sets that before the write
      // completes (measured on the budget trip: the killing RST_STREAM in flight, no
      // GOAWAY). Writes keep order, so GOAWAY goes straight to the socket, landing after
      // the batch; earlier staged bytes are still dropped by _writePending.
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
    // node's closeSession hands the streams their errors first and reports the session error
    // from finishSessionClose afterwards (closeSession -> stream.destroy(error), then
    // handle.ondone = finishSessionClose -> emitClose): stream 'error'/'close' precede session
    // 'error'. The destroy() teardown path defers the same way below; _fatal used to report
    // synchronously, ahead of the stream events the two fatal sites schedule for the same
    // stream (measured node v26.15.0: stream.error, stream.close, session.error).
    if (this.listenerCount('error') > 0) {
      this._tick(() => this.emit('error', err));
    }
    return false;
  }

  // Takes the stream object, not the id: caller holds it and Map.delete reports presence.
  // `killed` distinguishes a reset (ours or peer's) from the end of the message.
  _dropStream(stream, killed) {
    if (!this._streams.delete(stream.id)) {
      return;
    }
    this._liveStreams--;
    // _memUsed reads the buffers: parked bytes leave with the stream object, so a drained
    // connection can open streams again. Inbound bytes the app never got still owe the
    // connection window.
    this._abandon(stream);
    if (killed) {
      // remember the id: DATA the peer already put on the wire will turn up next
      this._rememberKilled(stream.id);
    } else {
      // The shorter memory by design: both halves closed on their own terms, so remoteClose
      // came from the peer's END_STREAM (only setter besides a reset, which took the path
      // above). A frame for that id is RFC 9113 5.1's error until this batch ends.
      this._rememberEnded(stream.id);
      this._lastClosedStream = stream;
    }
    // a stalled stream that gets reset must not be kept alive by the blocked set
    if (this._blocked !== null) {
      this._blocked.delete(stream);
    }
    // Its held bytes leave too, or the session keeps paying for a gone queue and refuses
    // requests it could serve.
    if (stream._queued !== null) {
      for (const b of stream._queued) {
        this._heldBytes -= b.length;
      }
      stream._queued = null;
      stream._heldLen = 0;
    }
    // a closing session whose last stream has gone has nothing left to carry
    if (this._closing) {
      this._maybeFinishClose();
    }
  }

  // Three memories below hold ids a peer may still have frames in flight for. Only
  // membership is asked, so each is a Set, and _maxGoneSid skips all before the first hash.

  // Request refused before a stream was created: remember the id so in-flight DATA is
  // RFC 9113 5.1's discard, not an idle-stream error.
  _rememberRefused(sid) {
    this._refused.add(sid);
    if (sid > this._maxGoneSid) {
      this._maxGoneSid = sid;
    }
    if (this._refused.size > MAX_REFUSED_HISTORY) {
      this._refused.delete(this._refused.values().next().value);
    }
  }

  // Stream that ended on its own terms this batch: a frame for it is 5.1's error until
  // the next read clears it.
  _rememberEnded(sid) {
    if (this._ended.size < MAX_DROPPED_HISTORY) {
      this._ended.add(sid);
      if (sid > this._maxGoneSid) {
        this._maxGoneSid = sid;
      }
    }
  }

  // Recently finished ids: a mid-upload peer's DATA for them is ignored, not an error.
  _isGone(sid) {
    if (sid > this._maxGoneSid) {
      return false;
    }
    return this._refused.has(sid) ||
           (this._dropped !== null && this._dropped.has(sid));
  }

  // Reset-ended id, from _dropStream (still in table) or _onRst (not): for an already
  // finished stream the reset is the peer telling us to stop, so its in-flight frames are
  // RFC 9113 5.4's discard, not the "after END_STREAM" error. node answers nothing for
  // HEADERS|END_STREAM, RST_STREAM, DATA (probe U12).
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
    // node bails on both flags: a destroyed session cannot be closed; close() cannot undo destroy.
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

  // node's [kMaybeDestroy]() plus nghttp2's graceful close: the session is let go with
  // nothing left to carry, not while streams or bytes remain. Checked when close() is asked
  // and when the last stream goes -- close usually hands its GOAWAY over and finds
  // _frozenLen covering it, and a live-stream close must finish via stream teardown, not
  // sit in server.sessions with the listener waiting.
  _maybeFinishClose() {
    if (!this.closed || this.destroyed) {
      return;
    }
    // _stageLen counts bytes staged but not committed (_outLen sees them only in
    // _writePending). Without it a response staged in the same turn as close() -- handler
    // answers then server.close() -- was dropped, FIN ahead of flush, no HEADERS on wire
    // (live node, upstream capture-rejection shape). With no streams, only bytes stand
    // between close and completion: node's ongracefulclosecomplete is our write callback.
    // One-shot, from a deferred predicate, so ordinary writes never look at the close.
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

  // node's async-listener rejection routing with captureRejections
  // (internal/http2/core.js:1668): a 'stream' listener's rejection destroys that
  // stream, every other event's the session.
  [EventEmitter.captureRejectionSymbol](err, event, ...args) {
    if (event === 'stream') {
      args[0].destroy(err);
    } else {
      this.destroy(err);
    }
  }

  // node's destroy(error = NGHTTP2_NO_ERROR, code): an Error first is what the app gets,
  // the second is the wire code -- a peer's GOAWAY does
  // destroy(new ERR_HTTP2_SESSION_ERROR(code), NO_ERROR): app told why, peer told goodbye
  // with NO_ERROR because this side did not fail. A number is the numeric form
  // (core.js:1631-1635: non-zero becomes ERR_HTTP2_SESSION_ERROR for the app).
  // Internal handlers and _fatal pass `silent` to keep their own report or silence.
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
    // node's closeSession (internal/http2/core.js:1256-1267 on v26.15.0) calls setTimeout(0)
    // BEFORE setting SESSION_FLAGS_DESTROYED, so setStreamTimeout's guard no longer swallows
    // the clear and session.timeout reads 0 at 'close'. On v22.24.0/v24.24.0 the flag is set
    // first and it reads 30000; h2lean follows the reference binary.
    this.setTimeout(0);
    this.destroyed = true;
    // node hands the code to nghttp2 on destroy, so the peer gets a GOAWAY with it: node 26
    // destroying an open session leaves GOAWAY(NO_ERROR) on the wire, no local 'goaway'.
    // Written before _open goes false (_writePending drops queued frames after that), even
    // when a peer GOAWAY already arrived -- node answers one goodbye with one -- and only
    // skipped when this side sent one (_fatal, close). A batch already on the socket is the
    // _fatal case: staging behind it loses the GOAWAY when the queue is purged below, so
    // write it straight to the socket, where it lands after the in-flight bytes (measured:
    // sync destroy in the stream handler, node leaves HEADERS + 4 DATA + GOAWAY(last=1, 0)).
    if (this._open && !this._goawaySent) {
      if (this._writing) {
        const buf = Buffer.allocUnsafe(HEADER_LEN + 8);
        writeHeader(buf, 0, 8, GOAWAY, 0, 0);
        buf.writeUInt32BE(this._maxInboundSid >>> 0, HEADER_LEN);
        buf.writeUInt32BE(code, HEADER_LEN + 4);
        this._socket.write(buf);
        this._goawaySent = true;
      } else {
        this.sendGoaway(this._maxInboundSid, code);
        this._flush();
      }
    }
    this._open = false;
    // `closed` NOT touched: node's closeSession only sets destroyed, so closed still says
    // whether close() was asked (after a peer GOAWAY with code: closed:false destroyed:true).
    // _fatal reports its own error on session and stream, so its silent destroy must not let
    // the stream synthesize a second one from the code. Http2ServerStream._destroy reads the
    // flag while attached; the loop below tells every open stream.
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
    this._clearWakeTimer();
    // node's closeSession clears 'timeout' listeners on teardown; the public property was
    // cleared by setTimeout(0) above, ahead of the destroyed flag so the guard didn't suppress it.
    this.removeAllListeners('timeout');
    // A ping whose pong cannot arrive still owes its callback: node cancels outstanding
    // ones with ERR_HTTP2_PING_CANCEL off the sync path (unfired in destroy()/nextTick,
    // fired by setImmediate).
    if (this._pingQ.length > 0) {
      const pending = this._pingQ;
      this._pingQ = [];
      setImmediate(() => {
        for (const entry of pending) {
          entry.cb(pingCancelled());
        }
      });
    }
    // A settings submit whose ACK cannot arrive still owes its callback: node cancels with
    // ERR_HTTP2_SETTINGS_CANCEL off the sync path, same shape as the ping cancellation above.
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
    // node's teardown (internal/http2/core.js finishSessionClose): end the socket first,
    // destroy waits for the write flush so the GOAWAY reaches the peer and the connection
    // ends with FIN, not reset. Destroying outright threw the GOAWAY away and reset whenever
    // the write had not reached the OS: under load h2spec http2/7 read "connection reset by
    // peer" where node's "connection closed" passes (bench/micro/probe-goaway-ping.js).
    const socket = this._socket;
    if (socket.destroyed) {
      socket.destroy();
    } else if (this.closed) {
      // node's finishSessionClose ends and resumes the socket of a gracefully closing
      // session, waits for the peer, 'close' at socket close; only an open-session destroy
      // destroys it outright.
      socket.resume();
      socket.end();
    } else {
      socket.end(() => {
        setImmediate(() => socket.destroy());
      });
      // Bound: a peer that stopped reading holds the flush and FIN forever, keeping the
      // socket on the heap. The timer is unref'd -- must not keep the process alive -- and
      // cleared when the socket goes.
      const grace = setTimeout(() => socket.destroy(), SOCKET_CLOSE_GRACE);
      if (typeof grace.unref === 'function') {
        grace.unref();
      }
      socket.once('close', () => clearTimeout(grace));
    }
    // node's closeSession hands streams their error first, session gets it in finishSessionClose
    // afterwards: stream 'error', stream 'close', session 'error', session 'close'.
    if (appError !== undefined) {
      this._tick(() => this.emit('error', appError));
    }
  }

  // Session 'close', exactly once. node emits it when the SOCKET closes
  // (internal/http2/core.js finishSessionClose: socket.on('close', () =>
  // emitClose(session, error))) and the server's 'close' precedes it (net.Server's socket
  // handler registered first). Moving it here is not optional: the socket-only end-then-
  // destroy made session 'close' come out of destroy() on a nextTick, OVERTAKING the
  // server's -- nine traces went red (simple, post, reset, clientReset, goaway, trailers,
  // eof, eof-wait, eof-body); all twelve agree again once 'close' moved with it.
  _emitSessionClose() {
    if (this._closeEmitted) {
      return;
    }
    this._closeEmitted = true;
    // node's cleanupSession unbinds the proxy at session close; a saved proxy must refuse
    // use from here, even if socket 'close' comes later.
    this._socketUnbound = true;
    this._proxySocket = undefined;
    this._tick(emitCloseNT, this);
  }

  _onSocketError(err) {
    // node ignores ECONNRESET after a GOAWAY was received: "there's nothing we can do and
    // the other side is fully within its rights to do so" (socketOnError, internal/http2/core).
    // Telling the app turned a hang-up into an error node reports nothing for (destroy scenario:
    // peer destroys itself, reset right behind its GOAWAY).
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
    // Restore the handle's original onread before the socket goes: the slab stays installed
    // on the dying handle, useUserBuffer(null) crashes native.
    if (this._detachRead !== undefined) {
      this._detachRead();
      this._detachRead = undefined;
    }
    // node cleanupSession unbinds the socket from the proxy: a saved Proxy refuses further
    // use with ERR_HTTP2_SOCKET_UNBOUND. Keep the real socket for teardown; mark the proxy
    // unbound separately.
    this._socketUnbound = true;
    // release the ownership mark (node cleanupSession clears socket[kBoundSession])
    this._socket[kBoundSession] = undefined;
    // node cleanupSession also nulls the socket proxy so session.socket reads gone after close
    this._proxySocket = undefined;
    this._open = false;
    // node's socketOnClose (internal/http2/core.js:3653) sweeps live and pending streams
    // with NGHTTP2_CANCEL before closeSession destroys with NO_ERROR; closeStream records
    // the code at entry so rstCode stays 8. Same here; the socket is gone and _destroy skips
    // sendRst once _open is false.
    for (const stream of [...this._streams.values()]) {
      stream.close(CANCEL);
    }
    if (!this.destroyed) {
      this.destroy(NO_ERROR);
    }
    this._emitSessionClose();
  }

  // Idle timeout with node's setTimeout semantics: it counts silence, so every read batch
  // refreshes the handle. Delays above 1 s use lib/fast-timer.js -- one 499 ms libuv
  // handle per process, refresh() an array write, not a uv_timer_reset -- at the cost of
  // +/- 500 ms accuracy. Shorter delays keep a native handle (600 ms stays precise).
  _clearIdleTimer() {
    idleClearTimeout(this._idleTimer);
  }
  // Session passed as the timer argument both native and fast paths forward: nothing
  // allocated per connection.
  _armIdleTimer(ms) {
    return idleSetTimeout(onIdleTimeout, ms, this);
  }

  _touchIdleTimer() {
    if (this._idleTimer !== null) {
      this._idleTimer.refresh();
    }
  }

  _localWindowTail(size) {
    // nghttp2 treats this as the connection receive window: a raise is granted with one
    // WINDOW_UPDATE(0, size - live) and moves the live window; a decrease moves only the
    // advertised stream window (nghttp2 never reclaims connection credit). v26.14.0: 2^20
    // sends WU(0,983041), eff/live 1048576/1048576; 20 leaves live 65535, reports 20/65535.
    // Overwriting live on a raise made the release step 524288, unreachable against the
    // peer's 65535 (timeout); on a decrease it killed the next DATA with FLOW_CONTROL_ERROR.
    if (size > this.state.localWindowSize) {
      this._windowUpdate(0, size - this.state.localWindowSize);
      this.state.localWindowSize = size;
    }
    this.state.effectiveLocalWindowSize = size;
  }

  // node's setNextStreamID (core.js:1441-1452) moves the handle's next id, also the id
  // nghttp2 reserves for the next PUSH_PROMISE. h2lean's _nextPushSid must move too; the
  // state field is the read-only view of the handle value.
  _setNextStreamIdTail(id) {
    this.state.nextStreamID = id;
    this._nextPushSid = id;
  }

  // node's session.settings() returns undefined (live node 26), not even the session for
  // chaining; current values are on session.localSettings on both stacks. The callback fires
  // on the peer's ACK, not a tick: core.js settingsCallback gives (null, localSettings,
  // duration) -- duration monotonic, not elapsed -- and emits 'localSettings'. An unanswered
  // one is cancelled with ERR_HTTP2_SETTINGS_CANCEL at session end.
  _submitSettings(settings, cb) {
    // node's submitSettings (core.js:925-927): a false return (pending-ACK budget full)
    // destroys the session with this error, submits nothing, no frame leaves. The peer sees
    // GOAWAY(INTERNAL_ERROR=2) and "Session closed with error code 2".
    if (this._settingsPending >= this._maxSettingsAck) {
      // The settings() event can run while the first SETTINGS write is in flight; destroying
      // in that window drops the GOAWAY with the queued batch. Defer one tick so the peer
      // sees GOAWAY(INTERNAL_ERROR) as on node, with the same error here.
      this._tick(() => this.destroy(errorOf('ERR_HTTP2_MAX_PENDING_SETTINGS_ACK',
        'Maximum number of pending settings acknowledgements')));
      return;
    }
    // node submits only the CURRENT call's entries, ascending by id (live node:
    // settings({maxFrameSize: 32768}) then settings({maxConcurrentStreams: 5}) put 5=32768
    // then 3=5); settings(undefined) sends an empty frame. localSettings accumulates values
    // like node's slots -- a submission does not withdraw an earlier one. maxHeaderSize,
    // deprecated alias of maxHeaderListSize, wins when they differ and node warns exactly
    // then (submissionValues). customSettings ride the same pack: below the flags slot they
    // fold into named settings, the rest forms the custom section (buildSubmission,
    // accumulateCustom).
    let body;
    let ackValues = [];
    if (settings) {
      const built = buildSubmission(submissionValues(settings), settings.customSettings);
      body = built.body;
      ackValues = built.ackValues;
      // Server half applies named values immediately (callback-side divergence above), so
      // fold-converted entries land the same way.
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
    // Every submit occupies an ACK slot, with or without cb (node decrements pendingAck on
    // each ACK): live node 26, two ACKs -> two 'localSettings' events, one callback, event
    // first; duration is a monotonic clock reading in ms.
    this._settingsAcks.push({ cb, values: ackValues });
  }

  // A server PING leaves in the current batch, not the next frame (client uses its own
  // deferred flush for the same frame).
  _pingQueued() {
    this._flush();
  }

  goaway(code = NO_ERROR, lastStreamID = this._maxInboundSid, reason) {
    if (this.destroyed) {
      throw invalidSession();
    }
    // Http2Session.goaway (internal/http2/core.js:1602-1610) validates opaqueData, then
    // code, then lastStreamID, via validateBuffer/validateNumber.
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

  // node's initOriginSet (internal/http2/core.js): seeded once from the TLS peer identity --
  // SNI name or address -- as an https origin; only reached via encrypted getter or ORIGIN,
  // so h2c never builds one. getURLOrigin re-serialises; no servername/address gives
  // 'https://null' as on node -- field for field, no second-guessing.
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


  // node's origin(...origins): one ORIGIN frame listing them, nothing for no args. Returns
  // undefined like node (not a chaining method). A list too large for the peer's
  // max_frame_size becomes several ORIGIN frames instead: RFC 8336 2.2 unions the
  // entries of successive frames, while node's C++ aborts the process (DIVERGENCES.md 44).
  origin(...origins) {
    if (this.destroyed) {
      throw invalidSession();
    }
    const frames = buildOriginFrames(origins, this.remoteSettings.maxFrameSize);
    if (frames === null) {
      return;
    }
    for (const payload of frames) {
      this._frame(ORIGIN, 0, 0, payload, true);
    }
    this._flush();
  }

  // node's altsvc(alt, originOrStream): ALTSVC naming a URL origin (stream 0) or a live
  // stream id (empty origin), returns undefined. The one divergence (beside checkAltSvc):
  // no origin and no stream, which node's C++ CHECK aborts on, throws
  // ERR_HTTP2_ALTSVC_INVALID_ORIGIN here -- no abort to fall back to in pure JS.
  altsvc(alt, originOrStream) {
    if (this.destroyed) {
      throw invalidSession();
    }
    const { sid, origin, alt: value } = checkAltSvc(alt, originOrStream);
    // latin1 truncates to the low byte, one octet per unit, so string lengths give byte
    // lengths and both strings go straight into the payload -- no intermediate buffers.
    const originLen = origin.length;
    const len = 2 + originLen + value.length;
    if (len > this.remoteSettings.maxFrameSize) {
      // One ALTSVC record is one frame (RFC 7838 4): it cannot be split. node's
      // nghttp2 aborts the process here; h2lean throws node's JS error class
      // with a message for this case instead (DIVERGENCES.md 44).
      throw extError('ERR_HTTP2_ALTSVC_LENGTH',
        `HTTP/2 ALTSVC frame exceeds the peer max frame size (${this.remoteSettings.maxFrameSize} bytes)`);
    }
    const payload = Buffer.allocUnsafe(len);
    payload.writeUInt16BE(originLen, 0);
    latin1Into(payload, 2, origin);
    latin1Into(payload, 2 + originLen, value);
    this._frame(ALTSVC, 0, sid, payload, true);
    this._flush();
  }

}

module.exports = { Http2ServerSession, OUR_DEFAULTS, PEER_DEFAULTS, SETTINGS_BY_ID,
  ID_BY_SETTING, MAX_OUT_BATCH, STREAM_HOLD_CHARGE, BODY_MIN,
  strictSingleValueFields, validateConnectionWindowSize, hashBlock,
  extError, checkAltSvc, buildOriginFrames, invalidSession, checkSettings,
  buildSubmission, submissionValues, validateRemoteCustomSettings,
  received, outOfRangeValue };

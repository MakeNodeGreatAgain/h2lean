// Response/trailer header validation and HPACK block construction.
//
// Granularity: one field line = key string + Map lookup; whole block once + memcpy
// nearly free: #6 in OPTIMIZATION.md. Cache keyed by headers-object identity,
// holds finished HPACK bytes. Frozen only — Object.isSealed is not enough (sealed
// still allows reassignment); non-frozen encoded fresh per call, as in node. HPACK
// table per connection, so the cache lives on the session.
'use strict';

const { inspect } = require('node:util');
const { Encoder } = require('./hpack');
const { copyInto } = require('./frames');
const { isPrimitive } = require('./utils');
const { sensitiveHeaders: KSensitiveHeaders } = require('node:http2');

// Header map with no prototype. Prototype removed after build rather than never set:
// V8 fast-properties mode, cheaper stores and keyed reads than dictionary: #4.
//
// Prototype still null: "__proto__" must be an ordinary field, not a write to
// the map's prototype; Object.prototype would answer "constructor"/"toString"
// for a field never set — two readers disagreeing. node's headers are
// { __proto__: null } literals (internal/http2/util.js, toHeaderObject), shapes
// indistinguishable: same prototype, enumeration, JSON, freeze
// (bench/micro/nullproto-semantics.js).
//
// Peer names: can the root map's transition tree grow without bound? It cannot:
// V8 rehomes at observed "Transitions #1536"; heap flat over 1.8 million distinct
// six-field name sets (bench/micro/nullproto-root.js, bench/micro/nullproto-tree2.js,
// bench/micro/nullproto-tree3.js).
//
// A fast map hangs on the process-wide transition tree of its root map, and the
// field names come from the peer -- so the question is whether that tree can
// grow without bound. It cannot: V8 rehomes the root map once its transition
// array fills (observed: "Transitions #1536"), and the retained heap is flat
// across 1.8 million distinct six-field name sets (bench/micro/nullproto-root.js,
// bench/micro/nullproto-tree2.js, bench/micro/nullproto-tree3.js).
function nullProto() {
  return Object.setPrototypeOf({}, null);
}

// Encoded bytes for one response, reused between calls. Encoder belongs to the
// session (lib/server/Http2ServerSession.js); table per-connection, so nothing here
// shared. Server path does not touch it: prepare()/writePrepared() write straight into
// the session's staging buffer (#68), including the refused PUSH_PROMISE — parsed,
// never encoded. block() survives for tests/microbenches exercising the cache; finish
// with the view before the next block() rewrites the scratch.
// caller must finish with that view before the next block() call rewrites the scratch.
let scratch = Buffer.allocUnsafe(4096);

const isToken = /^[!#$%&'*+\-.^_`|~0-9A-Za-z]+$/;
// Name legality depends only on its characters: accepted names remembered, regex
// not run again: #7 in OPTIMIZATION.md. A compat response pays this per header —
// its object is not frozen, cannot be cached. Bounded: reflecting untrusted input
// would otherwise grow the cache for the process's life; a name new to a full
// cache costs the regex, nothing else. Set not object: 'constructor' and
// '__proto__' must not be special, object form slower: #7.
// the object form is the slower one (OPTIMIZATION.md item 7).
const VALID_NAMES = new Set();
const VALID_NAMES_MAX = 1024;

// node's toHeaderObject reads these single INBOUND in BOTH directions
// (internal/http2/util.js, kSingleValueFields; lib/server/Http2ServerSession.js
// _toObject, lib/client/Http2ClientSession.js _toObject): second copy IGNORED,
// first stays. Outbound refusal: OUTBOUND_SINGLE_VALUE_FIELDS. Cookie/set-cookie
// NOT in set (v26.12.1, test/share-headers.test.js): cookie joins "; ", set-cookie
// accumulates. One copy because an HTTP/1.1 translator takes the first too — a
// joined value no downstream reader agrees with, CVE-2020-8287's shape.
// content-encoding left at v26.14.0 (node PR #67184 / issue #67151): list field
// (RFC 9110 8.4), lines combine in order (RFC 9110 5.3), first-copy rationale does
// not apply. Live 22.24.0, 24.24.0, 26.13.1, 26.14.0, 26.15.0, three rounds
// (tools/probe-ce-join.js): 26.13.1 first, 26.14.0/26.15.0 join ", ". Set consulted
// only on _toObject's duplicate branch; no repeats pays nothing; pseudo-headers and
// content-length for parity — validator refuses duplicates before _toObject.
const SINGLE_VALUE_FIELDS = new Set([
  ':status', ':method', ':authority', ':scheme', ':path', ':protocol',
  'access-control-allow-credentials', 'access-control-max-age',
  'access-control-request-method', 'age', 'authorization',
  'content-language', 'content-length', 'content-location', 'content-md5',
  'content-range', 'content-type', 'date', 'dnt', 'etag', 'expires', 'from',
  'host', 'if-match', 'if-modified-since', 'if-none-match', 'if-range',
  'if-unmodified-since', 'last-modified', 'location', 'max-forwards',
  'proxy-authorization', 'range', 'referer', 'retry-after', 'tk',
  'upgrade-insecure-requests', 'user-agent', 'x-content-type-options'
]);

// Outbound refusal set. node v26.14.0 removed HTTP2_HEADER_CONTENT_ENCODING from
// kSingleValueFields (internal/http2/util): array values now repeat as field lines
// in request()/respond() at every strictSingleValueFields setting, no synchronous
// refusal. Live 26.13.1/26.14.0/26.15.0, three runs each
// (test/upstream/content-encoding.test.js, test/upstream/util-headers-list.test.js).
// Inbound set dropped it at the same boundary — membership now equal, set separate
// so the outbound rule keeps its name.
const OUTBOUND_SINGLE_VALUE_FIELDS = new Set(SINGLE_VALUE_FIELDS);

// RFC 9113 8.2.1: field name is a token, lower case. Check not cosmetic — a name
// with CR, LF or NUL becomes two *lines* again once a proxy translates to HTTP/1.1,
// the CVE-2020-8287 class (one of two copies read, other ignored; same split via a
// smuggled separator). Refusing before any octet is the whole mitigation: the
// application cannot build a header a downstream reader parses differently. RFC
// 9113 10.3 names this translation risk as why the rules are strict.
function isFieldName(key) {
  if (VALID_NAMES.has(key)) {
    return true;
  }
  if (!isToken.test(key)) {
    return false;
  }
  if (VALID_NAMES.size < VALID_NAMES_MAX) {
    VALID_NAMES.add(key);
  }
  return true;
}

// Wire-form field name. Two shapes, not the same: compat trims + lowercases
// (`name.trim().toLowerCase()`, internal/http2/compat.js), encoder lowercases alone
// (`key.toLowerCase()`, internal/http2/util.js, buildNgHeaderString).
//
// Both cached. A name already in shape costs nothing to produce (trim() and
// toLowerCase() return the same string object); a Map lookup beats the two calls: #8.
// Bounded, never evicts, like VALID_NAMES: reflecting untrusted names would grow the
// cache for the process's life. Better than periodic reset — no timer handle, keeps
// hot entries; a name new to a full cache costs lookup + normalisation, as a hit does.
// Miss is expensive: insert into a growing Map: #8. Cache pays for literal names
// (hash computed once by V8), loses for names built fresh every time.
const NAME_CACHE = new Map();
const LOWER_CACHE = new Map();
const NAME_CACHE_MAX = 1024;

// The compat layer's shape. A name that is not a string throws here, the way
// node's private kSetHeader does (name.trim() is not a function), and the
// public accessors in lib/server/compat.js refuse it before they get here.
function trimName(name) {
  let out = NAME_CACHE.get(name);
  if (out === undefined) {
    out = name.trim().toLowerCase();
    if (NAME_CACHE.size < NAME_CACHE_MAX) {
      NAME_CACHE.set(name, out);
    }
  }
  return out;
}

// The encoder's shape: lower case, not trimmed. Trimming here would change
// what the encoder accepts -- a name with a space around it is a token error
// today, and it has to stay one (RFC 9113 8.2.1).
function lowerName(name) {
  let out = LOWER_CACHE.get(name);
  if (out === undefined) {
    out = name.toLowerCase();
    if (LOWER_CACHE.size < NAME_CACHE_MAX) {
      LOWER_CACHE.set(name, out);
    }
  }
  return out;
}

// The size of the two caches, for the test that pins the bound. The caches are
// module state, and a bound that nothing can see is a bound nothing checks.
function nameCacheSize() {
  return { names: NAME_CACHE.size, lowers: LOWER_CACHE.size };
}

// RFC 9113 8.2: value may not contain NUL, LF or CR, and no other control char
// (HTAB allowed) — name check's injection class, value side. Also makes a value safe as
// a map key: byte cache keyed by name then value (lib/hpack.js), never concatenated,
// no separator spoofed; a concatenating key shape would need this check to stay.
//
// nghttp2 INBOUND class (live node, bench/micro/probe-value-matrix.js): every
// control char but HTAB and DEL; such a field ignored (NGHTTP2_ERR_IGN_HTTP_HEADER),
// stream lives, request served without it.
//
// OUTBOUND check h2lean's own, stricter: node does not inspect outbound values and
// puts CR on the wire (bench/micro/probe-out-value-matrix.js — all fifteen accepted,
// CR in HEADERS). Refusing is the CVE-2020-8287 mitigation: value never becomes an
// octet, translator cannot read it differently; costs a refusal node does not make.
const VALUE_BAD_RE = /[\u0000-\u0008\u000a-\u001f\u007f]/;

// Length-gated hybrid (OPTIMIZATION.md item 129): a flat scan wins only on very
// short values; above the gate the regex test is cheaper, so the gate holds it.
// Values arrive dynamically at every call site — never constant-foldable by the
// compiler, which is what decides the gate's position. Shared by outbound
// checked() and the inbound value filter and :protocol check, whose forbidden-byte
// class is identical; edge-whitespace and rule ordering stay at the call sites.
function hasBadValueByte(v) {
  if (v.length <= 12) {
    for (let i = 0; i < v.length; i++) {
      const c = v.charCodeAt(i);
      if ((c < 32 && c !== 9) || c === 127) {
        return true;
      }
    }
    return false;
  }
  return VALUE_BAD_RE.test(v);
}

// Strict-single-value scratch for parse(): one module array, cleared at entry,
// never held across a call — parse() synchronous, no callback, no call observes
// another's list. node's shape (buildNgHeaderString's inline lazily-grown array,
// internal/http2/util.js), also in client request() (lib/client/Http2ClientSession.js,
// #36). At parse() granularity the swap from a per-call Set is inside noise — #36's win
// was request()'s removed second pass, which parse() never had; components: #37.
// Kept for shape parity, not speed (bench/micro/parse-singles.js). Reassigned, not
// length-cleared: `length = 0` right-trims, next fill re-grows; fresh allocation
// cheaper in time and GC at these sizes: #38.
// Reassigned, not length-cleared: `length = 0` right-trims the backing store so the
// next fill re-grows it, and the fresh allocation measures cheaper on both time and,
// at the sizes this sees, GC (OPTIMIZATION.md item 38).
let singlesSeen = [];

// Kept as a Set: at five names the shape of the operation decides it, not the
// size (OPTIMIZATION.md item 10).
// RFC 9113 8.2.2 forbids these: hop-by-hop in HTTP/1.1, so one is either ignored by
// the peer (a lie to the app) or forwarded by a translator (CVE-2020-8287: two
// readers, one field).
const CONNECTION_SPECIFIC = new Set(['connection', 'keep-alive', 'proxy-connection',
  'transfer-encoding', 'upgrade', 'http2-settings']);

// node's isIllegalConnectionSpecificHeader (internal/http2/util.js:590-604): the six
// names above are always refused, while `te` is allowed only when its value is the
// exact string 'trailers' -- an array is not that string and is refused too.
function illegalConnectionField(key, value) {
  return CONNECTION_SPECIFIC.has(key) || (key === 'te' && value !== 'trailers');
}

// Names of lines from never-indexed HPACK literals, one per delivered line,
// duplicates and order kept. node hangs them under `sensitiveHeaders` on every
// inbound header object (stream headers, compat req.headers, trailers, client
// responses), always a fresh array — [] when none — so mutation cannot touch
// another request's list (toHeaderObject, internal/util.js, node v26.12.1).
// `flags` is the decoder's neverFlags: null means none, walk skipped.
// the decoder's neverFlags for the same block: null means there was none, and
// the whole walk is skipped.
function neverNames(fields, count, flags) {
  const names = [];
  if (flags !== null) {
    for (let i = 0; i < count; i += 2) {
      if (flags[i >> 1] === 1) {
        names.push(fields[i]);
      }
    }
  }
  return names;
}

// node's buildNgHeaderString (internal/http2/util.js) takes
// `arrayOrMap[kSensitiveHeaders] || []` and lowercases its entries with `.map` on
// every block it builds. A non-array whose `.length` is nonzero therefore throws
// `TypeError: sensitiveHeaders.map is not a function` in request(), sendTrailers()
// and pushStream(); falsy values act as no list. Calling `.map` on that one
// non-array path reproduces node's exact error without allocating on the array path.
function sensitiveList(headers) {
  const sensitiveHeaders = headers[KSensitiveHeaders] || [];
  if (sensitiveHeaders.length === 0) {
    return null;
  }
  if (!Array.isArray(sensitiveHeaders)) {
    sensitiveHeaders.map((v) => v.toLowerCase());
  }
  const list = new Set();
  for (let i = 0; i < sensitiveHeaders.length; i++) {
    list.add(lowerName(sensitiveHeaders[i]));
  }
  return list;
}

// node's validatePreparedResponseHeaders (internal/http2/core.js) checks the
// `[sensitiveHeaders]` type in respond() before buildNgHeaderString, so a non-array
// (including '' and null) throws ERR_INVALID_ARG_VALUE there instead of TypeError.
function validateSensitive(headers) {
  const neverIndex = headers[KSensitiveHeaders];
  if (neverIndex !== undefined && !Array.isArray(neverIndex)) {
    const err = new TypeError(
      `The property 'headers[http2.neverIndex]' is invalid. Received ${inspect(neverIndex)}`);
    err.code = 'ERR_INVALID_ARG_VALUE';
    throw err;
  }
}

// node's internal/errors.js gives these codes fixed classes; most of this module's
// validation errors are plain Error, so callers opt into node's class explicitly rather
// than changing the helper's default for every other site.
function httpError(code, msg, Ctor = Error) {
  const err = new Ctor(msg);
  err.code = code;
  return err;
}

// node adds `date` unless the app set one or turned sendDate off. Value changes
// once a second, so cached; invalidated by a one-shot unref'd timer, not a clock
// compare per call (node's own HTTP/1.1 cache, internal/http; #9). Idle server
// holds no timer; refresh on the next response after the boundary, possibly late
// if the loop was busy — as in node.
let dateString;
let dateTimer = null;
let dateSecond = 0; // counts the boundaries crossed, see touchDate()
function httpDate() {
  if (dateString === undefined) {
    refreshDate();
  }
  return dateString;
}

// Refreshes the string if the second has moved and reports which second that is. A block
// cache entry records it, because the generated date is the one field whose value is not
// fixed by the header object the entry is keyed on. Callers read the stamp *before* the
// value: a boundary can then only make the value newer than its stamp, which costs one
// re-encode, never one stale response.
function touchDate() {
  if (dateString === undefined) {
    refreshDate();
  }
  return dateSecond;
}

function refreshDate() {
  const now = new Date();
  dateString = now.toUTCString();
  dateSecond++;
  const ms = now.getMilliseconds();
  dateTimer = setTimeout(() => {
    dateString = undefined;
    dateTimer = null;
  }, ms === 0 ? 1000 : 1000 - ms);
  dateTimer.unref();
}

// -> { status, pseudo: [name, value, ...], fields: [name, value, never, ...] }
// Lists flat: a field line is three slots in one array, not its own array. Compat
// parses every response; five headers used to allocate five arrays + two lists;
// flat form allocates the two lists and nothing else, loops need no iterator.
// `info` marks 1xx from additionalHeaders(): different status rule, error codes,
// no date.
// a different status rule and different error codes there, and it generates no date for it.
function parse(headers,
  { trailer = false, sendDate = false, info = false, strict = true, request = false } = {}) {
  if (headers === null || typeof headers !== 'object') {
    throw httpError('ERR_HTTP2_INVALID_HEADER_VALUE', 'headers must be an object');
  }
  // Inserted in one loop, not new Set(neverSet.map(...)): the map's intermediate array
  // and its closure are one allocation each per sensitive response, measured at
  // bench/micro/parse-singles.js.
  const neverList = sensitiveList(headers);

  const pseudo = [];
  const fields = [];
  let status;
  let hasDate = false;
  let sawStatus = false;
  // Flat array also accepted by node's buildNgHeaderString from
  // prepareRequestHeadersObject/Array (internal/http2/util.js): client request()
  // always took one, respond() too — measured: respond([':status', 200, 'x-a', '1'])
  // serves like the object form. Pair loop by twos; skips empty name, absent value.
  const flat = Array.isArray(headers);
  const keys = flat ? headers : Object.keys(headers);
  // node strict-single-value (options.strictSingleValueFields default on,
  // validateSessionOptions internal/http2/core.js): OUTBOUND_SINGLE_VALUE_FIELDS
  // field may appear once, at most one value. request()/respond() throw
  // ERR_HTTP2_HEADER_SINGLE_VALUE synchronously for a repeat (field or pseudo-header)
  // or multi-element array, before any stream or octet. content-encoding dropped at
  // v26.14.0 (measured); inbound joins its repeats. Walk in field order: first
  // problem in caller order reported.
  if (strict) {
    singlesSeen = [];
  }
  for (let i = 0; i < keys.length; i++) {
    let key;
    let raw;
    if (flat) {
      key = lowerName(keys[i]);
      raw = keys[i + 1];
      if (key === '' || raw === undefined) {
        continue;
      }
      i++; // the value slot is consumed with the name
    } else {
      key = lowerName(keys[i]);
      raw = headers[keys[i]];
      // Only an absent value is skipped. An empty name is not: node rejects it with
      // ERR_INVALID_HTTP_TOKEN, and the token check below does the same, because the
      // pattern requires at least one character.
      if (raw === undefined) {
        continue;
      }
    }
    if (Array.isArray(raw) && raw.length === 0) {
      // node emits nothing and records nothing for an empty array: processHeader
      // returns before the singles bookkeeping runs
      continue;
    }
    if (strict && OUTBOUND_SINGLE_VALUE_FIELDS.has(key)) {
      if (Array.isArray(raw) && raw.length > 1) {
        // node's ERR_HTTP2_HEADER_SINGLE_VALUE is a TypeError (internal/errors.js).
        throw httpError('ERR_HTTP2_HEADER_SINGLE_VALUE',
          `Header field "${key}" must only have a single value`, TypeError);
      }
      if (singlesSeen.indexOf(key) !== -1) {
        // node's ERR_HTTP2_HEADER_SINGLE_VALUE is a TypeError (internal/errors.js).
        throw httpError('ERR_HTTP2_HEADER_SINGLE_VALUE',
          `Header field "${key}" must only have a single value`, TypeError);
      }
      singlesSeen.push(key);
    }

    if (key[0] === ':') {
      if (trailer) {
        // node's assertValidPseudoHeaderTrailer (internal/http2/util.js) rejects
        // every ':' key, including the request and response pseudo-headers.
        throw httpError('ERR_HTTP2_INVALID_PSEUDOHEADER',
          `"${key}" is an invalid pseudoheader or is used incorrectly`, TypeError);
      }
      if (request) {
        // Request pseudo-headers for PUSH_PROMISE (node: assertValidPseudoHeader,
        // internal/http2/util.js). :status is response-only; the five request
        // pseudo-headers are the ones RFC 9113 8.3.1 defines.
        if (key !== ':method' && key !== ':path' && key !== ':scheme'
          && key !== ':authority' && key !== ':protocol') {
          throw httpError('ERR_HTTP2_INVALID_PSEUDOHEADER',
            `"${key}" is an invalid pseudoheader or is used incorrectly`, TypeError);
        }
        const val = String(Array.isArray(raw) ? raw[0] : raw);
        if (key === ':method' && !isToken.test(val)) {
          throw httpError('ERR_INVALID_HTTP_TOKEN', `${val} is an invalid method`);
        }
        if (key === ':path' && val === '') {
          throw httpError('ERR_HTTP2_INVALID_HEADER_VALUE', ':path must not be empty');
        }
        if (key === ':scheme' && !isToken.test(val)) {
          throw httpError('ERR_INVALID_HTTP_TOKEN', `${val} is an invalid scheme`);
        }
        pseudo.push(key, val);
        continue;
      }
      if (key !== ':status') {
        throw httpError('ERR_HTTP2_INVALID_PSEUDOHEADER',
          `"${key}" is an invalid pseudoheader or is used incorrectly`, TypeError);
      }
      const single = Array.isArray(raw) ? raw[0] : raw;
      // node coerces with `statusCode | 0` — not Number(), no string range check:
      // '200.5' is 200, 1.9 is 1, 'abc' is 0. Then, measured live:
      //   respond(): 0 becomes 200; outside 200..599 throws ERR_HTTP2_STATUS_INVALID
      //     (core.js:2700, 2747) — 103 and 600 refused here, used to accept both;
      //   additionalHeaders(): 101 is ERR_HTTP2_STATUS_101; outside 100..199 is
      //     ERR_HTTP2_INVALID_INFO_STATUS (core.js:3268-3274).
      // Wire value is the coerced one; :status emitted after default and range.
      // emitted below, after the default and the range have been decided.
      const code = Number(single) | 0;
      if (info) {
        // 101 is Switching Protocols, which HTTP/2 forbids outright (RFC 9113 8.5): an
        // upgrade can only be expressed as a connection-specific field, and RFC 9113 8.2.2
        // removes those from this protocol.
        if (code === 101) {
          throw httpError('ERR_HTTP2_STATUS_101',
            'HTTP status code 101 (Switching Protocols) is forbidden in HTTP/2');
        }
        if (code < 100 || code >= 200) {
          throw httpError('ERR_HTTP2_INVALID_INFO_STATUS',
            `Invalid informational status code: ${single}`, RangeError);
        }
      }
      status = code;
      sawStatus = true;
      continue;
    }

    if (!isFieldName(key)) {
      throw httpError('ERR_INVALID_HTTP_TOKEN',
        `Header name must be a valid HTTP token ["${key}"]`, TypeError);
    }
    if (illegalConnectionField(key, raw)) {
      // node's ERR_HTTP2_INVALID_CONNECTION_HEADERS is a TypeError with the
      // plural, quoted form (internal/errors.js; measured on v26.12.1 via
      // pushStream({'connection':'test'}), pinned by test/upstream-push.test.js).
      const err = new TypeError(`HTTP/1 Connection specific headers are forbidden: "${key}"`);
      err.code = 'ERR_HTTP2_INVALID_CONNECTION_HEADERS';
      throw err;
    }
    const never = neverList !== null && neverList.has(key);
    if (Array.isArray(raw)) {
      for (let j = 0; j < raw.length; j++) {
        fields.push(key, checked(key, raw[j]), never);
      }
      if (key === 'date') {
        hasDate = true;
      }
    } else {
      fields.push(key, checked(key, raw), never);
      if (key === 'date') {
        hasDate = true;
      }
    }
  }

  // Missing :status is not an error in node: the date function does
  // `statusCode | 0 || HTTP_STATUS_OK`, so missing/NaN-ish answers 200. Measured:
  // respond({'x-a': 1}) arrives :status 200 with a date (this used to throw).
  // No default for informational (validated only if set), trailers, PUSH_PROMISE:
  // no status, no date.
  // A request block (PUSH_PROMISE) has no status and no date.
  if (!trailer && !request) {
    if (info) {
      if (sawStatus) {
        pseudo.push(':status', String(status));
      }
    } else {
      status = status || 200;
      if (status < 200 || status > 599) {
        throw httpError('ERR_HTTP2_STATUS_INVALID', `Invalid status code: ${status}`, RangeError);
      }
      pseudo.push(':status', String(status));
    }
  }
  // node's rule (internal/http2/core.js:2702): no date if the app set one, none if
  // options.sendDate says so, no status condition — respond() cannot carry a 1xx
  // (:status 103 rejected with ERR_HTTP2_STATUS_INVALID), and additionalHeaders()
  // asks for no date. Appended last, where node's respond() puts it; order is wire-visible.
  let genDate;
  if (!trailer && !info && sendDate && status >= 200 && !hasDate) {
    genDate = httpDate();
    fields.push('date', genDate);
  }
  if (status === 204 || status === 304 || (status >= 100 && status < 200)) {
    for (let i = 0; i < fields.length; i += 3) {
      if (fields[i] === 'content-length' && fields[i + 1] !== '0') {
        throw httpError('ERR_HTTP2_PAYLOAD_FORBIDDEN',
          `response with ${status} status must not declare a payload`);
      }
    }
  }
  return { status, pseudo, fields, genDate };
}

function checked(key, value) {
  // String() on a string returns the very same string, so the call is only worth
  // its price for the other types: the check below is the expensive half.
  const v = typeof value === 'string' ? value : String(value);
  if (hasBadValueByte(v)) {
    throw httpError('ERR_HTTP2_INVALID_HEADER_VALUE', `invalid value "${v}" for header "${key}"`);
  }
  return v;
}

// What the block resolved to, for `stream.sentHeaders`: ':status' sent and the
// generated `date` (undefined when none, app-supplied, or sendDate off). Module-level
// result slot like frames.js's, written in place, read by respond() right after block()
// — reported value is the one that left, including on a cache hit (entry carries it,
// no parse). `bound`: same shape for the outbound size estimate.
const sent = { status: 0, date: undefined, bound: 0 };

// Content memo for unfrozen maps: one fixed cell per session (lib/Http2Session.js),
// holding the last map that passed parse(), its own keys/values in order, the parse
// result, and encoded bytes with the same stamp/epoch validity as the frozen-object
// cache. No Proxy (#113), no content hash (not section D), no clone/freeze of the
// caller's map (#25); parse() stays strict (#87) — equal content under equal flags
// got the same verdict, anything else runs the full check. Consecutive misses past
// MEMO_MISS_LIMIT switch the comparison off for the session's life, so traffic with
// unique-per-response values pays it once only.
const MEMO_MISS_LIMIT = 4;

function memoLookup(headers, flags, session) {
  const m = session._memo;
  if (m === undefined) {
    return null; // direct test/microbench callers may pass only _encoder/_blocks
  }
  m.pending = false;
  if (m.disabled || Object.isFrozen(headers) || flags.request
      || session._encoder.pendingSize !== null
      || headers[KSensitiveHeaders] !== undefined) {
    return null;
  }
  const keys = Object.keys(headers);
  const n = keys.length;
  const pk = m.probeKeys;
  const pv = m.probeValues;
  pk.length = n;
  pv.length = n;
  let primitive = true;
  for (let i = 0; i < n; i++) {
    const k = keys[i];
    pk[i] = k;
    const v = headers[k];
    pv[i] = v;
    if (!isPrimitive(v)) {
      primitive = false;
    }
  }
  // Reference equality does not imply content equality for arrays/objects.
  if (!primitive) {
    return null;
  }
  let hit = m.parsed !== null && m.keys.length === n
    && m.trailer === flags.trailer && m.sendDate === flags.sendDate
    && m.info === flags.info && m.request === flags.request
    && m.strict === flags.strict;
  if (hit) {
    for (let i = 0; i < n; i++) {
      if (pk[i] !== m.keys[i] || pv[i] !== m.values[i]) {
        hit = false;
        break;
      }
    }
  }
  if (hit) {
    m.misses = 0;
    m.hit = true;
    return m;
  }
  m.misses++;
  if (m.misses >= MEMO_MISS_LIMIT) {
    m.disabled = true;
  } else {
    m.pending = true;
  }
  // The cell goes out on a miss too, so the caller can commit after parse(); every
  // consumer must gate reuse on .hit — a miss with m.parsed non-null holds the
  // PREVIOUS content's parse result and must not be replayed (mirrors the client's
  // _memoLookup in lib/client/Http2ClientSession.js).
  m.hit = false;
  return m;
}

// Commit only after parse() accepted the map: an invalid block must never be
// remembered as a content match. Swaps the probe arrays into the committed cell.
function memoCommit(m, headers, flags, parsed) {
  if (!m.pending || m.disabled) {
    return;
  }
  m.pending = false;
  m.src = headers;
  const k = m.keys; m.keys = m.probeKeys; m.probeKeys = k;
  const v = m.values; m.values = m.probeValues; m.probeValues = v;
  m.parsed = parsed;
  m.trailer = flags.trailer;
  m.sendDate = flags.sendDate;
  m.info = flags.info;
  m.request = flags.request;
  m.strict = flags.strict;
  m.bytes = null;
  m.epoch = -1;
  m.stamp = -2;
}

// A date second moved: parse() is skipped, so refresh the generated date inside
// the cached parse result before re-encoding. touchDate() already ran for stamp.
// The generated date is the 2-slot tail of a triple-stride fields array
// (parse() pushes 'date', genDate without a flag): the value sits at len-1.
function memoRefreshDate(m, stamp) {
  const parsed = m.parsed;
  if (stamp !== m.stamp && parsed.genDate !== undefined) {
    parsed.genDate = httpDate();
    parsed.fields[parsed.fields.length - 1] = parsed.genDate;
  }
}

// HPACK bytes for one HEADERS payload. Encoder table per connection, so the cache
// lives on the session, stamped with the table's epoch: cached bytes may name an
// index a later insertion moved. Returned Buffer views shared scratch, valid until
// the next call to block(), which is why every caller copies it immediately.
function block(headers, opts, session) {
  const sendDate = !!(opts && opts.sendDate);
  const enc = session._encoder;
  // The second the generated date belongs to, or -1 when the block carries none. A
  // `date` block is cached for its own second and no longer: the value cannot change
  // inside it, and across a boundary the entry has to be rebuilt rather than repeated.
  const stamp = sendDate ? touchDate() : -1;
  // A block carrying a pending size update is never cached: the announcement has to reach
  // the peer with the next block rather than be swallowed by a cache hit (RFC 7541 6.3).
  // Freezing the owner does not freeze its sensitiveHeaders array: a later mutation
  // changes which lines are never-indexed, so no cached bytes can be replayed (node
  // re-reads the array on every block). Same exclusion as memoLookup.
  const cacheable = Object.isFrozen(headers) && enc.pendingSize === null
    && headers[KSensitiveHeaders] === undefined;
  if (cacheable) {
    const hit = session._blocks.get(headers);
    if (hit !== undefined && hit.epoch === enc.epoch && hit.stamp === stamp) {
      sent.status = hit.status;
      sent.date = hit.date;
      sent.bound = hit.bound;
      return hit.bytes;
    }
  }
  const flags = { trailer: !!(opts && opts.trailer), sendDate,
    info: !!(opts && opts.info), request: false, strict: session._strictSingle };
  const memo = memoLookup(headers, flags, session);
  if (memo !== null && memo.hit && memo.bytes !== null
      && memo.epoch === enc.epoch && memo.stamp === stamp) {
    sent.status = memo.status;
    sent.date = memo.date;
    sent.bound = memo.bound;
    return memo.bytes;
  }

  let parsed;
  if (memo !== null && memo.hit && memo.parsed !== null) {
    parsed = memo.parsed;
    memoRefreshDate(memo, stamp);
  } else {
    parsed = parse(headers, flags);
    if (memo !== null && !memo.hit && !memo.disabled) {
      memoCommit(memo, headers, flags, parsed);
    }
  }
  sent.status = parsed.status;
  sent.date = parsed.genDate;

  // Shape settles over two or three responses, as HPACK warms: first literal +
  // remember, second insert, third reference. Only the last is stable to cache;
  // a build that moved the table (`epoch`) or left a line pending (`unsettled`)
  // is re-encoded next response. Building twice is not an option: the discarded
  // bytes performed the insertion, dropping them leaves our table ahead of the
  // peer's — desync the peer can only report as COMPRESSION_ERROR.
  const epoch = enc.epoch;
  // Announcement goes in front of the block, same buffer: old Buffer.concat([update,
  // out]) cost a second allocation, a whole-block copy and a temporary array on the
  // table-size-change path. Reserve the largest 5-bit-prefix announcement first so
  // encodeAt() cannot move the scratch; takeSizeUpdateInto() consumes the change and
  // its exact length starts the block. Client: _encodeRequest (lib/client/Http2ClientSession.js).
  // #14 in OPTIMIZATION.md.
  const need = capOf(parsed, 5);
  if (scratch.length < need) {
    scratch = Buffer.allocUnsafe(need);
  }
  const at = enc.takeSizeUpdateInto(scratch, 0);
  const end = encodeAt(parsed, enc, at);
  if (cacheable && enc.epoch === epoch && !enc.unsettled) {
    // Cached block outlives the scratch, so only that path copies — allocUnsafe,
    // not Buffer.from(subarray): cheaper pool copy at response-block sizes: #18.
    const bytes = Buffer.allocUnsafe(end - at);
    copyInto(bytes, 0, scratch, at, end);
    session._blocks.set(headers,
      { bytes, epoch: enc.epoch, stamp, status: parsed.status, date: parsed.genDate,
        bound: sent.bound });
  }
  if (memo !== null && !memo.disabled && enc.epoch === epoch && !enc.unsettled) {
    const bytes = Buffer.allocUnsafe(end - at);
    copyInto(bytes, 0, scratch, at, end);
    memo.bytes = bytes;
    memo.epoch = enc.epoch;
    memo.stamp = stamp;
    memo.status = parsed.status;
    memo.date = parsed.genDate;
    memo.bound = sent.bound;
  }
  return scratch.subarray(0, end);
}

// One pass over the parsed fields. `enc.unsettled` is reported back to block(): some
// line was seen for the first time and would be encoded differently next time.
function encode(parsed, enc) {
  return scratch.subarray(0, encodeAt(parsed, enc, 0));
}

// The same pass, written at `at` instead of at the front of the scratch -- the place a
// size update's octets took, so that the announcement and the block are one buffer and
// one write. Returns the offset the block ends at.
function encodeAt(parsed, enc, at, dst, base, cap, bound) {
  dst = dst === undefined ? scratch : dst;
  base = base === undefined ? 0 : base;
  enc.unsettled = false;
  const pseudo = parsed.pseudo;
  const fields = parsed.fields;
  // writePrepared() passes the cap and bound prepare() already computed in its one
  // pass (OPTIMIZATION.md item 107): the plan carries both, so the hot response
  // path walks the fields once. Direct callers (encode(), block()) take the
  // merged single pass here.
  if (cap === undefined) {
    cap = capBound(parsed, at);
  } else {
    sent.bound = bound;
  }
  if (dst.length < base + cap) {
    // scratch is allowed to grow; a caller-owned destination reserved its room
    // already, so a short one is a bug in the reservation, not a size to adapt to.
    if (dst !== scratch) {
      throw new Error('header destination smaller than the encoded estimate');
    }
    scratch = Buffer.allocUnsafe(cap);
    dst = scratch;
    base = 0;
  }
  let off = at;
  for (let i = 0; i < pseudo.length; i += 2) {
    off = enc.write(dst, base + off, pseudo[i], pseudo[i + 1], false) - base;
  }
  for (let i = 0; i < fields.length; i += 3) {
    off = enc.write(dst, base + off, fields[i], fields[i + 1], fields[i + 2]) - base;
  }
  return off;
}

// nghttp2_hd_deflate_bound (nghttp2_hd.c): `12 + 6*2*nvlen + sum(namelen+valuelen)`
// — 12 = two 6-octet size updates, 6*2 = two literal length prefixes per field.
// Counts string lengths node handed down, not UTF-8 octets: on v26.12.1 n 'é' (2)
// and n '€' (3) hit the same boundary as n 'X'. Caller adds per-frame `additional`.
function boundOf(parsed) {
  let bound = 12;
  const pseudo = parsed.pseudo;
  const fields = parsed.fields;
  for (let i = 0; i < pseudo.length; i += 2) {
    bound += 12 + pseudo[i].length + pseudo[i + 1].length;
  }
  for (let i = 0; i < fields.length; i += 3) {
    bound += 12 + fields[i].length + fields[i + 1].length;
  }
  return bound;
}

// Worst-case octets the encoder can write for this parsed block, including the
// optional size update at `at`. The session uses it to reserve room in its one
// output scratch before any byte is written.
function capOf(parsed, at) {
  let cap = 16 + at;
  const pseudo = parsed.pseudo;
  const fields = parsed.fields;
  for (let i = 0; i < pseudo.length; i += 2) {
    cap += Encoder.maxBytesOf(pseudo[i], pseudo[i + 1]);
  }
  for (let i = 0; i < fields.length; i += 3) {
    cap += Encoder.maxBytesOf(fields[i], fields[i + 1]);
  }
  return cap;
}

// capOf and boundOf in one pass: the direct-encode callers need both, and the
// two loops otherwise walk the same field list twice (OPTIMIZATION.md item 107).
function capBound(parsed, at) {
  let cap = 16 + at;
  let bound = 12;
  const pseudo = parsed.pseudo;
  const fields = parsed.fields;
  for (let i = 0; i < pseudo.length; i += 2) {
    cap += Encoder.maxBytesOf(pseudo[i], pseudo[i + 1]);
    bound += 12 + pseudo[i].length + pseudo[i + 1].length;
  }
  for (let i = 0; i < fields.length; i += 3) {
    cap += Encoder.maxBytesOf(fields[i], fields[i + 1]);
    bound += 12 + fields[i].length + fields[i + 1].length;
  }
  sent.bound = bound;
  return cap;
}

// Cache-hit plan has no getters before writePrepared(), so unlike parse it cannot
// be re-entered between prepare() and writePrepared(). One object, filled in place:
// block()'s hit returns hit.bytes, so the direct-write path allocates no plan either.
let hitPlan = null;

// Two-phase block() for a caller owning the destination (session's scratch).
// prepare() reads the map (including getters); writePrepared() touches only parsed
// values, so no reentrant call moves the destination: #68 in OPTIMIZATION.md.
function prepare(headers, opts, session) {
  const sendDate = !!(opts && opts.sendDate);
  const request = !!(opts && opts.request);
  const enc = session._encoder;
  const stamp = sendDate ? touchDate() : -1;
  // A PUSH_PROMISE is one-shot: node never caches its block, and the request
  // pseudo-headers would otherwise share a cache key with a response's map.
  const cacheable = Object.isFrozen(headers) && enc.pendingSize === null && !request
    && headers[KSensitiveHeaders] === undefined;
  if (cacheable) {
    const hit = session._blocks.get(headers);
    if (hit !== undefined && hit.epoch === enc.epoch && hit.stamp === stamp) {
      sent.status = hit.status;
      sent.date = hit.date;
      sent.bound = hit.bound;
      const plan = hitPlan === null ? (hitPlan = {}) : hitPlan;
      plan.headers = headers;
      plan.hit = hit;
      plan.bound = hit.bound;
      plan.status = hit.status;
      plan.date = hit.date;
      return plan;
    }
  }
  const flags = { trailer: !!(opts && opts.trailer), sendDate,
    info: !!(opts && opts.info), request, strict: session._strictSingle };
  const memo = memoLookup(headers, flags, session);
  if (memo !== null && memo.hit && memo.bytes !== null
      && memo.epoch === enc.epoch && memo.stamp === stamp) {
    sent.status = memo.status;
    sent.date = memo.date;
    sent.bound = memo.bound;
    const plan = hitPlan === null ? (hitPlan = {}) : hitPlan;
    plan.headers = headers;
    plan.hit = memo;
    plan.bound = memo.bound;
    plan.status = memo.status;
    plan.date = memo.date;
    return plan;
  }
  let parsed;
  if (memo !== null && memo.hit && memo.parsed !== null) {
    parsed = memo.parsed;
    memoRefreshDate(memo, stamp);
  } else {
    parsed = parse(headers, flags);
    if (memo !== null && !memo.hit && !memo.disabled) {
      memoCommit(memo, headers, flags, parsed);
    }
  }
  sent.status = parsed.status;
  sent.date = parsed.genDate;
  // The size update is NOT consumed here: writePrepared() writes its octets into the
  // destination itself. Reserve the maximum the 5-bit prefix can need (the room
  // takeSizeUpdateInto() checks) so the encoder has room before a byte is written.
  const at = enc.pendingSize === null ? 0 : 5;
  const next = planFromParsed(headers, parsed, at, cacheable, stamp, enc.epoch);
  next.memo = memo;
  return next;
}

function planFromParsed(headers, parsed, at, cacheable, stamp, epoch) {
  let bound = 12;
  let cap = 16 + at;
  const pseudo = parsed.pseudo;
  const fields = parsed.fields;
  for (let i = 0; i < pseudo.length; i += 2) {
    bound += 12 + pseudo[i].length + pseudo[i + 1].length;
    cap += Encoder.maxBytesOf(pseudo[i], pseudo[i + 1]);
  }
  for (let i = 0; i < fields.length; i += 3) {
    bound += 12 + fields[i].length + fields[i + 1].length;
    cap += Encoder.maxBytesOf(fields[i], fields[i + 1]);
  }
  sent.bound = bound;
  return { headers, parsed, at, cacheable, stamp, epoch,
    cap, bound, status: parsed.status, date: parsed.genDate };
}

function writePrepared(prep, session, dst, off) {
  const enc = session._encoder;
  // The announcement goes straight into the caller's buffer: no standalone 5-octet
  // Buffer and no subarray. The encoder consumes the pending update here, so the
  // announcement cannot be repeated by a later block.
  const at = enc.takeSizeUpdateInto(dst, off) - off;
  if (prep.hit !== undefined) {
    copyInto(dst, off + at, prep.hit.bytes, 0, prep.hit.bytes.length);
    return off + at + prep.hit.bytes.length;
  }
  const end = encodeAt(prep.parsed, enc, at, dst, off, prep.cap, prep.bound);
  if (prep.cacheable && enc.epoch === prep.epoch && !enc.unsettled) {
    const bytes = Buffer.allocUnsafe(end - at);
    copyInto(bytes, 0, dst, off + at, off + end);
    session._blocks.set(prep.headers,
      { bytes, epoch: enc.epoch, stamp: prep.stamp, status: prep.status,
        date: prep.date, bound: prep.bound });
  }
  if (prep.memo !== undefined && prep.memo !== null && !prep.memo.disabled
      && enc.epoch === prep.epoch && !enc.unsettled) {
    const bytes = Buffer.allocUnsafe(end - at);
    copyInto(bytes, 0, dst, off + at, off + end);
    const m = prep.memo;
    m.bytes = bytes;
    m.epoch = enc.epoch;
    m.stamp = prep.stamp;
    m.status = prep.status;
    m.date = prep.date;
    m.bound = prep.bound;
  }
  return off + end;
}

// `stream.sentHeaders`/`req.sentHeaders`: message sent, not the caller's object. node
// copies into a null-proto map, fills pseudo-headers (prepareResponseHeadersObject,
// internal/http2/core.js:2677; prepareRequestHeadersObject/Array,
// internal/http2/util.js:717/:627), folds flat-array pairs (repeated name becomes
// array, core.js:2225-2254). Live node: keys keep spelling/order, ':status' coerced
// NUMBER even for '201', `date` last, missing request pseudo-headers :method,
// :authority, :scheme, :path appended for object, PREPENDED for array. Built on read
// (node copies eagerly for its serializer; h2lean would pay for an unasked map).
// Caller object never mutated — node's array path unshifts onto it, the one difference left.
function foldPairs(src, view) {
  for (let i = 0; i + 1 < src.length; i += 2) {
    const key = src[i];
    const value = src[i + 1];
    const had = view[key];
    if (had === undefined) {
      view[key] = value;
    } else if (Array.isArray(had)) {
      had.push(value);
    } else {
      view[key] = [had, value];
    }
  }
}

function copyOwn(src, view) {
  if (src === null || typeof src !== 'object') {
    return;
  }
  for (const key in src) {
    if (Object.hasOwn(src, key)) {
      view[key] = src[key];
    }
  }
  // node's object path assigns the symbol unconditionally (core.js:2697), so the key is
  // there with an undefined value when the application marked nothing sensitive.
  view[KSensitiveHeaders] = src[KSensitiveHeaders];
}

function responseView(src, status, date) {
  const view = nullProto();
  if (Array.isArray(src)) {
    let sawStatus = false;
    for (let i = 0; i + 1 < src.length; i += 2) {
      if (lowerName(src[i]) === ':status') {
        sawStatus = true;
        break;
      }
    }
    if (!sawStatus) {
      view[':status'] = status;
    }
    foldPairs(src, view);
    if (src[KSensitiveHeaders] !== undefined) {
      view[KSensitiveHeaders] = src[KSensitiveHeaders];
    }
    // node's sentHeaders getter for an array response folds the caller's raw
    // pairs as-is (core.js:2230-2245): a caller-supplied ':status' keeps its
    // string value. The numeric resolved status is only inserted above when
    // the array omitted it; overwriting here would lose that value.
  } else {
    copyOwn(src, view);
    // The object path stores node's *prepared* map, whose ':status' was coerced
    // to a number (core.js:2700). h2lean's source is the caller's object, so
    // coerce it here to the same numeric value.
    view[':status'] = status;
  }
  if (date !== undefined && view.date === undefined) {
    view.date = date;
  }
  return view;
}

function requestView(src, scheme, authority) {
  const view = nullProto();
  if (Array.isArray(src)) {
    let method;
    let protocol;
    let sawAuthority = false;
    let sawScheme = false;
    let sawPath = false;
    for (let i = 0; i + 1 < src.length; i += 2) {
      const key = src[i];
      if (key[0] !== ':') {
        continue;
      }
      const name = lowerName(key);
      if (name === ':method') {
        method = src[i + 1];
      } else if (name === ':protocol') {
        protocol = src[i + 1];
      } else if (name === ':authority') {
        sawAuthority = true;
      } else if (name === ':scheme') {
        sawScheme = true;
      } else if (name === ':path') {
        sawPath = true;
      }
    }
    if (method === undefined) {
      view[':method'] = 'GET';
    }
    // node's `host` test on the array form reads a property of the array object, not a pair
    // (util.js:668), so a 'host' field inside the pairs does not suppress ':authority'.
    if (method !== 'CONNECT' || protocol !== undefined) {
      if (!sawAuthority && src.host === undefined) {
        view[':authority'] = authority;
      }
      if (!sawScheme) {
        view[':scheme'] = scheme;
      }
      if (!sawPath) {
        view[':path'] = '/';
      }
    }
    foldPairs(src, view);
    if (src[KSensitiveHeaders] !== undefined) {
      view[KSensitiveHeaders] = src[KSensitiveHeaders];
    }
    return view;
  }
  copyOwn(src, view);
  if (view[':method'] === undefined) {
    view[':method'] = 'GET';
  }
  if (view[':method'] !== 'CONNECT' || view[':protocol'] !== undefined) {
    if (view[':authority'] === undefined && view.host === undefined) {
      view[':authority'] = authority;
    }
    if (view[':scheme'] === undefined) {
      view[':scheme'] = scheme;
    }
    if (view[':path'] === undefined) {
      view[':path'] = '/';
    }
  }
  return view;
}

// nghttp2's receive-side field-value filter, measured off a live v26.12.1
// binary with byte-level blocks: control octets and
// DEL always drop the whole field on both halves; leading/trailing SP or HTAB
// drops it only while strictFieldWhitespaceValidation is on (only an explicit
// boolean false relaxes). Inner SP/HTAB and high bytes stay, and the stream
// survives either verdict. `flags` is the parallel never-indexed bit array.
const VALUE_EDGE_WS_RE = /^[\t ]|[\t ]$/;
function filterFieldValues(fields, count, flags, strict) {
  let write = 0;
  let flagWrite = 0;
  let outFlags = flags;
  for (let read = 0; read < count; read += 2) {
    const value = fields[read + 1];
    if (hasBadValueByte(value) || (strict && VALUE_EDGE_WS_RE.test(value))) {
      // The cached flags array is shared with the shape cache; copy it only if
      // a dropped field makes the copy necessary, never on the clean path.
      if (flags !== null && outFlags === flags) {
        outFlags = flags.slice(0, flagWrite);
      }
      continue;
    }
    fields[write] = fields[read];
    fields[write + 1] = value;
    if (outFlags !== null) {
      outFlags[flagWrite] = flags[read >> 1];
      flagWrite++;
    }
    write += 2;
  }
  return { count: write, flags: outFlags };
}

// A peer's content-length promise on an inbound response, read off the decoded flat
// field list. RFC 9110 8.6 is 1*DIGIT; a malformed or inexact value is no usable promise
// here (the header validator decides what to do with it). -1 means "no promise".
// RFC 9110 6.4.1: 1xx and 304, and a response to HEAD, carry no content. nghttp2 does not
// compare their content-length with the received octets, even when the peer sends DATA or
// promises more than zero (measured v26.15.0, raw peer and live server). 204 is NOT in that
// set: a nonzero promise on a 204 is a stream PROTOCOL_ERROR on node, so it stays checked.
const CL_DIGITS_RE = /^[0-9]+$/;
function responseContentLength(fields, count, status, head) {
  if (head || (status >= 100 && status < 200) || status === 304) {
    return -1;
  }
  for (let i = 0; i < count; i += 2) {
    if (fields[i] === 'content-length') {
      const value = fields[i + 1];
      if (!CL_DIGITS_RE.test(value)) {
        return -1;
      }
      const n = Number(value);
      return Number.isSafeInteger(n) ? n : -1;
    }
  }
  return -1;
}

module.exports = { block, encode, parse, prepare, writePrepared, capOf, boundOf,
  nullProto, isFieldName, trimName, lowerName,
  nameCacheSize, neverNames, sensitiveList, validateSensitive,
  CONNECTION_SPECIFIC, illegalConnectionField,
  KSensitiveHeaders, SINGLE_VALUE_FIELDS, OUTBOUND_SINGLE_VALUE_FIELDS,
  filterFieldValues, hasBadValueByte, VALUE_BAD_RE, VALUE_EDGE_WS_RE, responseContentLength,
  sent, responseView, requestView };

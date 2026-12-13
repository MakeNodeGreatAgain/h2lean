// Response/trailer header validation and HPACK block construction.
//
// The optimisation that matters here is granularity: encoding one field line at a
// time costs a key string plus a Map lookup each, while encoding the *whole block*
// once and memcpy-ing it is nearly free (OPTIMIZATION.md item 6). So the cache
// is keyed by the identity of the caller's headers object and holds the finished
// HPACK bytes.
//
// That is only sound when the object cannot change underneath us, so caching is
// restricted to frozen objects (Object.isSealed is not enough: sealed objects still
// allow a value to be reassigned). Non-frozen objects are encoded fresh on every call,
// exactly like node does. And because the encoder keeps an HPACK dynamic table, the
// bytes also depend on the connection they go out on: the cache lives on the session.
'use strict';

const { Encoder } = require('./hpack');
const { copyInto } = require('./frames');
const { sensitiveHeaders: KSensitiveHeaders } = require('node:http2');

// A header map with no prototype.
//
// The prototype is taken away after the object is built rather than never set,
// because V8 keeps such an object in fast-properties mode, where the stores and
// the keyed reads cost less than on a dictionary-mode one (OPTIMIZATION.md item 4;
// the measured numbers live there, not here).
//
// The prototype still has to be null: a field named "__proto__" must become an
// ordinary field and not a write to the map's prototype, and a map that keeps
// Object.prototype would answer "constructor" or "toString" for a field that
// was never set -- two readers of one map disagreeing about what it carries.
// node's own header objects are { __proto__: null } literals
// (internal/http2/util.js, toHeaderObject), and the two shapes are
// indistinguishable from the outside: same prototype, same enumeration order,
// same JSON, same freeze behaviour (bench/micro/nullproto-semantics.js).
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

// Encoded bytes for one response, reused between calls. The encoder that fills it
// belongs to the session (lib/server/Http2ServerSession.js), because a dynamic table
// is per-connection state, so nothing on this path is shared between sessions.
// The server path does not touch this buffer: prepare()/writePrepared() write straight
// into the session's staging buffer (OPTIMIZATION.md item 68), including the refused
// PUSH_PROMISE response, which is parsed but never encoded. block() survives for the
// tests and microbenches that need a standalone block and exercise the block cache. A
// caller must finish with that view before the next block() call rewrites the scratch.
let scratch = Buffer.allocUnsafe(4096);

const isToken = /^[!#$%&'*+\-.^_`|~0-9A-Za-z]+$/;
// Whether a field name is legal depends only on its characters, so the names already
// accepted are remembered and the regex is not run again for them (OPTIMIZATION.md
// item 7), which a compat
// response pays for every header it sends because its header object is not frozen
// and cannot be cached.
// Bounded: an application that reflects untrusted input into header names would
// otherwise grow the cache for the life of the process, and a name that is new to a
// full cache costs the regex and nothing else -- the same as before this existed.
// A Set rather than an object: 'constructor' and '__proto__' must not be special, and
// the object form is the slower one (OPTIMIZATION.md item 7).
const VALID_NAMES = new Set();
const VALID_NAMES_MAX = 1024;

// The fields node's toHeaderObject (internal/http2/util.js, kSingleValueFields) reads
// as a single value INBOUND in BOTH directions: a second copy on the wire is IGNORED
// and the first copy stays the value the application sees (lib/server/Http2ServerSession.js _toObject and
// lib/client/Http2ClientSession.js _toObject). Outbound single-value refusal uses
// OUTBOUND_SINGLE_VALUE_FIELDS below. Cookie and set-cookie are NOT in the set,
// measured on v26.12.1 by putting duplicate lines on the wire and reading the header
// object back (test/share-headers.test.js): cookie joins with "; " and set-cookie
// accumulates into one array. Why node keeps one copy of these fields inbound:
// whatever sits behind the server translates them into HTTP/1.1 lines, and that
// translator also takes the first copy -- a joined value would be a value no
// downstream reader agrees with, the CVE-2020-8287 shape. content-encoding left this
// set on v26.14.0 (node PR #67184 / issue #67151): it is a list field (RFC 9110 8.4)
// whose lines combine in order (RFC 9110 5.3), so the application and a translator
// that joins them agree and the first-copy rationale does not apply. Both directions
// were measured with duplicate lines on live 22.24.0, 24.24.0, 26.13.1, 26.14.0 and
// 26.15.0, three rounds each (tools/probe-ce-join.js); 26.13.1 keeps the first copy,
// 26.14.0 and 26.15.0 join with ", ". The set is consulted only on the duplicate
// branch of _toObject, so a request without repeats pays nothing; the pseudo-headers
// and content-length sit here for parity although the inbound validator refuses their
// duplicates before _toObject ever runs.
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

// Outbound refusal set. node v26.14.0 removed HTTP2_HEADER_CONTENT_ENCODING
// from kSingleValueFields (internal/http2/util): an array-valued content-encoding
// is written as repeated field lines by request() and respond() at every
// strictSingleValueFields setting, and the synchronous refusal is gone. Measured
// off live 26.13.1, 26.14.0 and 26.15.0, three runs per binary
// (test/upstream/content-encoding.test.js, test/upstream/util-headers-list.test.js).
// The inbound set above dropped it too at the same boundary, so the two have the
// same membership now; this set stays separate so the outbound rule keeps its name.
const OUTBOUND_SINGLE_VALUE_FIELDS = new Set(SINGLE_VALUE_FIELDS);

// RFC 9113 8.2.1: a field name is a token, and it is lower case. The token check is not
// cosmetic -- a name carrying CR, LF or NUL is how one header becomes two *lines* again
// once a proxy translates this connection to HTTP/1.1, which is the class of CVE-2020-8287
// (Node.js read one of two copies of a field and ignored the other, and the same split
// happens when a separator is smuggled inside a field). Refusing the name here, before a
// single octet is produced, is the whole mitigation: the application cannot build a header
// that a downstream reader would parse differently. RFC 9113 10.3 calls out exactly this
// HTTP/2-to-HTTP/1.1 translation risk as the reason the rules are strict.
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

// A field name in the form the wire wants it.
//
// Two shapes, and they are not the same one: the compat layer's name is
// trimmed and lower case (node's compat layer does `name.trim().toLowerCase()`,
// internal/http2/compat.js), the encoder's is lower case alone (node's
// buildNgHeaderString does `key.toLowerCase()`, internal/http2/util.js).
//
// Both are cached. A name that is already in the wanted shape costs nothing to
// produce -- trim() and toLowerCase() return the very same string object --
// so what is left is the call itself -- a Map lookup beats the two calls it
// replaces (OPTIMIZATION.md item 8).
//
// Bounded, and it never evicts, like VALID_NAMES above: the names come from
// application code, and an application that reflects untrusted input into
// header names would otherwise grow the cache for the life of the process.
// The bound is the answer to that, and a better one than a periodic reset: a
// reset needs a timer (a live handle) and throws away the hot entries, while
// the bound caps the damage and keeps what is hot. A name that is new to a
// full cache costs the lookup and the normalisation, which is what a hit
// costs anyway.
//
// The miss is the expensive direction, and the insert into a growing Map is what
// makes it so (OPTIMIZATION.md item 8). So the cache pays for the names an application
// writes as literals, whose hash V8 computes once and keeps in the string, and it
// loses for the names it builds fresh every time.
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

// RFC 9113 8.2: a field value may not contain NUL, LF or CR (HTAB is allowed), and no
// other control character -- the same injection class as the name check above, seen from
// the value side. It is also what makes a value safe to use as a map key: the encoder's
// byte cache is keyed by the name and then by the value (lib/hpack.js), so the two are
// never concatenated and no separator can be spoofed -- but a key shape that does
// concatenate them would need this check to stay.
//
// The class is the one nghttp2 applies to an INBOUND value, measured against a live
// node server (bench/micro/probe-value-matrix.js): every control character but HTAB, and DEL.
// A field whose value carries one is ignored (NGHTTP2_ERR_IGN_HTTP_HEADER) and the
// stream lives -- the request is served, without the field.
//
// The OUTBOUND check is h2lean's own, and stricter than node's: node does not look at
// an outbound value at all and puts a CR on the wire (bench/micro/probe-out-value-matrix.js --
// every one of the fifteen characters tried is accepted, and the CR arrives in the
// HEADERS frame). Refusing here is the mitigation the CVE-2020-8287 class needs: the
// value never becomes an octet, so a translator behind this server cannot read it
// differently than we do. It costs an application that sets such a value a refusal
// node does not make.
const badValue = /[\u0000-\u0008\u000a-\u001f\u007f]/;

// The strict-single-value scratch for parse(): one array for the whole module,
// cleared at entry and never held across a call -- parse() is synchronous and
// runs no callback, so no call can observe another's list. The shape is node's
// own (buildNgHeaderString checks a lazily-grown array inline in its one pass,
// internal/http2/util.js) and the one the client's request() carries
// (lib/client/Http2ClientSession.js, OPTIMIZATION.md item 36). Measured honestly: at the
// granularity parse() acts on, the swap from a per-call Set is inside the noise
// -- item 36's win came from removing request()'s second pass over the flat
// list, which parse() never had; the component costs are in OPTIMIZATION.md
// item 37. It is kept for the shape parity, not for speed
// (bench/micro/parse-singles.js).
// Reassigned, not length-cleared: `length = 0` right-trims the backing store so the
// next fill re-grows it, and the fresh allocation measures cheaper on both time and,
// at the sizes this sees, GC (OPTIMIZATION.md item 38).
let singlesSeen = [];

// Kept as a Set: at five names the shape of the operation decides it, not the
// size (OPTIMIZATION.md item 10).
// RFC 9113 8.2.2 forbids these on an HTTP/2 connection: they are hop-by-hop in HTTP/1.1,
// so sending one would either be ignored by the peer (a lie to the application) or
// forwarded by a downstream translator (CVE-2020-8287's class: two readers, one field).
const CONNECTION_SPECIFIC = new Set(['connection', 'keep-alive', 'proxy-connection',
  'transfer-encoding', 'upgrade', 'http2-settings']);

// node's isIllegalConnectionSpecificHeader (internal/http2/util.js:590-604): the six
// names above are always refused, while `te` is allowed only when its value is the
// exact string 'trailers' -- an array is not that string and is refused too.
function illegalConnectionField(key, value) {
  return CONNECTION_SPECIFIC.has(key) || (key === 'te' && value !== 'trailers');
}

// The names of the field lines that arrived as never-indexed HPACK literals,
// one entry per delivered line, duplicates and arrival order kept. node hangs
// this under its `sensitiveHeaders` symbol on every inbound header object --
// stream headers, compat req.headers, trailers, client responses -- and always
// allocates a fresh array, [] when no line was never-indexed, so the
// application may mutate it without touching any other request's list
// (toHeaderObject in internal/util.js, measured on node v26.12.1). `flags` is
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

// node's internal/errors.js gives these codes fixed classes; most of this module's
// validation errors are plain Error, so callers opt into node's class explicitly rather
// than changing the helper's default for every other site.
function httpError(code, msg, Ctor = Error) {
  const err = new Ctor(msg);
  err.code = code;
  return err;
}

// node adds a `date` header to every response unless the application set one or
// turned sendDate off. The value only changes once a second, so it is cached -- and
// the cache is invalidated by a one-shot unref'd timer rather than compared against
// the clock on every call, which is what node's own HTTP/1.1 date cache does
// (internal/http; OPTIMIZATION.md item 9 for the measurements). An idle server holds
// no timer at all; a refresh happens on the next response after the boundary, which
// can be a little late if the loop was busy -- exactly as in node.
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
// The two lists are flat: a field line is three slots in one array, not an array of
// its own. The compat API parses the headers of every response, and a response with
// five headers used to allocate five arrays plus the two lists that hold them; the
// flat form allocates the two lists and nothing else, and the loops that read them
// need no iterator.
// `info` marks the informational (1xx) block that additionalHeaders() sends: node applies
// a different status rule and different error codes there, and it generates no date for it.
function parse(headers,
  { trailer = false, sendDate = false, info = false, strict = true, request = false } = {}) {
  if (headers === null || typeof headers !== 'object') {
    throw httpError('ERR_HTTP2_INVALID_HEADER_VALUE', 'headers must be an object');
  }
  const neverSet = headers[KSensitiveHeaders];
  // Inserted in one loop, not new Set(neverSet.map(...)): the map's intermediate array
  // and its closure are one allocation each per sensitive response, measured at
  // bench/micro/parse-singles.js.
  let neverList = null;
  if (Array.isArray(neverSet) && neverSet.length > 0) {
    neverList = new Set();
    for (let i = 0; i < neverSet.length; i++) {
      neverList.add(lowerName(neverSet[i]));
    }
  }

  const pseudo = [];
  const fields = [];
  let status;
  let hasDate = false;
  let sawStatus = false;
  // The flat array is the other shape node's buildNgHeaderString accepts from
  // prepareRequestHeadersObject / prepareRequestHeadersArray (internal/http2/util.js):
  // the client's request() has always taken one, and respond() takes one too --
  // measured: respond([':status', 200, 'x-a', '1']) serves like the object form. The
  // pair loop runs by twos and skips an empty name and an absent value.
  const flat = Array.isArray(headers);
  const keys = flat ? headers : Object.keys(headers);
  // node's strict-single-value rule (options.strictSingleValueFields, default on,
  // validateSessionOptions in internal/http2/core.js): a field in
  // OUTBOUND_SINGLE_VALUE_FIELDS may appear once and carry at most one value. request()
  // and respond() both throw ERR_HTTP2_HEADER_SINGLE_VALUE synchronously for a repeated
  // copy -- regular field or pseudo-header alike -- or for a multi-element array on
  // one, before any stream or octet exists. content-encoding dropped out of this
  // check on v26.14.0 (measured); the inbound path joins its repeated lines.
  // The singles walk stays in field order, so the first problem in the caller's order
  // is the one reported.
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
      // node coerces with `statusCode | 0` -- not Number(), and not a range check on the
      // string: '200.5' is 200, 1.9 is 1, 'abc' is 0. Both paths then add their own rule,
      // measured against a live node server:
      //   respond():            0 becomes 200, anything outside 200..599 throws
      //                         ERR_HTTP2_STATUS_INVALID (core.js:2700 and 2747), so 103
      //                         and 600 are refused here although this used to accept both;
      //   additionalHeaders():  101 is ERR_HTTP2_STATUS_101 and every other value outside
      //                         100..199 is ERR_HTTP2_INVALID_INFO_STATUS (core.js:3268-3274).
      // The value that goes on the wire is the coerced one, which is why :status is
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

  // A response without :status is not an error in node: the same function that adds the
  // date does `statusCode | 0 || HTTP_STATUS_OK`, so a missing (or NaN-ish) status
  // answers 200. Measured: respond({'x-a': 1}) arrives as :status 200 with a date, where
  // this used to throw. An informational block has no such default -- node validates a
  // :status only if the application put one there -- and trailers have no status at all.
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
  // node's rule (`internal/http2/core.js:2702`) is: no date when the application already
  // set one, none when options.sendDate says so, and no status condition at all -- because
  // respond() cannot carry a 1xx in the first place (node rejects :status 103 with
  // ERR_HTTP2_STATUS_INVALID), and an informational block goes through additionalHeaders(),
  // which asks for no date. Appended last, because that is where node's respond() puts it
  // and header order is visible on the wire.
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
  if (badValue.test(v)) {
    throw httpError('ERR_HTTP2_INVALID_HEADER_VALUE', `invalid value "${v}" for header "${key}"`);
  }
  return v;
}

// What the block just built resolved to, for `stream.sentHeaders`: the ':status' that went
// out and the `date` this module generated for it (undefined when the block carries none,
// when the application supplied its own, or when sendDate was off). A module-level result
// slot like frames.js's, written in place and read by respond() immediately after block()
// returns, so the value reported is the value that left -- including on a cache hit, where
// the entry carries it and no parse runs. `bound` is the same shape of result for the
// outbound size estimate below.
const sent = { status: 0, date: undefined, bound: 0 };

// The HPACK bytes for one HEADERS payload. The encoder carries a dynamic table, which
// is per-connection state, so the block cache lives on the session and is stamped with
// the table's epoch: cached bytes may name an index that a later insertion moved.
// The returned Buffer is a view into a shared scratch block: valid until the
// next call to block(), which is why every caller copies it immediately.
function block(headers, opts, session) {
  const sendDate = !!(opts && opts.sendDate);
  const enc = session._encoder;
  // The second the generated date belongs to, or -1 when the block carries none. A
  // `date` block is cached for its own second and no longer: the value cannot change
  // inside it, and across a boundary the entry has to be rebuilt rather than repeated.
  const stamp = sendDate ? touchDate() : -1;
  // A block carrying a pending size update is never cached: the announcement has to reach
  // the peer with the next block rather than be swallowed by a cache hit (RFC 7541 6.3).
  const cacheable = Object.isFrozen(headers) && enc.pendingSize === null;
  if (cacheable) {
    const hit = session._blocks.get(headers);
    if (hit !== undefined && hit.epoch === enc.epoch && hit.stamp === stamp) {
      sent.status = hit.status;
      sent.date = hit.date;
      sent.bound = hit.bound;
      return hit.bytes;
    }
  }

  const parsed = parse(headers,
    { trailer: !!(opts && opts.trailer), sendDate, info: !!(opts && opts.info),
      strict: session._strictSingle });
  sent.status = parsed.status;
  sent.date = parsed.genDate;

  // A shape reaches its final form over two or three responses, the way any HPACK
  // encoder warms up: the first sends a line as a literal and remembers it, the second
  // inserts it, the third references it. Only the last form is stable enough to cache,
  // so a build that moved the table (`epoch`) or left a line pending promotion
  // (`unsettled`) is re-encoded next response instead. Building twice in one call is
  // not an option: the discarded bytes were the ones that performed the insertion, and
  // dropping them would leave our table ahead of the peer's -- a desynchronisation the
  // peer can only report as COMPRESSION_ERROR.
  const epoch = enc.epoch;
  // The announcement goes in front of the block, in the same buffer: the old form was
  // Buffer.concat([update, out]) -- a second allocation, a copy of the whole block and a
  // temporary array, on the one path where the peer changed the table size. Reserve the
  // largest 5-bit-prefix announcement before writing so encodeAt() cannot move the
  // scratch under it, then let takeSizeUpdateInto() consume the pending change and use
  // its exact length as the block's start offset. The client does the same in its own
  // _encodeRequest (lib/client/Http2ClientSession.js).
  const need = capOf(parsed, 5);
  if (scratch.length < need) {
    scratch = Buffer.allocUnsafe(need);
  }
  const at = enc.takeSizeUpdateInto(scratch, 0);
  const end = encodeAt(parsed, enc, at);
  if (cacheable && enc.epoch === epoch && !enc.unsettled) {
    // a cached block has to outlive the scratch, so only the cached path copies --
    // allocUnsafe, not Buffer.from(subarray): at the sizes a response block has the
    // pool copy is the cheaper allocation (OPTIMIZATION.md item 18)
    const bytes = Buffer.allocUnsafe(end - at);
    copyInto(bytes, 0, scratch, at, end);
    session._blocks.set(headers,
      { bytes, epoch: enc.epoch, stamp, status: parsed.status, date: parsed.genDate,
        bound: sent.bound });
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
function encodeAt(parsed, enc, at, dst, base) {
  dst = dst === undefined ? scratch : dst;
  base = base === undefined ? 0 : base;
  enc.unsettled = false;
  const pseudo = parsed.pseudo;
  const fields = parsed.fields;
  const cap = capOf(parsed, at);
  sent.bound = boundOf(parsed);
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

// nghttp2_hd_deflate_bound (nghttp2_hd.c) is `12 + 6*2*nvlen + sum(namelen+valuelen)`:
// the 12 is two possible 6-octet table-size updates, the 6*2 the two literal length
// prefixes per field. It counts the string lengths node handed down, not the UTF-8
// octets the encoder writes -- measured on v26.12.1: n 'é' (2 octets) and n '€' (3)
// hit the same boundary as n 'X'. The caller adds the per-frame-kind `additional`.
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

// The cache-hit plan has no getters to read on the way to writePrepared(), so unlike
// the parse path it cannot be re-entered between prepare() and writePrepared(). Keep
// one object and fill it in place: block()'s cache hit returns hit.bytes without
// allocating, so the direct-write path does not pay for a plan object there either.
let hitPlan = null;

// Two-phase form of block() for a caller that owns the destination buffer (the
// session's single scratch). prepare() reads the caller's header map -- including
// getters -- and returns everything needed to write; writePrepared() then touches
// only parsed values, so no reentrant call can move the destination under it.
// OPTIMIZATION.md item 68.
function prepare(headers, opts, session) {
  const sendDate = !!(opts && opts.sendDate);
  const request = !!(opts && opts.request);
  const enc = session._encoder;
  const stamp = sendDate ? touchDate() : -1;
  // A PUSH_PROMISE is one-shot: node never caches its block, and the request
  // pseudo-headers would otherwise share a cache key with a response's map.
  const cacheable = Object.isFrozen(headers) && enc.pendingSize === null && !request;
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
  const parsed = parse(headers,
    { trailer: !!(opts && opts.trailer), sendDate, info: !!(opts && opts.info),
      request, strict: session._strictSingle });
  sent.status = parsed.status;
  sent.date = parsed.genDate;
  // The size update is NOT consumed here: writePrepared() writes its octets into the
  // destination itself. Reserve the maximum the 5-bit prefix can need (the room
  // takeSizeUpdateInto() checks) so the encoder has room before a byte is written.
  const at = enc.pendingSize === null ? 0 : 5;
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
  return { headers, parsed, at, cacheable, stamp, epoch: enc.epoch,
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
  const end = encodeAt(prep.parsed, enc, at, dst, off);
  if (prep.cacheable && enc.epoch === prep.epoch && !enc.unsettled) {
    const bytes = Buffer.allocUnsafe(end - at);
    copyInto(bytes, 0, dst, off + at, off + end);
    session._blocks.set(prep.headers,
      { bytes, epoch: enc.epoch, stamp: prep.stamp, status: prep.status,
        date: prep.date, bound: prep.bound });
  }
  return off + end;
}

// The maps node hands back as `stream.sentHeaders` and `req.sentHeaders`: the message that
// went out, not the object the application passed in. node copies into a null-prototype map
// and fills the pseudo-headers itself (prepareResponseHeadersObject, internal/http2/core.js
// :2677; prepareRequestHeadersObject/Array, internal/http2/util.js:717/:627), and for a flat
// array its getter folds the pairs, a repeated name becoming an array of values
// (core.js:2225-2254). Measured on a live node server: keys keep the caller's spelling and
// order, ':status' is the coerced NUMBER even when '201' was passed, the generated `date`
// lands last, and a request's missing pseudo-headers are appended in the order :method,
// :authority, :scheme, :path for an object but PREPENDED in that order for an array.
// Built on read rather than in respond()/request(): node makes its copy eagerly because its
// serializer encodes from it, while h2lean encodes from the caller's object and would pay
// for a map nobody asks for. The caller's object is never mutated either way -- node's array
// path unshifts onto it, which is the one shape difference left here.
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
  const view = { __proto__: null };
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
  const view = { __proto__: null };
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
// binary with byte-level blocks (out/probe-raw-rules.js): control octets and
// DEL always drop the whole field on both halves; leading/trailing SP or HTAB
// drops it only while strictFieldWhitespaceValidation is on (only an explicit
// boolean false relaxes). Inner SP/HTAB and high bytes stay, and the stream
// survives either verdict. `flags` is the parallel never-indexed bit array.
const VALUE_BAD_RE = /[\u0000-\u0008\u000a-\u001f\u007f]/;
const VALUE_EDGE_WS_RE = /^[\t ]|[\t ]$/;
function filterFieldValues(fields, count, flags, strict) {
  let write = 0;
  let flagWrite = 0;
  let outFlags = flags;
  for (let read = 0; read < count; read += 2) {
    const value = fields[read + 1];
    if (VALUE_BAD_RE.test(value) || (strict && VALUE_EDGE_WS_RE.test(value))) {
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

module.exports = { block, encode, parse, prepare, writePrepared, capOf, boundOf,
  nullProto, isFieldName, trimName, lowerName,
  nameCacheSize, neverNames, CONNECTION_SPECIFIC, illegalConnectionField,
  KSensitiveHeaders, SINGLE_VALUE_FIELDS, OUTBOUND_SINGLE_VALUE_FIELDS,
  filterFieldValues, VALUE_BAD_RE, VALUE_EDGE_WS_RE,
  sent, responseView, requestView };

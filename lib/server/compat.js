// Compat layer: the http1-shaped (req, res) API over an HTTP/2 stream, matching
// node:internal/http2/compat (read via --expose-internals; frames confirmed against a
// live node server with tools/probe-wire.js).
//
// Deliberate differences from node, all loud rather than silent:
//   * req.pause()/resume() forwarded to the stream (onRequestPause/onRequestResume):
//     a paused request stops consumption and credit, as on node. Remaining difference:
//     h2lean's connection WINDOW_UPDATE releases ALL credit in one read batch (63488
//     octets measured) where node sends half-window steps, so the peer can send more
//     before the pause is observed (DIVERGENCES.md entry 21, test/compat-partial-credit.test.js).
//   * res.cork()/uncork() (writableCorked/writableHighWaterMark) delegate to the stream,
//     as node (`cork(){ this[kStream].cork(); }`). That cork is a counting stub, not
//     Writable's buffering cork (lib/Http2Stream.js): h2lean coalesces a sync burst into
//     one write() but sends while corked; node defers DATA until count 0. Cross-tick
//     deferral divergence inherited (test/cork-parity.test.js).
//   * res.write() returning false is honest backpressure; 'drain' when the send window reopens.
//   * res 'finish' = local half closed; h2lean at frame queue, node at stream close
//     (later). A peer-cut response reports 'finish' on both.
//   * teardown event order: node request ('end','aborted','close') before response
//     ('finish','close'); h2lean can put response 'finish' first, at end() not stream close.
//     Every event fires on both, sets equal (bench/micro/probe-teardown-order.js); only
//     order in the turn differs. 'end' vs 'aborted' is not fixed: it depends on whether
//     the peer's END_STREAM and reset arrive in one read or two; stacks order it differently.
//   * body pulled, not pushed: nothing read off the wire until the application consumes,
//     so an unread upload backpressures the sender (node same), not buffered here.
//   * shareHeaders:true: req.headers frozen, shared between requests with identical
//     header block, so req.url = ... / req.method = ... throw, not rewrite.
//   * compat handlers are not stream subscriptions: one dispatch (lib/Http2Stream.js,
//     emit()), so listenerCount('close') and friends report fewer than node, whose compat
//     subscribes (internal/http2/compat). Everything observable about events unchanged:
//     same handlers, order, arguments.
'use strict';

const { Readable, Stream } = require('node:stream');

const { nullProto, trimName } = require('../headers');
const { isolateAppCallback, isolateEmit2 } = require('../Readable');
const { kCompatSocket } = require('../Http2Stream');
const { NO_ERROR } = require('../frames');
const { Http2ServerStream } = require('./Http2ServerStream');
const { preshapeEvents } = require('../utils');

// Peer reset and app-started teardown reach _destroy with different args (sendRst true
// for the latter; session destroy sets session.destroyed first). node's request sees
// 'close' before queued EOF only for local teardown; a non-error peer reset delivers
// EOF first. Mark the local case while shapes are distinct. One wrapper at load, one
// boolean write on a destroying stream; per-request dispatch untouched.
const originalStreamDestroy = Http2ServerStream.prototype._destroy;
Http2ServerStream.prototype._destroy = function compatTrackedDestroy(code, sendRst, error, noSynth, peerRst) {
  const req = this._request;
  if (req !== undefined && (sendRst ||
      (this.session !== undefined && this.session.destroyed))) {
    req._localTeardown = true;
  }
  return originalStreamDestroy.call(this, code, sendRst, error, noSynth, peerRst);
};

// node's inbound trailers callback carries (trailers, flags, rawTrailers). Session hands
// the flat raw list over on this private event first: compat dispatch forwards one arg.
// Symbol.for keeps both modules in step without an extra session hot-path require.
const kCompatRawTrailers = Symbol.for('h2lean.compat.rawTrailers');

// node declares validation errors with a class (internal/errors.js): header/argument
// validation TypeError, status codes RangeError, stream-state plain Error.
// ERR_HTTP2_HEADERS_SENT stays an Error: h2lean's message differs from node's (written
// down) but the class caught is the same.
const TYPE_ERROR_CODES = new Set([
  'ERR_INVALID_ARG_TYPE',
  'ERR_INVALID_ARG_VALUE',
  'ERR_INVALID_HTTP_TOKEN',
  'ERR_HTTP2_INVALID_HEADER_VALUE',
  'ERR_HTTP2_INVALID_PSEUDOHEADER',
  'ERR_HTTP2_PSEUDOHEADER_NOT_ALLOWED'
]);
const RANGE_ERROR_CODES = new Set([
  'ERR_HTTP2_STATUS_INVALID',
  'ERR_HTTP2_INFO_STATUS_NOT_ALLOWED',
  'ERR_HTTP2_INVALID_INFO_STATUS'
]);
function err(code, msg) {
  const Ctor = RANGE_ERROR_CODES.has(code) ? RangeError
    : TYPE_ERROR_CODES.has(code) ? TypeError : Error;
  const e = new Ctor(msg);
  e.code = code;
  return e;
}

// node's compat req.socket/res.socket is a Proxy over the STREAM (a different handler
// from session.socket's core.js one): write/read/pause/resume throw; end/emit/destroy
// route to the stream; rest falls through to the transport socket. The stream reserves
// the slot at construction (kCompatSocket), so first read creates the Proxy and fills it;
// req/res share one object, and a handler that never reads it pays no allocation.
// Ported from node's proxySocketHandler (internal/http2/compat.js).
const NO_SOCKET_MANIPULATION = 'HTTP/2 sockets should not be directly manipulated (e.g. read and written)';
const compatSocketHandler = {
  has(stream, prop) {
    const ref = stream.session !== undefined ? stream.session._socket : stream;
    return (prop in stream) || (prop in ref);
  },
  get(stream, prop) {
    switch (prop) {
      case 'on':
      case 'once':
      case 'end':
      case 'emit':
      case 'destroy':
        return stream[prop].bind(stream);
      case 'writable':
      case 'destroyed':
        return stream[prop];
      case 'readable':
        return stream.destroyed ? false : stream.readable;
      case 'setTimeout': {
        const session = stream.session;
        return session !== undefined
          ? session.setTimeout.bind(session) : stream.setTimeout.bind(stream);
      }
      case 'write':
      case 'read':
      case 'pause':
      case 'resume':
        throw err('ERR_HTTP2_NO_SOCKET_MANIPULATION', NO_SOCKET_MANIPULATION);
      default: {
        const session = stream.session;
        const ref = session !== undefined ? session._socket : stream;
        const value = ref[prop];
        return typeof value === 'function' ? value.bind(ref) : value;
      }
    }
  },
  getPrototypeOf(stream) {
    const session = stream.session;
    return Reflect.getPrototypeOf(session !== undefined ? session._socket : stream);
  },
  set(stream, prop, value) {
    switch (prop) {
      case 'writable':
      case 'readable':
      case 'destroyed':
      case 'on':
      case 'once':
      case 'end':
      case 'emit':
      case 'destroy':
        stream[prop] = value;
        return true;
      case 'setTimeout': {
        const session = stream.session;
        if (session !== undefined) {
          session.setTimeout = value;
        } else {
          stream.setTimeout = value;
        }
        return true;
      }
      case 'write':
      case 'read':
      case 'pause':
      case 'resume':
        throw err('ERR_HTTP2_NO_SOCKET_MANIPULATION', NO_SOCKET_MANIPULATION);
      default: {
        const session = stream.session;
        const ref = session !== undefined ? session._socket : stream;
        ref[prop] = value;
        return true;
      }
    }
  }
};

function compatSocket(stream) {
  let proxy = stream[kCompatSocket];
  if (proxy === null) {
    proxy = new Proxy(stream, compatSocketHandler);
    stream[kCompatSocket] = proxy;
  }
  return proxy;
}

// node's Link validation for writeEarlyHints (internal/validators.js:528-583, v26.12.1):
// a string, or strings joined with ', ', matching `</...>; params` (node's linkValueRegExp).
// Else -- including undefined (hints with no link) -- ERR_INVALID_ARG_VALUE; empty array
// yields '' and sends nothing.
const linkValueRegExp = /^(?:<[^>\r\n]*>)(?:\s*;\s*[^;"\s]+(?:=(")?[^;"\s]*\1)?)*$/;
// node's ERR_INVALID_ARG_VALUE formats with util.inspect (internal/errors.js:1485), not
// ERR_INVALID_ARG_TYPE's determineSpecificType wording -- `Received 5`, `Received 'x'`,
// `Received undefined`.
const { inspect } = require('node:util');
function invalidLinkValue(value) {
  return err('ERR_INVALID_ARG_VALUE',
    'The argument \'hints\' must be an array or string of format ' +
    '"</styles.css>; rel=preload; as=style". Received ' + inspect(value));
}
function validateLinkHeaderValue(hints) {
  if (typeof hints === 'string') {
    if (!linkValueRegExp.test(hints)) {
      throw invalidLinkValue(hints);
    }
    return hints;
  }
  if (Array.isArray(hints)) {
    let result = '';
    for (let i = 0; i < hints.length; i++) {
      const link = hints[i];
      if (typeof link !== 'string' || !linkValueRegExp.test(link)) {
        throw invalidLinkValue(link);
      }
      result += link;
      if (i !== hints.length - 1) {
        result += ', ';
      }
    }
    return result;
  }
  throw invalidLinkValue(hints);
}

// node validates a header name before normalising it. Every name-taking accessor calls
// validateString(name, 'name') first (internal/http2/compat.js: setTrailer 581, getHeader
// 596, hasHeader 618, removeHeader 623, setHeader 639, appendHeader 663), which throws
// ERR_INVALID_ARG_TYPE for non-strings (internal/validators.js:165). Live node
// (bench/micro/probe-nonname.js): six accessors refuse a number with
//   The "name" argument must be of type string. Received type number (123)
// and accept the same name as a string. Coercing instead was a silent divergence: the
// intended and wire names differed, with no notice.
//
// TypeError with a code, as node's (internal/errors.js:1413).
function checkName(name) {
  if (typeof name !== 'string') {
    const e = new TypeError(
      `The "name" argument must be of type string. Received ${describeType(name)}`);
    e.code = 'ERR_INVALID_ARG_TYPE';
    throw e;
  }
}

// node warns once per process for a status message, read/written/passed to writeHead
// (internal/http2/compat.js:75,112). UnsupportedWarning with node's exact text; round
// trip and wire bytes unaffected.
let statusMessageWarned = false;
function statusMessageWarn() {
  if (!statusMessageWarned) {
    process.emitWarning(
      'Status message is not supported by HTTP/2 (RFC7540 8.1.2.4)',
      'UnsupportedWarning');
    statusMessageWarned = true;
  }
}

// node's isConnectionHeaderAllowed/connectionHeaderMessageWarn
// (internal/http2/compat.js:122-137): a `connection` accessor with any value other than
// the exact string 'trailers' warns once per process and the field is dropped before wire.
let connectionHeaderWarned = false;
function connectionHeaderWarn() {
  if (!connectionHeaderWarned) {
    process.emitWarning(
      'The provided connection header is not valid, ' +
      'the value will be dropped from the header and ' +
      'will never be in use.',
      'UnsupportedWarning');
    connectionHeaderWarned = true;
  }
}
function isConnectionHeaderAllowed(name, value) {
  return name !== 'connection' || value === 'trailers';
}

// Frozen writeHead objects: node copies its normalized map at writeHead time
// (Symbol(headers)), so public getters see normalized names plus ':status' as a number
// and no date, and a later private write to that map cannot change the wire (v26.15.0).
// Pass a frozen view of our own normalized map to stream.respond() so session._blocks,
// keyed by object identity, hits on repeat responses instead of parsing and encoding the
// same block every time (OPTIMIZATION.md item 6). Memoized by (app object, status):
// ':status' belongs to the wire block, so a key on the app object alone would replay the
// first status. Static statuses (200/204/206/304/400/404/500) leave the HPACK table
// untouched; any other status inserts an entry and moves the epoch, which prepare()'s
// epoch check already uses to invalidate the cached bytes. Validation stays in the
// _setHeader fold, and prepare() runs parse() on a cache miss.
const frozenViews = new WeakMap();
function frozenWriteHeadView(headers, statusCode, normalized) {
  let byStatus = frozenViews.get(headers);
  if (byStatus === undefined) {
    byStatus = new Map();
    frozenViews.set(headers, byStatus);
  }
  let view = byStatus.get(statusCode);
  if (view === undefined) {
    view = Object.freeze({ ...normalized });
    byStatus.set(statusCode, view);
  }
  return view;
}

// node's one header check for every name/value accessor (internal/http2/compat.js:82).
// The five defined pseudo headers refused here; an unknown ':' name refused downstream by
// assertValidPseudoHeader as ERR_HTTP2_INVALID_PSEUDOHEADER. No token check deliberately:
// node's setHeader destroys the stream for a bad token rather than throwing.
const PSEUDO_HEADERS = new Set([':status', ':method', ':path', ':authority', ':scheme']);
function assertValidHeader(name, value) {
  if (typeof name !== 'string' || name === '' || name.includes(' ')) {
    throw err('ERR_INVALID_HTTP_TOKEN', `Header name must be a valid HTTP token ["${name}"]`);
  }
  if (PSEUDO_HEADERS.has(name)) {
    throw err('ERR_HTTP2_PSEUDOHEADER_NOT_ALLOWED', 'Cannot set HTTP/2 pseudo-headers');
  }
  if (name.charCodeAt(0) === 58) { // ':'
    throw err('ERR_HTTP2_INVALID_PSEUDOHEADER',
      `"${name}" is an invalid pseudoheader or is used incorrectly`);
  }
  if (value === undefined || value === null) {
    throw err('ERR_HTTP2_INVALID_HEADER_VALUE', `Invalid value "${value}" for header "${name}"`);
  }
  if (!isConnectionHeaderAllowed(name, value)) {
    connectionHeaderWarn();
  }
}

// node's own token grammar (_http_common.js:216), not headers.js's isFieldName: that one
// writes the bounded process-wide VALID_NAMES cache on every new name, which a per-header
// compat path must not grow.
const HTTP_TOKEN = /^[!#$%&'*+\-.^_`|~0-9A-Za-z]+$/;

// node's wording for a wrong-typed value (internal/errors.js, determineSpecificType): the
// caught message says what node says.
function describeType(value) {
  if (value === null) {
    return 'null';
  }
  if (value === undefined) {
    return 'undefined';
  }
  switch (typeof value) {
    case 'number':
      if (value === 0) {
        return 1 / value === -Infinity ? 'type number (-0)' : 'type number (0)';
      }
      if (Number.isNaN(value)) {
        return 'type number (NaN)';
      }
      if (value === Infinity) {
        return 'type number (Infinity)';
      }
      if (value === -Infinity) {
        return 'type number (-Infinity)';
      }
      return `type number (${value})`;
    case 'bigint': return `type bigint (${value}n)`;
    case 'boolean': return `type boolean (${value})`;
    case 'symbol': return `type symbol (${String(value)})`;
    case 'function': return `function ${value.name}`;
    case 'object': {
      const name = value.constructor?.name;
      return typeof name === 'string' && name !== '' ? `an instance of ${name}` : 'an instance of Object';
    }
    case 'string': {
      // determineSpecificType truncates long strings, quoting with the delimiter that
      // does not occur in the value (internal/errors.js:1048).
      const str = value.length > 28 ? `${value.slice(0, 25)}...` : value;
      return str.includes("'") ? `type string (${JSON.stringify(str)})` : `type string ('${str}')`;
    }
    default: return `type ${typeof value}`;
  }
}

// node lets the application rewrite req.url/req.method. With shareHeaders the object
// belongs to every identical request, so the rewrite is refused loudly, not silently
// corrupting another request.
function assertWritable(headers) {
  if (Object.isFrozen(headers)) {
    throw err('ERR_H2LEAN_FROZEN_HEADERS',
      'req.headers is frozen because the server was created with shareHeaders:true');
  }
}

// ---- request ------------------------------------------------------------------

// Module-level handlers, `this` bound to the Http2Stream, so no closure per request.
// The stream keeps the only request reference, as node does under a symbol.
function onRequestData(chunk) {
  const req = this._request;
  if (req === undefined) {
    return;
  }
  // A Readable queues a chunk for an unknown time: what the session delivers is either a
  // view of a socket read or a buffer built for that frame alone; neither is recycled.
  if (req.push(chunk)) {
    // Flowing: the chunk left the compat request's buffer synchronously, so node's
    // kConsumeInbound releases its credit at this point (onStreamRead -> onStreamData).
    this._onBytesConsumed(Buffer.isBuffer(chunk) ? chunk.length : Buffer.byteLength(chunk));
    return;
  }
  // Application not keeping up: node stops replenishing the window here; doing the same
  // costs the sender, not our heap, so buffer nothing more until read() takes the bytes.
  this.pause();
}

// node's onRequestPause/onRequestResume (internal/http2/compat.js:168) forward compat flow
// state: pause() reaches streamOnPause's readStop(), resume() streamOnResume's readStart().
// A paused stream stops releasing credit for later bytes.
function onRequestPause() {
  const stream = this._stream;
  if (!this._closed && stream !== undefined && !stream.destroyed) {
    stream.pause();
  }
}

function onRequestResume() {
  const stream = this._stream;
  if (!this._closed && stream !== undefined && !stream.destroyed) {
    stream.resume();
  }
}

function onRequestEnd() {
  const req = this._request;
  if (req === undefined || req._ended) {
    return;
  }
  req._ended = true;
  req.push(null);
}

// node's onStreamError (internal/http2/compat.js:160, v26.12.1) is purposefully blank:
// compat errors are not forwarded to request/response. The subscription stays: a stream
// the application never listens to must not throw on an unhandled 'error'.
function onRequestError() {}

function onRequestAborted() {
  const req = this._request;
  if (req === undefined || req._closed) {
    return;
  }
  req._aborted = true;
  req.emit('aborted');
}

function onRequestRawTrailers(raw) {
  const req = this._request;
  if (req !== undefined) {
    this._rawTrailerFields = raw;
  }
}

function onRequestTrailers(trailers) {
  const req = this._request;
  if (req === undefined) {
    return;
  }
  // node's onStreamTrailers (internal/http2/compat.js:145) merges into the request's plain
  // object and spreads the flat raw pair list, in wire order, into rawTrailers.
  let t = req._trailers;
  if (t === undefined) {
    t = req._trailers = {};
  }
  Object.assign(t, trailers);
  const raw = this._rawTrailerFields;
  if (raw !== undefined) {
    let r = req._rawTrailers;
    if (r === undefined) {
      r = req._rawTrailers = [];
    }
    for (let i = 0; i < raw.length; i += 2) {
      r.push(raw[i], raw[i + 1]);
    }
    this._rawTrailerFields = undefined;
  }
  req.emit('trailers', trailers);
}

function onRequestClose() {
  const req = this._request;
  if (req === undefined || req._closed) {
    return;
  }
  req._closed = true;
  if (!req._ended) {
    req._ended = true;
    req.push(null);
  }
  // node dumps a body nobody read at stream close: "If the user didn't interact with incoming
  // data and didn't pipe it, dump it for compatibility with http1" (internal/http2/compat,
  // onStreamCloseRequest). Without it the request never reports 'end': a Readable nobody
  // reads never ends, and the EOF pushed above only reaches the app once it flows.
  if (!req._didRead) {
    req.resume();
  }
  // node's onStreamCloseRequest (internal/http2/compat.js:282) emits 'close' in the stream
  // close turn, before queued EOF reaches the reader, for local teardown or a reset with a
  // code. A peer NO_ERROR reset still delivers the owed EOF first (measured on 24 and 26),
  // so that shape keeps deferred close and readableEnded true; using the stream's own reset
  // code, not whether EOF happened to be emitted, keeps the rule when paths share a turn.
  if (req._localTeardown || this.rstCode !== NO_ERROR) {
    req.emit('close');
  } else {
    req._tick(emitCloseNT, req);
  }
}

function emitFinishNT(target) {
  target.emit('finish');
}

function emitCloseNT(target) {
  target.emit('close');
}

function onRequestTimeout() {
  const req = this._request;
  if (req !== undefined && !req._closed) {
    req.emit('timeout');
  }
}

// Compat handlers called by the stream (lib/Http2Stream.js) on emit, with the stream as
// `this`. Order is the subscriptions': request handler before response's for the three
// events both answer, both before application listeners.
function compatDispatch(name, arg) {
  switch (name) {
    case 'end':
      onRequestEnd.call(this, arg);
      break;
    case 'aborted':
      onRequestAborted.call(this, arg);
      // node's response 'aborted' handler is a no-op -- "non-op for now"
      // (internal/http2/compat, onStreamAbortedResponse). The stream's 'close' tears it
      // down, reporting 'finish' then 'close'; closing here would report 'close' without
      // 'finish', before the request's own 'close'.
      break;
    case kCompatRawTrailers:
      onRequestRawTrailers.call(this, arg);
      break;
    case 'trailers':
      onRequestTrailers.call(this, arg);
      break;
    case 'wantTrailers':
      onResponseTrailersReady.call(this);
      break;
    case 'close':
      onRequestClose.call(this, arg);
      onResponseClose.call(this, arg);
      break;
    case 'timeout':
      onRequestTimeout.call(this, arg);
      onResponseTimeout.call(this, arg);
      break;
    case 'drain':
      onResponseDrain.call(this, arg);
      break;
  }
}

class Http2ServerRequest extends Readable {
  constructor(stream) {
    super({ autoDestroy: false });
    this._stream = stream;
    // Stream's one tick route -- node's queue or lib/fast-tick.js' pump; compat's deferred
    // callbacks go through it.
    this._tick = stream._tick;
    // Request born at first read. The session builds it only for the 'stream' emit
    // (lib/server/Http2ServerSession.js accept path); otherwise _headers stays undefined
    // and _materialize() builds it from the stable field list -- a body-only handler
    // routing on req.url pays no per-request object (item 49). The four scanned values
    // come from one pass over that list at accept time.
    const eager = stream._requestHeaders;
    this._headers = eager;
    this._reqFields = stream._reqFields;
    this._reqSensitive = stream._reqSensitive;
    this._method = stream._reqMethod;
    this._path = stream._reqPath;
    this._rawHeaders = undefined;
    // node's request constructor uses a plain object for trailers (compat.js:323), unlike
    // null-prototype header maps; case variants merge into it, not made the request's map.
    // Built lazily on first read or first trailer instead of per request: most requests
    // carry none (bench/micro/micro-p7-compat.js, trailers arms: 25.2 -> 11.4 ns).
    this._trailers = undefined;
    this._rawTrailers = undefined;
    this._closed = false;
    this._ended = false;
    this._aborted = false;
    this._didRead = false;
    stream._request = this;
    // No 'data' listener here: see _read(). Eager attach would buffer every unread upload
    // and emit 'end' for bodies never asked for, neither of which node does.
    //
    // Other stream events not subscribed either: one dispatch call per event, subscriptions
    // an order of magnitude dearer per request (item 5; lib/Http2Stream.js, emit()). 'error'
    // stays a subscription: a stream the application never listens to must not throw on an
    // unhandled 'error'.
    stream._compatDispatch = compatDispatch;
    stream.on('error', onRequestError);
    this.on('pause', onRequestPause);
    this.on('resume', onRequestResume);
  }

  // Build from the stable field list once. Afterwards every getter reads the object: an
  // application writing req.headers directly must see the write through the other getters,
  // as when the object already existed.
  _materialize() {
    let h = this._headers;
    if (h === undefined) {
      h = this._stream.session._toObject(this._reqFields, this._reqFields.length,
        this._reqSensitive);
      this._headers = h;
      this._stream._requestHeaders = h;
    }
    return h;
  }

  get aborted() {
    return this._aborted;
  }

  get complete() {
    return this._aborted || this.readableEnded || this._closed || this._stream.destroyed;
  }

  get stream() {
    return this._stream;
  }
  get headers() {
    return this._materialize();
  }
  get rawHeaders() {
    let r = this._rawHeaders;
    if (r === undefined) {
      // Own copy: the field list is also the lazy build's source, so mutating rawHeaders
      // must not corrupt it. node's rawHeaders is the array built for this request alone.
      r = this._reqFields.slice();
      this._rawHeaders = r;
    }
    return r;
  }
  get trailers() {
    let t = this._trailers;
    if (t === undefined) {
      t = this._trailers = {};
    }
    return t;
  }
  get rawTrailers() {
    let r = this._rawTrailers;
    if (r === undefined) {
      r = this._rawTrailers = [];
    }
    return r;
  }

  get httpVersionMajor() {
    return 2;
  }
  get httpVersionMinor() {
    return 0;
  }
  get httpVersion() {
    return '2.0';
  }

  // node's IncomingMessage keeps its socket after the stream dies (only ServerResponse
  // drops it), so the proxy is returned unconditionally, cached on the stream from first
  // read: lazy, one object per stream.
  get socket() {
    return compatSocket(this._stream);
  }
  get connection() {
    return this.socket;
  }

  get method() {
    return this._headers !== undefined ? this._headers[':method'] : this._method;
  }
  set method(method) {
    // node's setter runs validateString(method, 'method') then ERR_INVALID_ARG_VALUE('method',
    // method) (internal/http2/compat.js:411). Both TypeError; message measured off the
    // binary, not paraphrased.
    if (typeof method !== 'string') {
      const e = new TypeError(
        `The "method" argument must be of type string. Received ${describeType(method)}`);
      e.code = 'ERR_INVALID_ARG_TYPE';
      throw e;
    }
    if (method.trim() === '') {
      const e = new TypeError(`The argument 'method' is invalid. Received ${inspect(method)}`);
      e.code = 'ERR_INVALID_ARG_VALUE';
      throw e;
    }
    assertWritable(this._materialize());
    this._headers[':method'] = method;
  }

  get authority() {
    const h = this._materialize();
    const auth = h[':authority'];
    if (auth !== undefined) {
      return auth;
    }
    // node's getAuthority (internal/http2/util.js:974) returns headers.host unchanged when
    // :authority is absent; a port is part of that value.
    return h.host;
  }

  get scheme() {
    return this._materialize()[':scheme'];
  }

  get url() {
    return this._headers !== undefined ? this._headers[':path'] : this._path;
  }
  set url(url) {
    assertWritable(this._materialize());
    this._headers[':path'] = url;
  }

  setTimeout(msecs, callback) {
    if (!this._closed && !this._stream.destroyed) {
      // node's setStreamTimeout (internal/stream_base_commons.js:246) returns a destroyed
      // stream untouched; setTimeout after finish arms nothing. The stream's timer emits
      // 'timeout', compat dispatch re-emits it on request then response before this callback
      // (internal/http2/compat.js:303, :307).
      const stream = this._stream;
      stream.setTimeout(msecs, function onCompatTimeout() {
        if (callback !== undefined) {
          callback.apply(this, arguments);
        }
      });
    }
    return this;
  }

  // node's compat request releases flow-control credit when the application takes a chunk
  // out of this buffer (internal/http2/compat.js read() -> stream[kConsumeInbound]()). A
  // request paused before the read holds bytes here that the stream's 'data' emit did not
  // credit; without this the sender stalls once the pre-pause window is exhausted.
  read(n) {
    const chunk = super.read(n);
    if (chunk !== null) {
      const stream = this._stream;
      if (stream !== undefined && !stream.destroyed) {
        stream._onBytesConsumed(Buffer.isBuffer(chunk) ? chunk.length : Buffer.byteLength(chunk));
      }
    }
    return chunk;
  }

  // node's pattern, the reason for real backpressure: the stream delivers only when the
  // app asks; until then no credit is released, so the sender waits.
  _read() {
    if (this._closed || this._ended) {
      return;
    }
    this._didRead = true;
    const stream = this._stream;
    // An 'end' deferred because nobody was reading is owed via replay below; otherwise EOF
    // already happened and there is nothing left to fetch.
    const owedEnd = stream._readableState.ended;
    // Once the stream has seen EOF and holds no queued bytes, no 'data' can ever
    // fire, so the subscription would be dead weight -- the owed end rides the
    // queued dispatch, not a listener (bench/micro/micro-p7-compat.js, data arms:
    // 88 -> 1.8 ns per _read; on a GET the stream is ended:true with an empty
    // buffer by the time the handler's first read lands, measured). Ended WITH
    // queued chunks keeps the attach: the listener is what drains them.
    if (!owedEnd || stream._readableState.length !== 0) {
      if (stream.listenerCount('data') === 0) {
        stream.on('data', onRequestData);
      } else {
        stream.resume();
      }
    }
    if (!owedEnd && stream._state.remoteClose === 1) {
      this._ended = true;
      this.push(null);
    }
  }
}

// ---- response -----------------------------------------------------------------

function onResponseDrain() {
  const res = this._response;
  if (res !== undefined) {
    res.emit('drain');
  }
}

function onResponseTrailersReady() {
  // node's onStreamTrailersReady (internal/http2/compat): a compat response always asks for
  // trailers (`waitForTrailers: true` in [kBeginSend]) and always answers with the map as it
  // stands -- empty when none set. A response ending at respond() never reaches this:
  // END_STREAM was already on HEADERS, flag cleared, callback not asked for.
  const res = this._response;
  if (res !== undefined && !res._state.closed) {
    this.sendTrailers(res._trailers);
  }
}

function onResponseClose() {
  const res = this._response;
  if (res === undefined || res._state.closed) {
    return;
  }
  // node's onStreamCloseResponse (internal/http2/compat.js:446) opens with
  // `if (this.headRequest !== state.headRequest) return`; headRequest only set by end().
  // A HEAD closed before end() reports neither 'finish' nor 'close' on node; end() calls
  // this handler once the flag flips.
  if (this.headRequest !== res._state.headRequest) {
    return;
  }
  res._state.closed = true;
  res.writable = false;
  // node emits 'finish' and 'close' together at stream close (internal/http2/compat,
  // onStreamCloseResponse), so a peer-cut response still reports 'finish'. h2lean emits
  // 'finish' at end(), the same event one turn earlier; covers the case the app never reached.
  if (!res._state.finishEmitted) {
    res._state.finishEmitted = true;
    res.emit('finish');
  }
  res.emit('close');
}

function onResponseTimeout() {
  const res = this._response;
  if (res !== undefined && !res._state.closed) {
    res.emit('timeout');
  }
}

class Http2ServerResponse extends Stream {
  constructor(stream) {
    super();
    preshapeEvents(this);
    // Stream's one tick route -- node's queue or lib/fast-tick.js' pump; compat's deferred
    // callbacks go through it.
    this._tick = stream._tick;
    this._state = {
      closed: false,
      ending: false,
      destroyed: false,
      finishEmitted: false,
      sendDate: true,
      statusCode: 200,
      // node's response state starts headRequest false, copies the stream's value in end()
      // (compat.js:849); the stream closes HEAD answers at respond()
      // (Http2ServerStream.js:342-348).
      headRequest: false
    };
    // Bytes accepted by write() this turn. node's Writable counts them in writableLength
    // until its write callback; h2lean writes straight to the socket but answers the callback
    // next tick, so the same window exists. The reset rides the stream's coalesced afterWrite
    // pass (resetWritableLength), not a tick of its own. Nothing reads it -- the accounting
    // exists only so res._writeBytes matches the turn window the old node-shaped code kept.
    this._writeBytes = 0;
    // Fast null-prototype map, not a `{ __proto__: null }` literal: headers written once,
    // read once; the literal's dictionary mode costs more both ways (lib/headers.js,
    // item 4). Trailers stay a literal: empty when none sent, an empty fast map costs more
    // to make (item 4).
    this._headers = nullProto();
    this._trailers = { __proto__: null };
    // Maintained by setTrailer() (the only writer to _trailers), so end() can skip
    // the per-response trailer walk. No public path removes a recorded trailer.
    this._trailersRecorded = false;
    this._stream = stream;
    stream._response = this;
    this.writable = true;
    this.req = stream._request;
    // Response handlers reached through the stream's dispatch, which the request installed
    // (compatDispatch). Request handler runs first for events both answer: subscription order.
  }

  // Modules such as finalhandler only test the truthiness of this.
  get _header() {
    return this.headersSent;
  }

  get headersSent() {
    return this._stream.headersSent;
  }
  get stream() {
    return this._stream;
  }
  get socket() {
    if (this._state.closed) {
      return undefined;
    }
    return compatSocket(this._stream);
  }
  get connection() {
    return this.socket;
  }

  get writableEnded() {
    return this._state.ending;
  }
  get finished() {
    return this._state.ending;
  }
  get writableFinished() {
    return this._stream._state.localClose === 1;
  }
  get writableNeedDrain() {
    return this._stream.writableNeedDrain;
  }
  get writableObjectMode() {
    return false;
  }
  get writableLength() {
    return this._stream.writableLength;
  }

  get statusCode() {
    return this._state.statusCode;
  }
  set statusCode(code) {
    code |= 0;
    if (code >= 100 && code < 200) {
      throw err('ERR_HTTP2_INFO_STATUS_NOT_ALLOWED', 'Informational status codes cannot be used');
    }
    if (code < 100 || code > 599) {
      throw err('ERR_HTTP2_STATUS_INVALID', `Invalid status code: ${code}`);
    }
    this._state.statusCode = code;
  }

  // HTTP/2 has no reason phrase; node warns once and returns ''.
  get statusMessage() {
    statusMessageWarn();
    return '';
  }
  set statusMessage(msg) {
    statusMessageWarn();
  }

  get sendDate() {
    return this._state.sendDate;
  }
  set sendDate(bool) {
    this._state.sendDate = Boolean(bool);
  }

  getHeader(name) {
    checkName(name);
    return this._headers[trimName(name)];
  }
  getHeaderNames() {
    return Object.keys(this._headers);
  }
  getHeaders() {
    // Copy the application gets is a fast map too, for the same reason: read once per call,
    // handed to code that reads it.
    const out = nullProto();
    const source = this._headers;
    for (const key in source) {
      out[key] = source[key];
    }
    return out;
  }
  hasHeader(name) {
    checkName(name);
    return Object.hasOwn(this._headers, trimName(name));
  }

  removeHeader(name) {
    checkName(name);
    const key = trimName(name);
    if (this._stream.headersSent) {
      throw err('ERR_HTTP2_HEADERS_SENT', 'response has already been sent');
    }
    if (key === 'date') {
      this._state.sendDate = false;
      return;
    }
    delete this._headers[key];
  }

  setHeader(name, value) {
    checkName(name);
    if (this._stream.headersSent) {
      throw err('ERR_HTTP2_HEADERS_SENT', 'response has already been sent');
    }
    this._setHeader(name, value);
  }

  // The private half, the one writeHead() uses. node's kSetHeader does not validate the
  // name either (internal/http2/compat.js); a non-string fails via name.trim(), as there.
  _setHeader(name, value) {
    const key = trimName(name);
    assertValidHeader(key, value);
    if (!isConnectionHeaderAllowed(key, value)) {
      return;
    }
    this._headers[key] = value;
  }

  appendHeader(name, value) {
    checkName(name);
    if (this._stream.headersSent) {
      throw err('ERR_HTTP2_HEADERS_SENT', 'response has already been sent');
    }
    const key = trimName(name);
    assertValidHeader(key, value);
    if (!isConnectionHeaderAllowed(key, value)) {
      return;
    }
    const current = this._headers[key];
    if (current === undefined) {
      this._headers[key] = value;
    } else if (Array.isArray(current)) {
      current.push(value);
    } else {
      this._headers[key] = [current, value];
    }
  }

  setTrailer(name, value) {
    checkName(name);
    // node's setTrailer has no end() guard (internal/http2/compat.js:580): trailers added
    // after end() but before the 'wantTrailers' tick reach the wire there; nghttp2 withholds
    // END_STREAM while waitForTrailers is set. The staged fast path must recall its frame
    // (item 44); after flush the frame is gone and the trailer is lost on node too, its tick
    // having answered the empty block.
    const key = trimName(name);
    assertValidHeader(key, value);
    if (this._stream._esStaged) {
      this._stream._recallStagedEnd();
    }
    this._trailers[key] = value;
    this._trailersRecorded = true;
  }

  addTrailers(headers) {
    for (const key of Object.keys(headers)) {
      this.setTrailer(key, headers[key]);
    }
  }

  writeHead(statusCode, statusMessage, headers) {
    const state = this._state;
    if (state.closed || this._stream.destroyed || this._stream.closed) {
      return this;
    }
    if (this._stream.headersSent) {
      throw err('ERR_HTTP2_HEADERS_SENT', 'response has already been sent');
    }
    if (typeof statusMessage === 'string') {
      statusMessageWarn();
    }
    if (headers === undefined && typeof statusMessage === 'object') {
      headers = statusMessage;
    }

    let frozenHeaders;
    if (Array.isArray(headers)) {
      // node removes every incoming name first, then appends each pair, so a repeated name
      // in the array is two wire field lines, not one overwritten value
      // (internal/http2/compat.js:735-770). The object branch still replaces via _setHeader().
      if (headers.length && Array.isArray(headers[0])) {
        for (let i = 0; i < headers.length; i++) {
          this.removeHeader(headers[i][0]);
        }
        for (let i = 0; i < headers.length; i++) {
          this.appendHeader(headers[i][0], headers[i][1]);
        }
      } else {
        if (headers.length % 2 !== 0) {
          throw err('ERR_INVALID_ARG_VALUE', 'headers array must be flat key/value pairs');
        }
        for (let i = 0; i < headers.length; i += 2) {
          this.removeHeader(headers[i]);
        }
        for (let i = 0; i < headers.length; i += 2) {
          this.appendHeader(headers[i], headers[i + 1]);
        }
      }
    } else if (typeof headers === 'object') {
      // node has no null exemption: ObjectKeys(null) throws (internal/http2/compat.js:787-788), measured v26.15.0.
      // Pre-existing fields (setHeader before writeHead, or a private write) make the memo
      // key insufficient: only a fold from an empty map is described by (headers, status).
      // _headers is a null-proto map from the constructor, so for..in sees own keys only;
      // Object.hasOwn keeps the early exit exact if the private map was ever replaced.
      let clean = true;
      const h = this._headers;
      for (const key in h) {
        if (Object.hasOwn(h, key)) {
          clean = false;
          break;
        }
      }
      for (const key of Object.keys(headers)) {
        this._setHeader(key, headers[key]);
      }
      if (clean && Object.isFrozen(headers)) {
        frozenHeaders = headers;
      }
    }

    state.statusCode = statusCode;
    this._beginSend(frozenHeaders);
    return this;
  }

  _beginSend(frozenHeaders) {
    const state = this._state;
    // node writes the status into the same map, so getHeaderNames()/getHeader(':status')
    // report it after writeHead -- match exactly.
    this._headers[':status'] = state.statusCode;
    const stream = this._stream;
    if (!stream.headersSent) {
      // The map itself is the response's headers, as in node: [kBeginSend] hands the stream
      // the very map filled from the app's headers (internal/http2/compat), no second object,
      // except for a frozen writeHead argument, where a frozen view of the normalized map
      // lets the identity block cache hit while public getters still read _headers.
      // A merged copy was built here until measured: it bought nothing (item 25; map never
      // frozen, block cache keyed by a frozen object's identity cannot use it). The stream's
      // sentHeaders getter folds a view on demand; node's compat publishes the same three key
      // kinds (live node: abc,:status,date). The getter is on the stream -- node's response
      // has no sentHeaders, so `res.sentHeaders` is undefined on both.
      const wire = frozenHeaders === undefined ? this._headers
        : frozenWriteHeadView(frozenHeaders, state.statusCode, this._headers);
      stream.respond(wire, {
        // node's compat [kBeginSend] passes only its ending flag here
        // (internal/http2/compat.js:903): the stream closes a HEAD answer on its own, no
        // extra END_STREAM option needed.
        endStream: state.ending,
        sendDate: state.sendDate,
        waitForTrailers: true
      });
    }
    return this._headers;
  }

  flushHeaders() {
    const state = this._state;
    if (!state.closed && !this._stream.headersSent) {
      this.writeHead(state.statusCode);
    }
  }

  writeContinue() {
    return this.writeInformation(100);
  }

  writeInformation(statusCode, headers) {
    // node refuses 101 here in compat with ERR_HTTP2_STATUS_INVALID -- its `statusCode === 101`
    // check (internal/http2/compat:917) runs before additionalHeaders could report
    // ERR_HTTP2_STATUS_101. Both reachable; which appears depends on the API: live node
    // writeInformation(101) throws ERR_HTTP2_STATUS_INVALID, additionalHeaders({':status':101})
    // throws ERR_HTTP2_STATUS_101. Nothing else about 101 is a judgement call: "switch
    // protocol", which HTTP/2 forbids outright (RFC 9113 8.5).
    if (typeof statusCode !== 'number' || statusCode < 100 || statusCode > 199
        || statusCode === 101) {
      throw err('ERR_HTTP2_STATUS_INVALID', `Invalid status code: ${statusCode}`);
    }
    if (this._stream.headersSent || this._state.closed) {
      return false;
    }
    const out = { __proto__: null, ':status': statusCode };
    if (headers !== undefined && headers !== null) {
      for (const key of Object.keys(headers)) {
        out[key] = headers[key];
      }
    }
    this._stream.additionalHeaders(out);
    return true;
  }

  writeEarlyHints(hints) {
    // node's shape (internal/http2/compat.js:944, v26.12.1): validateObject on the whole arg,
    // then Link validation before any other header is touched -- `link` is not optional, an
    // empty array means "nothing to send" and returns false with no frame, a string/array
    // must match node's grammar (internal/validators.js:528). Remaining keys trimmed/lowercased,
    // `link` skipped, each through assertValidHeader + checkIsHttpToken before
    // writeInformation(103, ...). Live node: a name with a space reports
    // ERR_INVALID_HTTP_TOKEN, a pseudo-header ERR_HTTP2_PSEUDOHEADER_NOT_ALLOWED, an
    // undefined/null value ERR_HTTP2_INVALID_HEADER_VALUE, a connection-specific field
    // ERR_HTTP2_INVALID_CONNECTION_HEADERS (from additionalHeaders via writeInformation).
    if (typeof hints !== 'object' || hints === null) {
      const e = new TypeError(
        `The "hints" argument must be of type object. Received ${describeType(hints)}`);
      e.code = 'ERR_INVALID_ARG_TYPE';
      throw e;
    }
    const link = validateLinkHeaderValue(hints.link);
    const headers = { __proto__: null };
    for (const key of Object.keys(hints)) {
      if (key === 'link') {
        continue;
      }
      const name = key.trim().toLowerCase();
      const value = hints[key];
      assertValidHeader(name, value);
      // writeEarlyHints is the one compat path that throws on a bad token instead of
      // destroying the stream (internal/http2/compat.js:955).
      if (!HTTP_TOKEN.test(name)) {
        throw err('ERR_INVALID_HTTP_TOKEN', `Header name must be a valid HTTP token ["${name}"]`);
      }
      headers[name] = value;
    }
    if (link.length === 0) {
      return false;
    }
    headers.Link = link;
    return this.writeInformation(103, headers);
  }

  write(chunk, encoding, cb) {
    if (typeof encoding === 'function') {
      cb = encoding; encoding = 'utf8';
    }
    const state = this._state;
    const stream = this._stream;
    let failure;
    if (state.ending) {
      failure = err('ERR_STREAM_WRITE_AFTER_END', 'write after end');
    } else if (state.closed) {
      failure = err('ERR_HTTP2_INVALID_STREAM', 'the stream has been closed');
    } else if (state.destroyed) {
      return false;
    }
    if (failure) {
      if (typeof cb === 'function') {
        this._tick(cb, failure);
      }
      this.destroy(failure);
      return false;
    }
    if (stream.headRequest) {
      if (typeof cb === 'function') {
        this._tick(cb);
      }
      return true; // a HEAD response has no body
    }
    if (!stream.headersSent) {
      this.writeHead(state.statusCode);
    }
    const size = typeof chunk === 'string' ? Buffer.byteLength(chunk, encoding) : chunk.length;
    if (size > 0) {
      this._writeBytes += size;
    }
    return stream.write(chunk, encoding, cb);
  }

  end(chunk, encoding, cb) {
    const stream = this._stream;
    const state = this._state;
    if (typeof chunk === 'function') {
      cb = chunk; chunk = null;
    } else if (typeof encoding === 'function') {
      cb = encoding; encoding = 'utf8';
    }

    // node's end() guard (internal/http2/compat.js:838) also compares the two headRequest
    // flags: a HEAD whose stream closed before end() must still run, so deferred finish/close
    // can be reported.
    if ((state.closed || state.ending) && state.headRequest === stream.headRequest) {
      if (typeof cb === 'function') {
        this._tick(cb);
      }
      return this;
    }
    if (chunk !== null && chunk !== undefined && !stream.headRequest) {
      this.write(chunk, encoding);
    }
    state.headRequest = stream.headRequest;
    state.ending = true;

    if (!stream.headersSent) {
      this.writeHead(state.statusCode);
    }

    // One nextTick for the whole completion, callback hung off the event, not scheduled
    // separately -- node does the same. Queued before the close, so 'finish' precedes teardown.
    if (typeof cb === 'function') {
      this.once('finish', cb);
    }
    if (!state.closed && !state.finishEmitted) {
      state.finishEmitted = true;
      this._tick(emitFinishNT, this);
    }

    // node's compat end() ends the stream and does nothing else (internal/http2/compat:
    // `else stream.end()`). The trailer block comes from the 'wantTrailers' callback
    // (onResponseTrailersReady), reached only when the local side ends with the flag set;
    // it sends what was recorded by then: nothing for HEADERS already carrying END_STREAM,
    // an empty block for no trailer (wire: HEADERS, DATA, zero-length DATA with END_STREAM),
    // the fields when added. sendTrailers() here put the block in front of that machinery
    // and threw NOT_READY once sendTrailers grew node's trailersReady guard.
    const recorded = this._trailersRecorded;
    // Trailer-less response stages END_STREAM inside the read batch, not the tick (item 44).
    // Event path untouched: _waitForTrailers stays set, tick fires 'wantTrailers', sendTrailers
    // closes without staging twice. A body parked on credit, a refused block and a HEAD close
    // keep the deferred path: the staged frame would land before queued DATA, and the refused
    // shape records the end with no wire work.
    if (state.closed || stream.destroyed || stream.closed) {
      // node's end() calls onStreamCloseResponse itself when the stream already closed
      // (compat.js:862); its close ran while the HEAD guard still failed, so nothing
      // reported finish/close until this call.
      onResponseClose.call(stream);
      return this;
    }
    if (!recorded && stream._waitForTrailers && stream._queued === null &&
        !stream._blockRefused) {
      stream.endWithStagedEnd();
      return this;
    }
    stream.end();
    return this;
  }

  // node delegates corking to the wrapped stream (internal/http2/compat.js:
  // `cork(){ this[kStream].cork(); }`, writableCorked/writableHighWaterMark read its Writable
  // side). h2lean's cork is a counting stub (lib/Http2Stream.js), so res.cork()/uncork()
  // inherit cross-tick deferral divergence (test/cork-parity.test.js).
  cork() {
    this._stream.cork();
  }

  uncork() {
    this._stream.uncork();
  }

  get writableCorked() {
    return this._stream.writableCorked;
  }

  get writableHighWaterMark() {
    return this._stream.writableHighWaterMark;
  }

  destroy(error) {
    const state = this._state;
    if (state.destroyed) {
      return;
    }
    state.destroyed = true;
    this._stream.destroy(error || undefined);
  }

  setTimeout(msecs, callback) {
    if (this._state.closed || this._stream.destroyed) {
      return this;
    }
    // node attaches the callback as a 'timeout' listener on the stream; compat dispatch
    // re-emits the stream event on request then response before the callback
    // (internal/http2/compat.js:435,878).
    const stream = this._stream;
    stream.setTimeout(msecs, function onCompatResponseTimeout() {
      if (callback !== undefined) {
        callback.apply(this, arguments);
      }
    });
    return this;
  }

  createPushResponse(headers, callback) {
    // node: validateFunction(callback), then the closed-response check, then pushStream
    // with an empty options object (internal/http2/compat, createPushResponse;
    // test/upstream-push.test.js).
    if (typeof callback !== 'function') {
      const e = new TypeError(
        `The "callback" argument must be of type function. Received ${describeType(callback)}`);
      e.code = 'ERR_INVALID_ARG_TYPE';
      throw e;
    }
    if (this._state.closed) {
      this._tick(callback, err('ERR_HTTP2_INVALID_STREAM', 'The stream has been destroyed'));
      return;
    }
    this._stream.pushStream(headers, {}, (e, stream) => {
      if (e) {
        callback(e);
        return;
      }
      // node's compat creates a pushed response with the same constructor given via
      // Http2ServerResponse (internal/http2/compat, createPushResponse).
      const server = this._stream.session !== undefined
        ? this._stream.session.server : undefined;
      const Response = server !== undefined && server._http2ServerResponse !== undefined
        ? server._http2ServerResponse : Http2ServerResponse;
      const push = new Response(stream);
      // A pushed stream has no request, so nothing else installs compat dispatch on it;
      // the response's handlers need it as the request's constructor does for a normal exchange.
      stream._compatDispatch = compatDispatch;
      callback(null, push);
    });
  }
}

// node's default 'stream' handler, reworked for the lazy request object: the session calls
// it with the stream, whose stable field list the request builds from at first read
// (item 49). Called with the server as `this`.
function onServerStream(stream) {
  const server = this;
  // node's setupCompat hands the server's Http2ServerRequest/Response options to compat, so
  // the handler receives the caller's subclasses. Objects still built here, at first compat
  // delivery, with the same lazy-instantiation and dispatch-before-event order.
  const Request = server._http2ServerRequest !== undefined
    ? server._http2ServerRequest : Http2ServerRequest;
  const Response = server._http2ServerResponse !== undefined
    ? server._http2ServerResponse : Http2ServerResponse;
  const request = new Request(stream);
  const response = new Response(stream);

  const method = stream._reqMethod;
  if (method === 'CONNECT') {
    if (!server.emit('connect', request, response)) {
      response.statusCode = 405;
      response.end();
    }
    return;
  }

  // expect is not in SINGLE_VALUE_FIELDS (lib/headers.js), so repeated values join as
  // _toObject joins them; the scan reads the stable list the object has not been built from.
  const fields = stream._reqFields;
  let expect;
  for (let i = 0; i < fields.length; i += 2) {
    if (fields[i] === 'expect') {
      expect = expect === undefined ? fields[i + 1] : `${expect}, ${fields[i + 1]}`;
    }
  }
  if (expect !== undefined) {
    if (expect === '100-continue') {
      if (server.listenerCount('checkContinue') > 0) {
        isolateAppCallback(() => server.emit('checkContinue', request, response));
      } else {
        response.writeContinue();
        isolateEmit2(server, 'request', request, response);
      }
    } else if (server.listenerCount('checkExpectation') > 0) {
      isolateAppCallback(() => server.emit('checkExpectation', request, response));
    } else {
      response.statusCode = 417;
      response.end();
    }
    return;
  }

  // The user's (req, res) handler: isolate its throw here as at the session's 'stream'
  // emit, so a request-handler throw becomes an uncaughtException and the frame batch
  // survives (DIVERGENCES #50). The session-site wrapper is the backstop for the
  // 'connect' emit, whose boolean return value this boundary still needs. The arity-shaped
  // variant avoids a per-request closure (OPTIMIZATION.md item 103).
  isolateEmit2(server, 'request', request, response);
}

module.exports = { Http2ServerRequest, Http2ServerResponse, onServerStream, describeType };

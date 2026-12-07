// Compat layer: the http1-shaped (req, res) API over an HTTP/2 stream, matching
// the semantics of node:internal/http2/compat (that source was read through
// --expose-internals, and the frame sequence was confirmed against a live node
// server with tools/probe-wire.js).
//
// Deliberate differences from node, all of them loud rather than silent:
//   * req.pause()/req.resume() are forwarded to the stream (onRequestPause and
//     onRequestResume below), so a paused request stops stream consumption and
//     credit as it does on node. Remaining difference: h2lean's connection
//     WINDOW_UPDATE releases all credit consumed in one read batch (63488 octets
//     in the measured upload) where node sends half-window steps, so the peer
//     can send more before the pause is observed (DIVERGENCES.md entry 10,
//     test/compat-partial-credit.test.js).
//   * res.cork()/uncork() (and writableCorked/writableHighWaterMark) delegate to the wrapped
//     stream, exactly as node's compat does (`cork(){ this[kStream].cork(); }`). That stream's
//     cork is a counting stub, not Writable's buffering cork (lib/Http2Stream.js): h2lean coalesces a
//     synchronous burst into one write() but sends immediately while corked, where node defers
//     the DATA until the count reaches 0. Measured on a live node server, so the response
//     inherits the same cross-tick deferral divergence (test/cork-parity.test.js).
//   * res.write() returning false is honest backpressure, and 'drain' is emitted
//     when the send window reopens.
//   * res 'finish' means the local half of the stream was closed, which for
//     h2lean happens as the frames are queued for the socket; node reports it
//     when the stream closes, which is later. A response the peer cut short
//     reports 'finish' on both stacks.
//   * the order of the teardown events differs: node reports the request's
//     events (its 'end', its 'aborted', its 'close') before the response's
//     ('finish', then 'close'), h2lean can report the response's 'finish'
//     first, at end() rather than at the stream close. Every event fires on
//     both stacks -- measured against a live node server over the four shapes
//     of bench/micro/probe-teardown-order.js, the sets are equal -- and only
//     their order within the teardown turn differs. One pair is not a fixed
//     difference at all: the request's 'end' against the 'aborted' depends on
//     whether the peer's END_STREAM and its reset arrive in one read or in
//     two, and the two stacks order that pair differently.
//   * the body is pulled, not pushed: nothing is read off the wire until the
//     application consumes it, so an unread upload applies backpressure to the
//     sender (node does the same) instead of buffering here.
//   * with the server option shareHeaders:true, req.headers is frozen and shared
//     between requests whose header block is identical, so req.url = ... and
//     req.method = ... throw instead of rewriting the request.
//   * the compat layer's handlers are not subscriptions on the stream: the stream
//     calls them through one dispatch function (lib/Http2Stream.js, emit()), so
//     stream.listenerCount('close') and friends report fewer listeners than they
//     do on node, whose compat layer subscribes to the same events
//     (internal/http2/compat, the stream.on() calls in the request and the
//     response constructor). Everything an application can observe about the
//     events themselves is unchanged: same handlers, same order, same arguments.
'use strict';

const { Readable, Stream } = require('node:stream');

const { nullProto, trimName } = require('../headers');
const { kCompatSocket } = require('../Http2Stream');
const { NO_ERROR } = require('../frames');
const { Http2ServerStream } = require('./Http2ServerStream');

// A peer reset and a teardown the application starts reach the stream's
// _destroy with different arguments (sendRst true for the latter; session
// destroy sets session.destroyed before it destroys its streams). node's
// request sees 'close' before the queued EOF only for the local teardown;
// a peer reset that is not an error has its EOF delivered first. Mark the
// local case at the point the two shapes are still distinct. One wrapper at
// module load, one boolean write on a stream that is being destroyed -- the
// per-request dispatch path stays untouched.
const originalStreamDestroy = Http2ServerStream.prototype._destroy;
Http2ServerStream.prototype._destroy = function compatTrackedDestroy(code, sendRst, error, noSynth) {
  const req = this._request;
  if (req !== undefined && (sendRst ||
      (this.session !== undefined && this.session.destroyed))) {
    req._localTeardown = true;
  }
  return originalStreamDestroy.call(this, code, sendRst, error, noSynth);
};

// The inbound trailers callback on node carries (trailers, flags, rawTrailers).
// The session hands the flat raw field list over on this private event first,
// because a stream's compat dispatch forwards one argument; a symbol keeps the
// event off the application-visible names. Symbol.for keeps the two modules in
// step without an extra require on the session's hot path.
const kCompatRawTrailers = Symbol.for('h2lean.compat.rawTrailers');

// node declares its validation errors with a class (internal/errors.js):
// header and argument validation is TypeError, status codes are RangeError,
// stream-state errors stay plain Error. ERR_HTTP2_HEADERS_SENT stays an Error
// here too -- h2lean's message differs from node's and that is written down,
// while the class the application catches is the same.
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

// node's compat `req.socket`/`res.socket` is a Proxy over the STREAM (a different
// handler from session.socket's core.js one): write/read/pause/resume throw,
// end/emit/destroy route to the stream, everything else falls through to the
// transport socket. The stream reserves the slot at construction (Http2Stream.js's
// kCompatSocket), so the first read only creates the Proxy and fills it; req and
// res share one object and a handler that never reads either pays no allocation.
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

// node's Link validation for writeEarlyHints (internal/validators.js:528-583,
// v26.12.1): a string, or an array of strings joined with ', ', each matching the
// link-value grammar `</...>; params`. The regex is node's own linkValueRegExp.
// Anything else -- including `undefined`, i.e. a hints object without `link` --
// is ERR_INVALID_ARG_VALUE; an empty array yields '' and the caller sends nothing.
const linkValueRegExp = /^(?:<[^>\r\n]*>)(?:\s*;\s*[^;"\s]+(?:=(")?[^;"\s]*\1)?)*$/;
// node's ERR_INVALID_ARG_VALUE formats the offending value with util.inspect
// (internal/errors.js:1485), not with the determineSpecificType wording that
// ERR_INVALID_ARG_TYPE uses -- `Received 5`, `Received 'x'`, `Received undefined`.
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

// node validates a header name before it normalises it. Every accessor that
// takes a name calls validateString(name, 'name') first (internal/http2/compat.js:
// setTrailer 581, getHeader 596, hasHeader 618, removeHeader 623, setHeader 639,
// appendHeader 663), and validateString throws ERR_INVALID_ARG_TYPE for anything
// that is not a string (internal/validators.js:165). Measured against a live node
// server (bench/micro/probe-nonname.js): the six accessors refuse a number with
//   The "name" argument must be of type string. Received type number (123)
// and accept the same name written as a string. Coercing the name instead --
// which is what this did -- was a silent divergence: the name the application
// meant and the name that reached the wire were not the same one, and the
// application was never told.
//
// The error is a TypeError with a code, like node's: ERR_INVALID_ARG_TYPE is
// declared as one (internal/errors.js:1413).
function checkName(name) {
  if (typeof name !== 'string') {
    const e = new TypeError(
      `The "name" argument must be of type string. Received ${describeType(name)}`);
    e.code = 'ERR_INVALID_ARG_TYPE';
    throw e;
  }
}

// node's compat layer warns once per process for a status message, whether it
// was read, written or passed to writeHead (internal/http2/compat.js:75,112).
// The warning is an UnsupportedWarning with node's exact text; the round trip
// and the wire bytes are unaffected.
let statusMessageWarned = false;
function statusMessageWarn() {
  if (!statusMessageWarned) {
    process.emitWarning(
      'Status message is not supported by HTTP/2 (RFC7540 8.1.2.4)',
      'UnsupportedWarning');
    statusMessageWarned = true;
  }
}

// node compat's isConnectionHeaderAllowed/connectionHeaderMessageWarn
// (internal/http2/compat.js:122-137): a `connection` accessor with any value
// other than the exact string 'trailers' warns once per process and the field is
// dropped before it reaches the wire.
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

// node's one header check for every name/value accessor (internal/http2/compat.js:82).
// The five defined pseudo headers are refused here; an unknown ':' name is
// refused downstream by assertValidPseudoHeader as ERR_HTTP2_INVALID_PSEUDOHEADER.
// A token check is deliberately not added here: node's setHeader destroys the
// stream for a bad token rather than throwing, which is a different path.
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

// node's own token grammar (_http_common.js:216), not headers.js's isFieldName:
// that one writes to the bounded process-wide VALID_NAMES cache on every new
// name, which a per-header compat path must not grow.
const HTTP_TOKEN = /^[!#$%&'*+\-.^_`|~0-9A-Za-z]+$/;

// h2lean's timer is on the session, so arming both the request and the response
// leaves two once('timeout') wrappers on it; one emission calls both. node
// re-emits 'timeout' once on each compat object, so the first wrapper emits
// both events and the later ones run their callback only. The flag lives on
// the stream and is cleared in the next tick, the turn of one emission.
function clearCompatTimeoutEmitted(stream) {
  stream._compatTimeoutEmitted = false;
}
function emitCompatTimeout(stream, req, res) {
  if (stream._compatTimeoutEmitted === true) {
    return;
  }
  stream._compatTimeoutEmitted = true;
  stream._tick(clearCompatTimeoutEmitted, stream);
  if (req !== undefined) {
    req.emit('timeout');
  }
  if (res !== undefined) {
    res.emit('timeout');
  }
}

// node's wording for a value of the wrong type (internal/errors.js,
// determineSpecificType): the message is what an application reads when it
// catches the error, so it says what node says.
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
      // determineSpecificType truncates long strings and quotes with the
      // delimiter that does not occur in the value (internal/errors.js:1048).
      const str = value.length > 28 ? `${value.slice(0, 25)}...` : value;
      return str.includes("'") ? `type string (${JSON.stringify(str)})` : `type string ('${str}')`;
    }
    default: return `type ${typeof value}`;
  }
}

// node lets an application rewrite req.url / req.method. With shareHeaders the
// headers object belongs to every identical request on the connection, so the
// rewrite is refused loudly instead of silently corrupting another request.
function assertWritable(headers) {
  if (Object.isFrozen(headers)) {
    throw err('ERR_H2LEAN_FROZEN_HEADERS',
      'req.headers is frozen because the server was created with shareHeaders:true');
  }
}

// ---- request ------------------------------------------------------------------

// Module-level handlers, invoked with `this` bound to the Http2Stream, so no
// closure is allocated per request. The stream keeps the only reference to the
// request object, exactly like node keeps it under a symbol.
function onRequestData(chunk) {
  const req = this._request;
  if (req === undefined) {
    return;
  }
  // a Readable queues the chunk for an unknown amount of time, which is fine:
  // what the session delivers is either a view of a socket read or a buffer built
  // for that frame alone, and neither is recycled underneath us
  if (req.push(chunk)) {
    return;
  }
  // The application is not keeping up. node stops replenishing the window here;
  // doing the same costs the sender instead of our heap, so buffer nothing more
  // until _read() asks for it.
  this._pauseConsuming();
}

// node's onRequestPause/onRequestResume (internal/http2/compat.js:168) forward
// the compat request's flow state to the stream: pause() reaches streamOnPause's
// readStop() and read()/resume() reaches streamOnResume's readStart(). The
// paused stream stops releasing credit for the bytes arriving behind it.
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

// node's onStreamError (internal/http2/compat.js:160, v26.12.1) is purposefully
// blank: errors in compatibility mode are not forwarded to the request or the
// response. The subscription itself stays -- a stream the application never
// listens to must not throw on an unhandled 'error'.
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
  // node's onStreamTrailers (internal/http2/compat.js:145) merges into the
  // request's own plain object and spreads the flat raw pair list, in wire
  // order, into its own rawTrailers array.
  Object.assign(req._trailers, trailers);
  const raw = this._rawTrailerFields;
  if (raw !== undefined) {
    for (let i = 0; i < raw.length; i += 2) {
      req._rawTrailers.push(raw[i], raw[i + 1]);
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
  // node dumps a body nobody read when the stream closes: "If the user didn't
  // interact with incoming data and didn't pipe it, dump it for compatibility
  // with http1" (internal/http2/compat, onStreamCloseRequest). Without it the
  // request would never report 'end' at all: a Readable that nobody reads
  // never ends, and the EOF pushed above only reaches the application once
  // the Readable flows.
  if (!req._didRead) {
    req.resume();
  }
  // node's onStreamCloseRequest (internal/http2/compat.js:282) emits 'close'
  // in the same turn as the stream close, before the queued EOF reaches the
  // reader, for a local teardown or a reset carrying a code. A peer's NO_ERROR
  // reset still delivers the owed EOF first (measured on 24 and 26), so that
  // shape keeps the deferred close and reports readableEnded true; using the
  // stream's own reset code rather than whether EOF happened to be emitted
  // keeps the rule the same when the two teardown paths share a turn.
  if (req._localTeardown || this.rstCode !== NO_ERROR) {
    req.emit('close');
  } else {
    req._tick(emitCloseNT, req);
  }
}

function resetWriteBytesNT(target) {
  target._writeBytes = 0;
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

// The compat layer's handlers, called by the stream (lib/Http2Stream.js) when it emits
// an event, with the stream as `this`. The order is the order the subscriptions had:
// the request's handler before the response's for the three events both of them
// answer, and both before the application's own listeners.
function compatDispatch(name, arg) {
  switch (name) {
    case 'end':
      onRequestEnd.call(this, arg);
      break;
    case 'aborted':
      onRequestAborted.call(this, arg);
      // node's response handler for 'aborted' is a no-op -- "non-op for now"
      // (internal/http2/compat, onStreamAbortedResponse). The response is torn
      // down by the stream's 'close', which reports 'finish' and then 'close';
      // closing it here would report the 'close' without the 'finish' and
      // before the request's own 'close'.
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
    // The stream's one tick route -- node's queue or the batched pump of
    // lib/fast-tick.js; the deferred callbacks of the compat layer go through it.
    this._tick = stream._tick;
    // The request object comes into being at the first read. The session builds
    // it only for the 'stream' emit (lib/server/Http2ServerSession.js accept path); when that did
    // not happen, _headers stays undefined and _materialize() builds it from the
    // stable field list the stream holds -- so a handler that only consumes the
    // body and routes on req.url pays no per-request object
    // (OPTIMIZATION.md item 49). The four scanned values below are read off the
    // same list at accept time, one pass in lib/server/Http2ServerSession.js.
    const eager = stream._requestHeaders;
    this._headers = eager;
    this._reqFields = stream._reqFields;
    this._reqSensitive = stream._reqSensitive;
    this._method = stream._reqMethod;
    this._path = stream._reqPath;
    this._rawHeaders = undefined;
    // node's request constructor uses a plain object for trailers (compat.js:323),
    // unlike the null-prototype header maps; the incoming case variants are
    // merged into it, not made the request's map.
    this._trailers = {};
    this._rawTrailers = [];
    this._closed = false;
    this._ended = false;
    this._aborted = false;
    this._didRead = false;
    stream._request = this;
    // No 'data' listener here: see _read(). Attaching it eagerly would buffer
    // every unread upload in the Readable and would emit 'end' for bodies the
    // application never asked for, neither of which node does.
    //
    // The stream's other events are not subscribed to either: the stream calls
    // the compat layer's handlers through one dispatch function, which costs
    // one call per event instead of a subscription per event -- subscriptions
    // are an order of magnitude dearer per request (OPTIMIZATION.md item 5;
    // lib/Http2Stream.js, emit()). The 'error' handler stays a
    // subscription, because a stream the application never listens to must not
    // throw on an unhandled 'error' -- the subscription is what keeps that from
    // happening.
    stream._compatDispatch = compatDispatch;
    stream.on('error', onRequestError);
    this.on('pause', onRequestPause);
    this.on('resume', onRequestResume);
  }

  // Builds the request object from the stable field list, once. After it, every
  // getter reads the object -- an application that writes into req.headers
  // directly must see the write through the other getters, exactly as when the
  // object was already there.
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
      // Own copy: the field list is also the lazy build's source, so an
      // application mutating rawHeaders must not corrupt it. node's rawHeaders
      // is the array its parser built for this request alone.
      r = this._reqFields.slice();
      this._rawHeaders = r;
    }
    return r;
  }
  get trailers() {
    return this._trailers;
  }
  get rawTrailers() {
    return this._rawTrailers;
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

  // node's IncomingMessage keeps its socket after the stream dies (only its
  // ServerResponse drops it), so the proxy is returned unconditionally and is
  // cached on the stream from the first read -- lazy, and one object per stream.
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
    // node's setter runs validateString(method, 'method') and then
    // ERR_INVALID_ARG_VALUE('method', method) (internal/http2/compat.js:411).
    // Both are TypeError instances; the message text is measured off the
    // running binary, not paraphrased.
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
    // node's getAuthority (internal/http2/util.js:974) returns headers.host
    // unchanged when :authority is absent; a port is part of that value.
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
      // node's setStreamTimeout (internal/stream_base_commons.js:246) returns
      // the stream untouched once it is destroyed; a setTimeout after finish
      // therefore arms nothing. The rest of the method mirrors its timer:
      // stream timer and registers the callback as a once('timeout') listener;
      // the compat request and response subscriptions (compat.js:303, :307)
      // re-emit 'timeout' on both objects before that callback runs. h2lean's
      // idle timer lives on the session, so re-emit here. One closure per
      // setTimeout call, only on the opt-in path; the timer path itself is
      // unchanged.
      const req = this;
      const stream = this._stream;
      const res = stream._response;
      stream.setTimeout(msecs, function onCompatTimeout() {
        emitCompatTimeout(stream, req, res);
        if (callback !== undefined) {
          callback.apply(this, arguments);
        }
      });
    }
    return this;
  }

  // node's pattern, and the reason the compat layer gets real backpressure: the
  // stream only starts delivering when the application asks for data. Until then
  // no credit is released, so the sender is the one that waits.
  _read() {
    if (this._closed || this._ended) {
      return;
    }
    this._didRead = true;
    const stream = this._stream;
    // an 'end' that was deferred because nobody was reading is owed to us by the
    // replay below; anything else means EOF already happened and there is
    // nothing left to fetch
    const owedEnd = stream._endPending;
    if (stream.listenerCount('data') === 0) {
      stream.on('data', onRequestData);
    } else {
      stream._startConsuming();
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
  // node's onStreamTrailersReady (internal/http2/compat): a compat response always asks
  // for trailers (`waitForTrailers: true` in [kBeginSend]) and always answers the
  // callback, with the trailer map as it stands -- empty for every response that set no
  // trailer. A compat response that ended at respond() never reaches this: END_STREAM was
  // already on the HEADERS, so the flag was cleared and the callback was not asked for.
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
  // `if (this.headRequest !== state.headRequest) return`, and state.headRequest
  // is only set by end(). A HEAD answer closed before end() therefore reports
  // neither 'finish' nor 'close' on node; end() calls this handler itself once
  // the flag is flipped.
  if (this.headRequest !== res._state.headRequest) {
    return;
  }
  res._state.closed = true;
  res.writable = false;
  // node emits 'finish' and 'close' together, when the stream closes
  // (internal/http2/compat, onStreamCloseResponse), so a response the peer cut
  // short still reports 'finish'. h2lean emits 'finish' when the application
  // ends the response, which is the same event one turn earlier; this covers
  // the case where the application never got that far.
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
    // The stream's one tick route -- node's queue or the batched pump of
    // lib/fast-tick.js; the deferred callbacks of the compat layer go through it.
    this._tick = stream._tick;
    this._state = {
      closed: false,
      ending: false,
      destroyed: false,
      finishEmitted: false,
      sendDate: true,
      statusCode: 200,
      // node's response state starts headRequest false and copies the stream's
      // value in end() (compat.js:849); the stream itself closes HEAD answers
      // at respond() time (Http2ServerStream.js:342-348).
      headRequest: false
    };
    // Bytes accepted by write() in the current turn. node's Writable counts
    // them in writableLength until its write callback runs; h2lean's stream
    // writes straight to the socket but answers the callback on the next tick,
    // so the same window exists. One deferred reset per burst, not a closure
    // per write (OPTIMIZATION.md item 43's shim cost is kept off this path).
    this._writeBytes = 0;
    // A fast null-prototype map, not a { __proto__: null } literal: the
    // response's headers are written once and read once per response, and the
    // literal's dictionary mode costs more for both (lib/headers.js, nullProto(),
    // OPTIMIZATION.md item 4). The trailers map stays a literal: it is empty in
    // every response that sends no trailers, and an empty fast map costs more to
    // make than the literal (OPTIMIZATION.md item 4).
    this._headers = nullProto();
    this._trailers = { __proto__: null };
    this._stream = stream;
    stream._response = this;
    this.writable = true;
    this.req = stream._request;
    // The response's handlers are reached through the stream's dispatch, which
    // the request installed: see compatDispatch(). The request's handler runs
    // first for the events both of them answer, which is the order the two
    // sets of subscriptions had.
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
    // The copy the application gets is a fast map as well, for the same
    // reason: it is read once per call and handed to code that reads it.
    const out = nullProto();
    const source = this._headers;
    for (const key of Object.keys(source)) {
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

  // The private half, the one writeHead() uses. node's kSetHeader does not
  // validate the name either (internal/http2/compat.js), so a name that is not
  // a string fails here the way it fails there: name.trim() is not a function.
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
    // node's setTrailer has no end() guard (internal/http2/compat.js:580) -- trailers
    // added after end() but before the 'wantTrailers' tick reach the wire there,
    // because nghttp2 withholds END_STREAM while waitForTrailers is set. The staged
    // fast path must recall its frame so the same shape holds here (item 44); after
    // the flush the frame is gone and the trailer is lost on node too, its tick
    // having already answered the empty block.
    const key = trimName(name);
    assertValidHeader(key, value);
    if (this._stream._esStaged) {
      this._stream._recallStagedEnd();
    }
    this._trailers[key] = value;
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

    if (Array.isArray(headers)) {
      // node removes every incoming name first, then appends each pair, so a
      // repeated name in the array is two field lines on the wire rather than
      // one overwritten value (internal/http2/compat.js:735-770). The object
      // branch below still replaces through _setHeader().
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
    } else if (typeof headers === 'object' && headers !== null) {
      for (const key of Object.keys(headers)) {
        this._setHeader(key, headers[key]);
      }
    }

    state.statusCode = statusCode;
    this._beginSend();
    return this;
  }

  _beginSend() {
    const state = this._state;
    // node writes the status into the same map as the rest, so getHeaderNames()
    // and getHeader(':status') report it after writeHead -- match that exactly
    this._headers[':status'] = state.statusCode;
    const stream = this._stream;
    if (!stream.headersSent) {
      // The map itself is the response's headers, as in node: its [kBeginSend]
      // hands the stream the very map it filled from the application's headers
      // (internal/http2/compat), so node has no second object on that path
      // either. A merged copy was built here until the header path was measured:
      // it bought nothing (OPTIMIZATION.md item 25) -- the map is never frozen
      // and the HPACK block cache -- which is keyed by the identity of a frozen
      // object -- cannot use it. The stream's sentHeaders getter folds a view out
      // of this map on demand, and node's compat path publishes the same three
      // kinds of key (measured on a live node server: the stream reports
      // abc,:status,date). It is the stream that has the getter -- node's
      // Http2ServerResponse has no sentHeaders, so `res.sentHeaders` is undefined
      // on both stacks.
      stream.respond(this._headers, {
        // node's compat [kBeginSend] passes only its ending flag here
        // (internal/http2/compat.js:903): the stream closes a HEAD answer on
        // its own, so no extra END_STREAM option is needed.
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
    // node refuses 101 here, in the compat layer, with ERR_HTTP2_STATUS_INVALID -- its own
    // `statusCode === 101` check (internal/http2/compat:917) fires before the value can
    // reach stream.additionalHeaders(), which would have reported ERR_HTTP2_STATUS_101.
    // Both rules are therefore reachable, and which one an application sees depends on the
    // API it called: measured against a live node server, compat writeInformation(101)
    // throws ERR_HTTP2_STATUS_INVALID while stream.additionalHeaders({':status':101})
    // throws ERR_HTTP2_STATUS_101. Nothing else about 101 is a judgement call: the status
    // means "switch protocol", which HTTP/2 forbids outright (RFC 9113 8.5).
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
    // node's shape (internal/http2/compat.js:944, v26.12.1): validateObject on the
    // whole argument, then a dedicated Link validation that runs before any other
    // header is touched -- `link` is not optional, an empty array means "nothing to
    // send" and returns false without a frame, and a string or array of strings must
    // match node's link-value grammar (internal/validators.js:528). The remaining
    // keys are trimmed and lowercased, `link` itself is skipped, and each pair goes
    // through assertValidHeader + checkIsHttpToken before writeInformation(103, ...)
    // carries it out. Measured against a live node server: a name with a space
    // reports ERR_INVALID_HTTP_TOKEN, a pseudo-header
    // ERR_HTTP2_PSEUDOHEADER_NOT_ALLOWED, an undefined or null value
    // ERR_HTTP2_INVALID_HEADER_VALUE, a connection-specific field
    // ERR_HTTP2_INVALID_CONNECTION_HEADERS (that one from additionalHeaders'
    // own validation, which this path reaches through writeInformation).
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
      // writeEarlyHints is the one compat path that throws on a bad token
      // instead of destroying the stream (internal/http2/compat.js:955).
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
      if (this._writeBytes === 0) {
        this._tick(resetWriteBytesNT, this);
      }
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

    // node's end() guard (internal/http2/compat.js:838) also compares the two
    // headRequest flags: a HEAD whose stream closed before end() must still run
    // this call so the deferred finish/close can be reported.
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

    // one nextTick for the whole completion, and the callback hung off the
    // event rather than scheduled separately -- node does the same. Queued here,
    // before the close below, so 'finish' precedes the teardown events.
    if (typeof cb === 'function') {
      this.once('finish', cb);
    }
    if (!state.closed && !state.finishEmitted) {
      state.finishEmitted = true;
      this._tick(emitFinishNT, this);
    }

    // node's compat end() ends the stream and does nothing else
    // (internal/http2/compat: `else stream.end()`). The trailer block is answered from
    // the 'wantTrailers' callback -- onResponseTrailersReady above -- which the stream
    // only reaches when the local side ends while the flag is still set, and which sends
    // whatever the response recorded by then: nothing at all for a response whose HEADERS
    // already carried END_STREAM, an empty block for a response that added no trailer
    // (measured on the wire: HEADERS, DATA, then a zero-length DATA that carries
    // END_STREAM), the recorded fields when it added some. Calling sendTrailers() here
    // instead put the block in front of that machinery -- and threw NOT_READY as soon as
    // sendTrailers() grew node's own trailersReady guard.
    let recorded = false;
    for (const key in this._trailers) {
      if (Object.prototype.hasOwnProperty.call(this._trailers, key)) {
        recorded = true;
        break;
      }
    }
    // The trailer-less response -- the shape of every response that never called
    // addTrailers -- stages its END_STREAM inside the read batch instead of from the
    // tick (item 44). The event path is untouched: _waitForTrailers stays set and the
    // tick still fires 'wantTrailers', where sendTrailers closes the stream without
    // staging the frame twice. A body parked on window credit, a refused block and a
    // HEAD-request close keep the deferred path -- the staged frame would land before
    // the queued DATA, and the refused shape records the end without wire work.
    if (state.closed || stream.destroyed || stream.closed) {
      // node's end() calls onStreamCloseResponse itself when the stream already
      // closed (compat.js:862); the stream's close ran while the HEAD guard
      // still failed, so nothing reported finish/close until this call.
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

  // node's compat response delegates corking to the stream it wraps (internal/http2/compat.js:
  // `cork(){ this[kStream].cork(); }`, and writableCorked/writableHighWaterMark read the stream's
  // Writable side). h2lean's stream cork is a counting stub (lib/Http2Stream.js), so res.cork()/uncork()
  // inherit its cross-tick deferral divergence -- measured against a live node server and pinned in
  // test/cork-parity.test.js.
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
    // node attaches the callback as a 'timeout' listener on the stream, and
    // the compat response re-emits the stream event as its own 'timeout'
    // (internal/http2/compat.js:435,878). Mirror both here; the shared helper
    // keeps the single event when the request armed the same timer.
    const res = this;
    const stream = this._stream;
    const req = this.req;
    stream.setTimeout(msecs, function onCompatResponseTimeout() {
      emitCompatTimeout(stream, req, res);
      if (callback !== undefined) {
        callback.apply(this, arguments);
      }
    });
    return this;
  }

  createPushResponse(headers, callback) {
    // node: validateFunction(callback) first, then the closed-response check,
    // then pushStream with an empty options object (internal/http2/compat,
    // createPushResponse; pinned by test/upstream-push.test.js).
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
      // node's compat creates a pushed response with the same constructor the server
      // was given via Http2ServerResponse (internal/http2/compat, createPushResponse).
      const server = this._stream.session !== undefined
        ? this._stream.session.server : undefined;
      const Response = server !== undefined && server._http2ServerResponse !== undefined
        ? server._http2ServerResponse : Http2ServerResponse;
      const push = new Response(stream);
      // A pushed stream has no request, so nothing else installs the compat
      // dispatch on it; the response's handlers need it the same way the
      // request's constructor installs it for a normal exchange.
      stream._compatDispatch = compatDispatch;
      callback(null, push);
    });
  }
}

// node's default 'stream' handler, reworked for the lazy request object: the
// session calls it directly with the stream, whose stable field list the
// request builds from at the first read (OPTIMIZATION.md item 49). Called with
// the server as `this`.
function onServerStream(stream) {
  const server = this;
  // node's setupCompat hands the server's Http2ServerRequest/Http2ServerResponse
  // options to the compat layer, so the handler receives the caller's subclasses.
  // The objects are still built here, at the first compat delivery, with the same
  // lazy-instantiation and dispatch-before-event order as before.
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

  // expect is not in SINGLE_VALUE_FIELDS (lib/headers.js), so repeated values
  // join the way _toObject joins them; the scan reads the stable list the
  // object has not been built from.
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
        server.emit('checkContinue', request, response);
      } else {
        response.writeContinue();
        server.emit('request', request, response);
      }
    } else if (server.listenerCount('checkExpectation') > 0) {
      server.emit('checkExpectation', request, response);
    } else {
      response.statusCode = 417;
      response.end();
    }
    return;
  }

  server.emit('request', request, response);
}

module.exports = { Http2ServerRequest, Http2ServerResponse, onServerStream, describeType };

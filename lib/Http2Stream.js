// Http2Stream equivalent: the object a request handler is handed.
//
// v1 deliberately implements the parts of the contract that can be honoured
// honestly, and omits the ones that cannot:
//   * the base is `stream.Stream`, not Duplex and not a bare EventEmitter. node's Http2Stream
//     extends Duplex (internal/http2/core.js:2128), but the part of that surface real code reaches
//     for is pipe() on the readable half, and the Duplex machinery behind it -- two state objects
//     plus the nextTick read loop -- is what OPTIMIZATION.md item 41 measured as ~+1.4 us/req
//     against the EventEmitter arm. h2lean therefore carries the Duplex SURFACE as methods and
//     getters over the hand-rolled core: pipe() is not the legacy Stream.prototype.pipe but
//     node's Readable.prototype.pipe reimplemented on this base (tracked destinations,
//     unpipe(), the destroy-time EOF that ends and unpipes the dest -- test/pipe-parity.test.js),
//     and read()/push()/setEncoding() are node's readable pull surface with the same
//     member-by-member derivation (test/duplex-surface.test.js), and so is the async
//     iteration surface -- [Symbol.asyncIterator], iterator(), the operator helpers and
//     compose() -- ported member-by-member from node v26's createAsyncIterator,
//     operators.js and compose.js; web streams are refused by compose() where node
//     composes them; writev() is absent because
//     node itself throws TypeError on it here, and cork()/uncork() and the
//     writableCorked/writableHighWaterMark getters are present as a counting stub:
//     node's Writable cork buffers write()/end() and defers the DATA until corked reaches 0
//     (measured on v26.12.1: write('AAA') while corked leaves writableLength 3 and the peer
//     receives nothing until the second uncork), while h2lean writes straight through -- its
//     per-read socket batch already coalesces a synchronous burst, so only the cross-tick
//     deferral differs. KNOWN DIVERGENCE, pinned in test/cork-parity.test.js.
//   * the read side releases flow-control credit as the application takes the
//     bytes. With no reader the peer's window stays shut, so an unread body
//     costs the sender instead of our heap; data that arrives before anyone is
//     listening is buffered and replayed in order, so late listeners lose
//     nothing. pause()/resume()/isPaused() are implemented on that mechanism --
//     there is no partial credit accounting, the side either is read or it isn't.
//   * a delivered chunk stays readable for as long as the application holds it:
//     it is either a view of the buffer node read off the socket, or the private
//     buffer a frame that straddled two reads was assembled into. Neither is ever
//     recycled underneath the application, so queueing a chunk nobody has read yet
//     is safe and the receive path performs no copy.
//   * write()/end() are real and respect both the stream and connection send
//     windows, returning false when the window is exhausted. A body larger than the
//     reference threshold is queued as a view of the caller's buffer and copied
//     nowhere, so the caller must not write into it before the bytes have gone out --
//     the same promise node:http2 makes.
//   * a response the application never started is started for it: the first write()
//     sends HEADERS{:status 200} before the DATA, as node does. An end() with no body at
//     all is the one shape where h2lean answers (200, empty DATA/ES) and node says nothing
//     -- measured, and recorded in AGENTS.md section 10.
//   * a response STARTED and then destroyed in the same turn of the loop is the other:
//     node submits the HEADERS to nghttp2 and nothing sends them before the destroy, so
//     the teardown discards them and the peer sees only RST_STREAM. respond() here frames
//     them into the session's staging buffer immediately and the batch leaves at the end
//     of the read, so they reach the peer. The trigger is the turn, not the empty write:
//     a non-empty write() flushes in the same turn on both stacks, and a destroy a
//     setImmediate later agrees too. headersSent and rstCode are the same either way.
//     Measured by tools/probe-zero-write.js, pinned in test/response-start.test.js, and
//     the same outbound-batch decision as the refusal case in AGENTS.md section 10 --
//     the staging buffer holds flat bytes with no per-stream handle to discard.
//   * an outbound header block over the session's maxSendHeaderBlockLength is refused the
//     way nghttp2 refuses it: 'frameError' on the stream, then a deferred close carrying
//     FRAME_SIZE_ERROR and a session close behind it -- not a throw out of the send call.
//     With no reader on the request half, node's own unread-request auto-close reaches the
//     stream first and reports rstCode 0 where h2lean reports 6: the two stacks schedule
//     the same pair in opposite orders, node's writable 'finish' before the frame pump
//     refuses the block and h2lean's half-close after it
//     (test/upstream/exceeds-server-trailer-size.test.js).
//   * respondWithFD()/respondWithFile() send a file body straight from the descriptor:
//     HEADERS are framed in the call (headersSent is true on return), then a chunked
//     read/pump walk writes the body through write()/end() with normal backpressure, the
//     same shape node's StreamPipe drives. statCheck (3-arg on the FD path, 2-arg on the
//     file path) may rewrite 'content-length' in the prepared copy and may cancel by
//     returning false; on the FD path cancelling leaves the descriptor open (the caller
//     owns it), on the file path it is closed. Non-regular files refuse seek options and
//     directories refuse outright (ERR_HTTP2_SEND_FILE / ERR_HTTP2_SEND_FILE_NOSEEK),
//     as node's doSendFileFD does. Read and async errors destroy the stream with
//     ERR_HTTP2_STREAM_ERROR(NGHTTP2_INTERNAL_ERROR) rather than throwing out of the call,
//     matching node's buildNgHeaderString/processRespondWithFD teardown: a bad field name
//     leaves headersSent true (node sets HEADERS_SENT before validating fields) and takes
//     the destroy path. An array-form headers argument passes through hdr.block as-is
//     instead of node's for..in over indices (which sends field names '0', '1', ...);
//     the content-length statCheck injects is only applied to object-form headers.
//   * 'finish' and writableFinished exist on the stream: 'finish' is queued on a
//     nextTick once the writable half has ended with every octet accepted by the
//     session (no queued DATA left), before any wantTrailers/close tick, and is never
//     emitted for a stream destroyed before completion -- node's Writable semantics,
//     measured on v26.12.1 (clean respondWithFD: finish after the pump completes, close
//     with writableFinished true; abort after respondWithFD: only close, writableFinished
//     false).
'use strict';

const fs = require('node:fs');
const { inspect } = require('node:util');
const { Stream, Writable, Readable, Duplex, finished, addAbortSignal, destroy: destroyStream } =
  require('node:stream');
const { deprecate } = require('node:util');
const { StringDecoder } = require('node:string_decoder');
const frames = require('./frames');
const hdr = require('./headers');

const EMPTY = Buffer.alloc(0);

// node's Http2Stream sets no highWaterMark (internal/http2/core.js constructor passes only
// allowHalfOpen/decodeStrings/autoDestroy), so its writableHighWaterMark is the default
// Writable one -- 16384 on node 20, 65536 from 22 on. Read it off node itself once rather
// than hardcode a per-major constant that could drift; measured equal to a live node
// stream's writableHighWaterMark on v26.12.1.
const WRITABLE_HWM = new Writable().writableHighWaterMark;

// The same for the readable half: node's Http2Stream sets no readable highWaterMark
// either, so readableHighWaterMark is the Readable default -- 16384 on node 20, 65536
// from 22 on, measured on live server streams of all four majors and equal to
// `new Readable().readableHighWaterMark` on each.
const READABLE_HWM = new Readable().readableHighWaterMark;

// process.nextTick(fn, args) instead of an arrow closure per event: the arrow
// allocated a new function object for every request, and in the compat layer
// that showed up as GC time.
function emitNT(target, name, arg) {
  if (arg === undefined) {
    target.emit(name);
  } else {
    target.emit(name, arg);
  }
}

// One-arg emitters for the per-request deliveries: the batched tick route of
// lib/fast-tick.js carries (fn, arg) pairs, so these replace the
// `emitNT(target, 'close' | 'drain')` calls the hot paths used, without
// paying a closure per event (the reason emitNT exists, item 41).
function emitCloseNT(target) {
  target.emit('close');
}

function emitDrainNT(target) {
  target.emit('drain');
}

function emitErrorCloseNT(target, err) {
  target._errorEmitted = true;
  target._streamErrored = err;
  target.emit('error', err);
  target.emit('close');
}

// The 'error' of the write-after-end shape: emitted on a stream that closes by itself
// a moment later, so 'close' is NOT this helper's job -- but the Duplex getters read the
// same two slots, and node's errorOrDestroy fills state.errored BEFORE the event, not at
// the emit (destroy.js checkError). Same moment here: the nextTick that carries the
// event is the nextTick that ran the flag set in emitErrorCloseNT anyway.
function emitErrorOnlyNT(target, err) {
  target._errorEmitted = true;
  if (target._streamErrored === undefined) {
    target._streamErrored = err;
  }
  target.emit('error', err);
}

// 'end' with the Duplex bookkeeping: readableEnded/buffer-free readable read node's
// endEmitted bit, and the bit flips at the delivery, not at the schedule.
function emitEndNT(target) {
  if (target._eofEmitted === true) {
    return; // the 'end' of a Duplex is once-only; the drain paths can re-arm it
  }
  target._eofEmitted = true;
  target.emit('end');
}

// node's onStreamTrailers (internal/http2/core.js), the callback nghttp2 runs when the
// writable half of a stream that asked for trailers finishes. Two parts of it are easy
// to lose: `trailersReady` is set before the destroyed/closed check (so a stream that is
// already gone is still marked ready), and when nothing is listening for the event node
// does not leave the deferred END_STREAM outstanding -- it sends an empty trailer block
// itself and closes. An empty block is not a header section on the wire: it is the withheld
// END_STREAM on a zero-length DATA, see sendTrailers() below. Without that last part a
// `respond({waitForTrailers:true})` followed by `end()` with no 'wantTrailers' handler hangs
// the stream forever, which is exactly what upstream's
// test-http2-no-wanttrailers-listener.js tests.
//
// h2lean's compat layer is not a subscriber (see emit() below), so `false` from emit()
// does not by itself mean nobody answered: the compat handler calls sendTrailers() from
// inside the dispatch, and the sentTrailers check is what sees that it did.
function wantTrailersNT(stream) {
  stream._trailersReady = true;
  if (stream._destroyed || stream.closed) {
    return;
  }
  if (!stream.emit('wantTrailers') && !stream.sentTrailers) {
    stream.sendTrailers({});
  }
}

// The tick body of _scheduleFinish, a named function rather than a closure: it runs
// once per finished stream, and a per-response allocation on the compat finish path
// was measured into the regression item 44 closes.
// Not _destroyed here: a stream whose both halves close in the same turn the
// writable ends flips ST_CLOSED synchronously (_closeNow) while the close EVENTS
// are deferred -- and node's order for that shape is 'finish' before 'close',
// with writableFinished true at the close (measured). The only cancel is a
// writable that never drained: octets still parked on window credit.
function finishNT(stream) {
  stream._finishQueued = false;
  if (stream._writableFinished || stream._queued !== null) {
    return;
  }
  stream._writableFinished = true;
  stream.emit('finish');
}

// 'end' and 'close' for a stream whose two halves finished in the same turn.
// They were already going to run in the same tick drain, so folding them into
// one callback only removes one TickObject per request.
function emitEndCloseNT(target) {
  if (target._finishFuse) {
    // the finish work rides here, ahead of every state this tick flips: the separate
    // tick it replaces ran in the same drain, directly before this callback, when the
    // session reference and _closeDelivered were still what end() left them.
    target._finishFuse = false;
    finishNT(target);
  }
  target._closeDelivered = true;
  // node clears the stream's session reference in _destroy, before any of the close
  // events go out (internal/http2/core.js:2546) -- see _closeNow for why the drop waits
  // for this tick here.
  target.session = undefined;
  if (target._eofEmitted !== true) {
    target._eofEmitted = true;
    target.emit('end');
  }
  target.emit('close');
}

// The plain-close half of the same pair: 'close' for a stream whose both halves finished
// in one turn, with no 'end' owed. Marks the node-equivalent close moment -- see
// _closeDelivered above.
function emitCloseDeliveredNT(target) {
  if (target._finishFuse) {
    target._finishFuse = false;
    finishNT(target);
  }
  target._closeDelivered = true;
  target.session = undefined;
  target.emit('close');
}

// The scheduled half of the unread-request auto-close -- see _maybeAutoClose
// below for the rule and its measurement. The unread request half reports 'end'
// here, before the 'close' _destroy schedules behind it: node's trace for the
// shape does the same (test/event-order.test.js, scenario eof-body) -- the
// readable side is finished by the close, never having been read.
function autoCloseNT(stream) {
  if (stream._destroyed) {
    return;
  }
  stream._tick(emitEndNT, stream);
  stream._destroy(NO_ERROR, true);
}

// node's onFileUnpipe closes an owned descriptor without caring about the error; the
// same empty callback goes to every fs.close the file paths issue.
function noopClose() {}

// The read chunk of the file pump. node's StreamPipe sizes its reads internally; the
// boundaries are not wire-visible here (each read feeds write(), which frames DATA by
// maxFrameSize and the flow-control windows either way), so a plain 64 KiB read is used.
const FILE_CHUNK = 65536;

// node tests `fd instanceof fsPromisesInternal.FileHandle`, but node:fs/promises does
// not export the class (it lives behind --expose-internals), so a real handle is
// recognised by its constructor name and the numeric fd member: an fs.promises.open()
// instance passes, a plain { fd } object does not. A subclass or a same-named replica
// passes too, which is the same leniency node's instanceof shows to subclasses.
const isFileHandle = (v) =>
  typeof v === 'object' && v !== null && typeof v.fd === 'number' &&
  typeof v.close === 'function' && v.constructor != null &&
  v.constructor.name === 'FileHandle';

// node's ERR_INVALID_ARG_TYPE received-tail (lib/internal/errors.js), measured against
// a live v26.12.1 respondWithFD: a named function renders `function ${name}` -- with
// the trailing space an anonymous one keeps --, instances name their constructor,
// primitives their typeof with the inspected value, null/undefined stand alone.
function receivedArgType(v) {
  switch (typeof v) {
    case 'function':
      return `function ${v.name}`;
    case 'object':
      if (v === null) {
        return 'null';
      }
      return v.constructor != null
        ? `an instance of ${v.constructor.name}` : 'an object with null prototype';
    case 'undefined':
      return 'undefined';
    case 'string':
      return `type string (${inspect(v)})`;
    case 'symbol':
      return `type symbol (${String(v)})`;
    default:
      return `type ${typeof v} (${inspect(v)})`;
  }
}

// The two TypeError shapes the argument guards raise, measured on the same binary:
// 'The "fd" argument must be of type number or an instance of FileHandle. Received ...'
// and `The property 'options.offset' is invalid. Received ${inspect(v)}`.
function argTypeError(msg, v) {
  const err = new TypeError(`${msg} Received ${receivedArgType(v)}`);
  err.code = 'ERR_INVALID_ARG_TYPE';
  return err;
}

function propertyValueError(name, v) {
  const err = new TypeError(
    `The property 'options.${name}' is invalid. Received ${inspect(v)}`);
  err.code = 'ERR_INVALID_ARG_VALUE';
  return err;
}

// node's options guard (assertIsObject plus the explicit checks of respondWithFD,
// internal/http2/core.js): an undefined options is an empty one, null and primitives
// are refused, and -- measured -- an array is refused for options (unlike the headers
// argument). offset/length/statCheck keep node's `!== undefined` tests, so a null
// offset is refused exactly the way a string one is.
function fdOptions(options) {
  if (options !== undefined &&
      (options === null || typeof options !== 'object' || Array.isArray(options))) {
    throw argTypeError('The "options" argument must be of type object.', options);
  }
  const opts = options === undefined ? {} : { ...options };
  if (opts.offset !== undefined && typeof opts.offset !== 'number') {
    throw propertyValueError('offset', opts.offset);
  }
  if (opts.length !== undefined && typeof opts.length !== 'number') {
    throw propertyValueError('length', opts.length);
  }
  if (opts.statCheck !== undefined && typeof opts.statCheck !== 'function') {
    throw propertyValueError('statCheck', opts.statCheck);
  }
  return opts;
}

// node's prepareResponseHeadersObject (internal/http2/core.js): a null-prototype copy
// of the caller's object with ':status' coerced in, so a statCheck that rewrites
// 'content-length' lands on the copy -- which is also what sentHeaders reports,
// exactly where node's kSentHeaders has it. The generated date is left to hdr.block,
// whose sendDate rule is the one prepare applies too. Status validation happens here,
// before the payload-forbidden check -- measured: ':status': 700 throws
// ERR_HTTP2_STATUS_INVALID out of the call, and ':status': '700' is coerced to 700
// first. The array form passes through untouched (hdr.block handles pairs natively);
// node's for..in over an array copies the index keys into the copy and sends field
// names '0', '1', ... instead -- the junk shape the header comment documents.
function prepareResponseHeadersObject(headersParam) {
  if (headersParam !== undefined &&
      (headersParam === null || typeof headersParam !== 'object')) {
    throw argTypeError('The "headers" argument must be an instance of Array or Object.',
      headersParam);
  }
  if (Array.isArray(headersParam)) {
    return { headers: headersParam, statusCode: 0, isArray: true };
  }
  const copy = { __proto__: null };
  let statusCode;
  // node guards the copy on oldHeaders !== null && !== undefined (core.js): a missing
  // headers argument is a valid response -- respondWithFD(fd) with no fields -- and an
  // unguarded Object.keys would turn it into a session-killing TypeError
  if (headersParam !== undefined && headersParam !== null) {
    const keys = Object.keys(headersParam);
    for (let i = 0; i < keys.length; i++) {
      const key = keys[i];
      copy[key] = headersParam[key];
      if (key === ':status') {
        statusCode = copy[key];
      }
    }
    copy[hdr.KSensitiveHeaders] = headersParam[hdr.KSensitiveHeaders];
  }
  statusCode = copy[':status'] = (statusCode | 0) || 200;
  if (statusCode < 200 || statusCode > 599) {
    throw errorOf('ERR_HTTP2_STATUS_INVALID', `Invalid status code: ${statusCode}`);
  }
  const neverIndex = copy[hdr.KSensitiveHeaders];
  if (neverIndex !== undefined && !Array.isArray(neverIndex)) {
    const err = new TypeError(
      `The property 'headers[http2.neverIndex]' is invalid. Received ${inspect(neverIndex)}`);
    err.code = 'ERR_INVALID_ARG_VALUE';
    throw err;
  }
  return { headers: copy, statusCode, isArray: false };
}

const {
  ST_OPEN, ST_HALF_CLOSED_LOCAL, ST_HALF_CLOSED_REMOTE, ST_CLOSED, NO_ERROR, PROTOCOL_ERROR,
  INTERNAL_ERROR
} = frames;

class Http2Stream extends Stream {
  constructor(session, id) {
    super();
    this.id = id;
    this.session = session;
    // The session's one tick route -- node's queue or the batched pump of
    // lib/fast-tick.js; every deferred callback of this stream goes through it.
    this._tick = session._tick;
    this.rstCode = 0;
    this._closedFlag = false;
    // What respond() put on the wire, for the `sentHeaders` getter below: the caller's map
    // plus the two values the encoder resolved. node keeps the same three pieces
    // (kRawHeaders / kSentHeaders, internal/http2/core.js:2225).
    this._sentSrc = undefined;
    this._sentStatus = 0;
    this._sentDate = undefined;
    this._sentView = undefined;
    // sentInfoHeaders stays unset until the first informational block: node's
    // kInfoHeaders is created by the first additionalHeaders() call
    // (internal/http2/core.js:3285) and the getter reads undefined before it.
    this.sentTrailers = undefined;
    // The inbound request, as the session's accept path scanned it off the
    // field list in one pass (lib/server/Http2ServerSession.js): the :method the HEAD checks
    // here and the compat CONNECT check read, :path for req.url, and the
    // stable list the compat request object builds from at the first read
    // (OPTIMIZATION.md item 49). _reqFields is null when no compat server
    // owns the session and no raw list was asked for; _requestHeaders above
    // stays unset until the object exists.
    this._reqFields = null;
    this._reqMethod = undefined;
    this._reqPath = undefined;
    this._reqSensitive = undefined;
    this.headersSent = false;
    this.pending = true;
    this.aborted = false;
    this.endAfterHeaders = false;
    this.allowHalfOpen = false;
    this._state = {
      state: ST_OPEN,
      weight: 16,
      sumDependencyWeight: 0,
      localClose: 0,
      remoteClose: 0,
      localWindowSize: session.localSettings.initialWindowSize
    };
    this._sendWin = session.remoteSettings.initialWindowSize;
    this._recvUsed = 0; // inbound bytes not yet released as credit
    this._unannounced = 0; // ...consumed but not yet sent back as credit
    this._expLen = -1; // content-length promised by the request, -1 = nothing
    this._bodyLen = 0; // ...octets of body actually received
    this._queued = null; // Buffers waiting on window credit
    this._pending = null; // inbound chunks nobody has read yet
    this._pipes = null; // destinations of pipe(), node's state.pipes
    this._awaitDrain = null; // ...a dest whose false write still parks the flow
    this._endPending = false; // END_STREAM arrived with no reader
    this._consumeState = 0; // 0 no reader, 1 delivering, 2 reader is full
    this._endQueued = false;
    this._corked = 0; // Writable cork count -- a stub, not a write buffer (see cork()/uncork())
    this._gracefulClose = false; // both halves closed on their own terms (_closeNow)
    // node's closed/destroyed flip only when nghttp2 has actually closed the stream -- for
    // a local end() that is when the send loop has carried the END_STREAM out, a tick after
    // the call. h2lean flips its state inside the call (see _closeNow), so the flag marks
    // the node-equivalent moment: the graceful close's event delivery. pushAllowed reads
    // it to keep the same-turn window node keeps open.
    this._closeDelivered = false;
    this._waitForTrailers = false;
    // node's `state.trailersReady` (internal/http2/core.js onStreamTrailers): the
    // permission to call sendTrailers(), granted by the 'wantTrailers' callback and
    // NOT by the waitForTrailers option. node keeps the two separate -- calling
    // sendTrailers() after respond({waitForTrailers:true}) but before 'wantTrailers'
    // has fired throws ERR_HTTP2_TRAILERS_NOT_READY, measured live.
    this._trailersReady = false;
    // set by endWithStagedEnd(): the END_STREAM octets are already in the outbound
    // batch, so sendTrailers() closes the stream without staging a second one, and
    // addTrailers() after end() recalls the frame instead
    this._esStaged = false;
    this._pendingTrailers = null; // trailer block waiting behind a queued body
    this._pendingTrailersBound = 0; // ...and its outbound estimate, checked when it drains
    // A refused outbound HEADERS (session._refuseBlock) left the wire a step behind the
    // application: no response HEADERS means no DATA may follow, and no END_STREAM means
    // the stream must not close gracefully. An informational block sets neither.
    // A refused PUSH_PROMISE sets it on the PROMISED stream at construction, before the
    // pushStream callback runs: nghttp2 has already closed that stream, so the respond()
    // and end() the callback makes submit into nothing (session._refusePush).
    this._blockRefused = false;
    this._destroyed = false;
    // The compat layer's handler for this stream's events, or null when the
    // application uses the stream API. See emit() below.
    this._compatDispatch = null;
    // node's `_writableState.ending`: the writable side has been told to end, whether
    // or not the last octet has been accepted yet. It is what decides 'aborted' in
    // node's closeStream (`if (!ending) emit('aborted')`), and the file paths set it
    // EARLY -- node's processRespondWithFD calls self.end() before the pump starts --
    // which is why a respondWithFD interrupted by a destroy reports no 'aborted'
    // (measured: only 'close' with writableFinished false). _state.localClose does not
    // cover that: it stays 0 until the pump reaches EOF.
    this._ending = false;
    // The writable-side finish state. 'finish' reports that every octet the
    // application handed to this stream (body writes or a file pump) has been
    // accepted by the session; writableFinished reads the flag set right
    // before the event. Both stay false for a stream destroyed before
    // completion (measured on v26.12.1: an abort after respondWithFD reports
    // 'close' with writableFinished false and no 'finish').
    this._writableFinished = false;
    this._finishQueued = false;
    // The finish work carried into a close-delivery tick scheduled by the same call
    // of _endLocalSide (see the fuse there) instead of a nextTick of its own.
    this._finishFuse = false;
  }

  get destroyed() {
    return this._destroyed;
  }
  get closed() {
    // node's STREAM_FLAGS_CLOSED (core.js:2458) -- set by close() at entry, so the
    // second-call guard holds even while the teardown waits on 'finish'; the state
    // check keeps the machinery paths (peer RST, destroy) answering as they did.
    return this._closedFlag === true || this._state.state === ST_CLOSED;
  }
  // node's public state getter answers {} once the stream is destroyed
  // (internal/http2/core.js:2304, `if (this.destroyed || id === undefined)`);
  // internal code reads _state directly, the way node reads kState.
  get state() {
    return this._destroyed ? {} : this._state;
  }

  // node's sentHeaders is the message that went out, not the object respond() was given:
  // a null-prototype map carrying the coerced ':status' number and the `date` the stack
  // generated (prepareResponseHeadersObject, internal/http2/core.js:2677-2708). Built on
  // the first read and kept, so repeated reads give one object the way node's memoized
  // kSentHeaders does, and a response nobody inspects pays no copy. A pushed stream's map
  // is a request, not a response, and pushStream() fills it directly.
  get sentHeaders() {
    if (this._sentView !== undefined) {
      return this._sentView;
    }
    if (this._sentSrc === undefined) {
      return undefined;
    }
    this._sentView = hdr.responseView(this._sentSrc, this._sentStatus, this._sentDate);
    return this._sentView;
  }

  // --- the Duplex state surface ------------------------------------------------
  //
  // Measured member-by-member off a live node server stream and read out of node's own
  // internals (internal/streams/readable.js, internal/streams/writable.js, core.js
  // bufferSize/headRequest; tools/probe-duplex-surface.js is the transcript, and
  // test/duplex-surface.test.js pins the table). Every getter is computed from state this
  // file already keeps, plus five lazily-set booleans (_eofEmitted, _errorEmitted,
  // _dataRead, _flowing, _needDrain) written at the event/decision points below --
  // no constructor additions, nothing allocated unless an application reads the member.
  //
  // The one deliberate divergence: writableLength/writableBuffer/bufferSize report the
  // octets THIS stream still parks on window credit. node counts the bytes sitting in the
  // JS Writable buffer before nghttp2 takes them (writableLength) PLUS the ones nghttp2
  // holds (core.js bufferSize = writeQueueSize + writableLength, which double-counts a
  // stalled write: measured 4096 queued reads 4096 and 8192); h2lean accepts a write into
  // the session's staging buffer inside the call, so there is no JS-side buffer to show.
  // Same write-through decision as the cork stub (header above, test/cork-parity.test.js).

  // node: `!r.destroyed && !r.errorEmitted && !r.endEmitted` -- readable-side, not
  // half-open-ness: a stream that has emitted 'end' reads false with both halves alive.
  get readable() {
    return !this._destroyed && this._errorEmitted !== true && this._eofEmitted !== true;
  }

  // node's readableDidRead is the dataEmitted bit (readable.js:1857): true once any
  // delivery of octets happened -- through a 'data' event OR a successful read(), because
  // node's read() itself emits 'data' on every chunk it hands back (readable.js read()
  // tail, measured: three reads delivered three data events to a listener attached for
  // the second one).
  get readableDidRead() {
    return this._dataRead === true;
  }

  // endEmitted, not "the peer's END arrived": false until THIS stream has emitted 'end'.
  get readableEnded() {
    return this._eofEmitted === true;
  }

  // node's tri-state (readable.js:1901): null until anything ever touches the readable
  // side, true while it flows, false while paused. Measured boundaries: attaching a
  // 'readable' listener reads false, a 'data' listener or resume() reads true, pause()
  // reads false again, and a destroyed stream reads false. The compat path never sets it
  // -- node's compat reads the stream through a 'readable' subscription, so a getter read
  // on a compat stream reports false there; h2lean's compat dispatch does not subscribe
  // (AGENTS.md 5), so an untouched compat-mode stream reads null. Written-up divergence,
  // invisible unless an application mixes the two APIs.
  get readableFlowing() {
    return this._flowing === undefined ? null : this._flowing;
  }

  // node: `readable !== false && (destroyed || errored) && !endEmitted`.
  get readableAborted() {
    return (this._destroyed || this._streamErrored !== undefined) &&
      this._eofEmitted !== true;
  }

  get readableEncoding() {
    return this._encoding === undefined ? null : this._encoding;
  }

  get readableHighWaterMark() {
    return READABLE_HWM;
  }

  get readableObjectMode() {
    return false;
  }

  get readableLength() {
    const pending = this._pending;
    if (pending === null) {
      return 0;
    }
    let n = 0;
    for (let i = 0; i < pending.length; i++) {
      const c = pending[i];
      n += c.length === undefined ? c.data.length : c.length;
    }
    return n;
  }

  get readableBuffer() {
    // node returns the buffer list itself; h2lean hands out a copy -- the live array would
    // let the caller splice chunks out from under the replay queue. Pushed entries are
    // reported as the buffers they hold, which is what node's list shows.
    const pending = this._pending;
    if (pending === null) {
      return [];
    }
    const out = new Array(pending.length);
    for (let i = 0; i < pending.length; i++) {
      const c = pending[i];
      out[i] = c.length === undefined ? c.data : c;
    }
    return out;
  }

  // node: `(kEnding | kEnded | kDestroyed | kErrored) === 0`.
  get writable() {
    return !this._destroyed && !this._ending && this._streamErrored === undefined;
  }

  // node's kEnding bit. A plain destroy() ends the writable inside closeStream
  // (`if (!ending) stream.end()`, core.js:2088) -- h2lean reports that without touching
  // _ending (which carries the 'aborted' decision); a destroy WITH an error does not set
  // it, because node's end() skips kEnding on an errored writable (writable.js:876) --
  // measured: the push-after-EOF snapshot reads writableEnded false with writable false.
  get writableEnded() {
    return this._ending || (this._destroyed && this._streamErrored === undefined);
  }

  get writableObjectMode() {
    return false;
  }

  get writableLength() {
    const queued = this._queued;
    if (queued === null) {
      return 0;
    }
    let n = 0;
    for (let i = 0; i < queued.length; i++) {
      n += queued[i].length;
    }
    return n;
  }

  get writableBuffer() {
    return this._queued === null ? [] : this._queued.slice();
  }

  // node: `kNeedDrain` set and neither destroyed nor ending. h2lean flips the flag from
  // the write()/end() accept verdict -- false when the window still takes bytes, true
  // when the send queue parked them -- and the session clears it as the queue drains.
  get writableNeedDrain() {
    return this._needDrain === true && !this._destroyed && !this._ending;
  }

  // core.js:2215: `writeQueueSize + writableLength`. The nghttp2 queue this file has no
  // equivalent for (write-through, header above), so the second term is the whole number.
  get bufferSize() {
    return this.writableLength;
  }

  // node keeps one `errored` per half; the public getter is the READABLE one
  // (readable.js:1939). It holds the Error an 'error' is delivering, set when destroy
  // runs with an error (destroy.js checkError), not when the event fires.
  get errored() {
    return this._streamErrored === undefined ? null : this._streamErrored;
  }

  // core.js: `!!(flags & STREAM_FLAGS_HEAD_REQUEST)`, set at stream creation from the
  // request line. Same fact in h2lean, read where respond() tests it already: the flag
  // source is the request map, so there is no state to keep out of sync.
  get headRequest() {
    return this._reqMethod === 'HEAD';
  }

  respond(headers, options) {
    // node guards the stream's life first (internal/http2/core.js respond():
    // `if (this.destroyed || this.closed) throw new ERR_HTTP2_INVALID_STREAM()`),
    // then the one-response rule. Neither throws emits 'error' on the stream --
    // measured on v26.12.1: a second respond() throws ERR_HTTP2_HEADERS_SENT
    // ("Response has already been initiated.") with no 'error' event. An emit here
    // throws out of a stream that has no 'error' listener, which turns the
    // application's own throw into an uncaught exception node never produces.
    if (this._destroyed || this.closed) {
      throw errorOf('ERR_HTTP2_INVALID_STREAM', 'The stream has been destroyed');
    }
    if (this.headersSent) {
      throw errorOf('ERR_HTTP2_HEADERS_SENT', 'Response has already been initiated.');
    }
    // respond() with no headers is legal (node's prepareResponseHeaders defaults
    // the block to {}; the upstream HEAD-push test answers a push that way).
    if (headers === undefined) {
      headers = {};
    }
    const opts = options || {};
    // node closes the writable itself for a HEAD request (respond(),
    // internal/http2/core.js: `this.headRequest === true -> this.end()`), and a
    // pushed stream whose end() already ran answers with END_STREAM on the
    // HEADERS. Measured on the wire against live node: node puts
    // HEADERS/ES/EH and no DATA for both shapes; h2lean used to leave a regular
    // HEAD answer open and send the body, which nghttp2 reads as a protocol error.
    const head = this._reqMethod === 'HEAD';
    // node puts a `date` on every response of this API too: prepareResponseHeadersObject()
    // (internal/http2/core.js:2702) adds one unless the application set one itself or
    // `options.sendDate` says otherwise -- and its test is `sendDate == null || sendDate`,
    // so the default is on and only an explicit false (or any other falsy value) turns it
    // off. Measured against a live node server: respond({':status':200}) carries a date,
    // respond({':status':204}) and 304 do too, and sendDate:false removes it.
    const sendDate = opts.sendDate == null ? true : !!opts.sendDate;
    // node reads the never-indexed names only off the headers object's sensitiveHeaders
    // symbol (buildNgHeaderString reads arrayOrMap[kSensitiveHeaders],
    // internal/http2/util.js) -- there is no options.sensitiveHeaders for node to ignore.
    const block = hdr.block(headers, { sendDate }, this.session);
    // Read the encoder's result slots before anything else can build a block: they are
    // what `sentHeaders` reports, so they have to be this response's, not a later one's.
    this._sentSrc = headers;
    this._sentStatus = hdr.sent.status;
    this._sentDate = hdr.sent.date;
    const bound = hdr.sent.bound;
    this.headersSent = true;
    this.pending = false;
    this._waitForTrailers = !!opts.waitForTrailers;
    // node does not infer END_STREAM from the request having ended: the local
    // side only closes when the application says so -- except for the two shapes
    // above, where node's own end() has already run or runs inside respond().
    const empty = opts.endStream === true || head || this._endQueued;
    if (this._blockRefused || this.session.sendHeaders(this.id, block, empty, bound)) {
      // The response HEADERS never reached the wire, so the stream never opened for a
      // body: nghttp2's response-DATA predicate requires NGHTTP2_STREAM_OPENED
      // (nghttp2_session_predicate_data_send, nghttp2_session.c), which only a sent
      // response HEADERS reaches. Measured on v26.12.1: the wire carries RST_STREAM(6)
      // and the GOAWAYs -- no HEADERS and no DATA, even for end('hello').
      this._blockRefused = true;
    }
    if (empty) {
      // This response has already carried END_STREAM, and nothing may follow it on this
      // stream: RFC 9113 6.1 puts a trailing HEADERS *before* the close, and node shows
      // what that means for this combination -- respond({waitForTrailers:true,
      // endStream:true}) puts a single HEADERS/ES/EH on the wire and no trailer block.
      // So the outstanding request for trailers is dropped instead of answered after the
      // stream is closed, and 'wantTrailers' is not emitted for a stream that cannot send.
      this._waitForTrailers = false;
      this._ending = true;
      this._endLocalSide();
    }
    return this;
  }

  // --- file responses (respondWithFD / respondWithFile) ---
  //
  // The step order below is node's respondWithFD (internal/http2/core.js), each guard
  // measured against a live v26.12.1: stream guards, the options copy and its
  // offset/length/statCheck checks, the waitForTrailers flag (before the fd is
  // validated -- an invalid fd with waitForTrailers set still marks the stream for
  // trailers), the fd argument itself, ownsFd = false, the prepared header copy, and
  // the payload-forbidden statuses (204/205/304 and a HEAD request). respondWithFile
  // is the same list with fs.open in front, ownsFd = true, and its own
  // non-regular-file rules.
  //
  // A FileHandle instance is accepted wherever node accepts one; `this.ownsFd` is set
  // unconditionally on each path -- node does the same, so an application that pre-set
  // stream.ownsFd before respondWithFD has it clobbered there.

  respondWithFD(fd, headers, options) {
    if (this._destroyed || this.closed) {
      throw errorOf('ERR_HTTP2_INVALID_STREAM', 'The stream has been destroyed');
    }
    if (this.headersSent) {
      throw errorOf('ERR_HTTP2_HEADERS_SENT', 'Response has already been initiated.');
    }
    const opts = fdOptions(options);
    if (opts.waitForTrailers) {
      this._waitForTrailers = true;
    }
    if (isFileHandle(fd)) {
      fd = fd.fd;
    } else if (typeof fd !== 'number') {
      throw argTypeError(
        'The "fd" argument must be of type number or an instance of FileHandle.', fd);
    }
    this.ownsFd = false;
    const sendDate = opts.sendDate == null ? true : !!opts.sendDate;
    const { headers: prepared, statusCode } = prepareResponseHeadersObject(headers);
    const head = this._reqMethod === 'HEAD';
    if (statusCode === 204 || statusCode === 205 || statusCode === 304 || head) {
      throw errorOf('ERR_HTTP2_PAYLOAD_FORBIDDEN',
        `Responses with ${statusCode} status must not have a payload`);
    }
    if (opts.statCheck !== undefined) {
      // node's doSendFD: the statCheck sees (stat, headers-copy, statOptions) with
      // statOptions defaulted to { offset: 0, length: -1 } -- on this path node never
      // injects 'content-length' and never checks that the fd is a regular file; both
      // are the application's job through the statCheck callback (which is exactly
      // what upstream's test-http2-respond-file-fd-range.js does). Returning false
      // cancels without touching the descriptor: on this path the application owns it.
      fs.fstat(fd, (err, stat) => {
        if (err) {
          this.destroy(err);
          return;
        }
        if (this._destroyed || this.closed) {
          this.destroy(errorOf('ERR_HTTP2_INVALID_STREAM', 'The stream has been destroyed'));
          return;
        }
        const statOptions = {
          offset: opts.offset !== undefined ? opts.offset : 0,
          length: opts.length !== undefined ? opts.length : -1
        };
        if (opts.statCheck.call(this, stat, prepared, statOptions) === false ||
            this.headersSent) {
          return;
        }
        this._processRespondWithFD(fd, prepared, statOptions.offset | 0,
          statOptions.length | 0, sendDate);
      });
      return;
    }
    this._processRespondWithFD(fd, prepared, opts.offset, opts.length, sendDate);
  }

  respondWithFile(path, headers, options) {
    if (this._destroyed || this.closed) {
      throw errorOf('ERR_HTTP2_INVALID_STREAM', 'The stream has been destroyed');
    }
    if (this.headersSent) {
      throw errorOf('ERR_HTTP2_HEADERS_SENT', 'Response has already been initiated.');
    }
    const opts = fdOptions(options);
    if (opts.waitForTrailers) {
      this._waitForTrailers = true;
    }
    this.ownsFd = true;
    const sendDate = opts.sendDate == null ? true : !!opts.sendDate;
    const { headers: prepared, statusCode, isArray } =
      prepareResponseHeadersObject(headers);
    const head = this._reqMethod === 'HEAD';
    if (statusCode === 204 || statusCode === 205 || statusCode === 304 || head) {
      throw errorOf('ERR_HTTP2_PAYLOAD_FORBIDDEN',
        `Responses with ${statusCode} status must not have a payload`);
    }
    fs.open(path, 'r', (err, fd) => {
      const onError = typeof opts.onError === 'function' ? opts.onError : null;
      if (err) {
        if (onError) {
          onError(err);
        } else {
          this.destroy(err);
        }
        return;
      }
      if (this._destroyed || this.closed) {
        fs.close(fd, noopClose);
        return;
      }
      fs.fstat(fd, (err2, stat) => {
        if (err2) {
          fs.close(fd, noopClose);
          if (onError) {
            onError(err2);
          } else {
            this.destroy(err2);
          }
          return;
        }
        // node's doSendFileFD: for a non-regular file, any seek option at all (or a
        // directory) is refused -- with the descriptor closed either way, and the
        // error routed through options.onError when the application gave one. A
        // non-regular file that survives the check gets node's unseekable sentinel
        // (-1, -1) in the copy; note node's `!== undefined || > 0` pair, kept as
        // measured.
        if (!stat.isFile()) {
          const isDirectory = stat.isDirectory();
          if ((opts.offset !== undefined || opts.offset > 0) ||
              (opts.length !== undefined || opts.length >= 0) || isDirectory) {
            fs.close(fd, noopClose);
            const e = isDirectory
              ? errorOf('ERR_HTTP2_SEND_FILE', 'Directories cannot be sent')
              : errorOf('ERR_HTTP2_SEND_FILE_NOSEEK',
                'Offset or length can only be specified for regular files');
            if (onError) {
              onError(e);
            } else {
              this.destroy(e);
            }
            return;
          }
          opts.offset = -1;
          opts.length = -1;
        }
        if (this._destroyed || this.closed) {
          fs.close(fd, noopClose);
          this.destroy(errorOf('ERR_HTTP2_INVALID_STREAM', 'The stream has been destroyed'));
          return;
        }
        const statOptions = {
          offset: opts.offset !== undefined ? opts.offset : 0,
          length: opts.length !== undefined ? opts.length : -1
        };
        if ((typeof opts.statCheck === 'function' &&
             opts.statCheck.call(this, stat, prepared) === false) || this.headersSent) {
          // on this path the stack owns the descriptor: a cancelled statCheck closes it
          fs.close(fd, noopClose);
          return;
        }
        if (stat.isFile()) {
          statOptions.length = statOptions.length < 0
            ? stat.size - (+statOptions.offset)
            : Math.min(stat.size - (+statOptions.offset), statOptions.length);
          if (!isArray) {
            prepared['content-length'] = statOptions.length;
          }
        }
        // node passes options.offset (post-mutation), not statOptions.offset
        this._processRespondWithFD(fd, prepared, opts.offset | 0,
          statOptions.length | 0, sendDate);
      });
    });
  }

  // node's processRespondWithFD: the HEADERS_SENT flag goes up BEFORE the fields are
  // validated, so a bad field name leaves headersSent true and takes the destroy path
  // below -- measured, the call does not throw. node also calls self.end() here --
  // the writable is "ending" from this turn on, which is why an interrupted file
  // pipe reports no 'aborted' -- while the END_STREAM itself waits for the pump's
  // EOF. The prepared copy is what sentHeaders reports (node's kSentHeaders = the
  // copy), and the encoding error and a refused block both leave the descriptor
  // with its owner.
  _processRespondWithFD(fd, prepared, offset, length, sendDate) {
    this.headersSent = true;
    this.pending = false;
    this._ending = true;
    let block;
    try {
      block = hdr.block(prepared, { sendDate }, this.session);
    } catch (err) {
      if (this.ownsFd) {
        fs.close(fd, noopClose);
      }
      this.destroy(err);
      return;
    }
    this._sentSrc = prepared;
    this._sentStatus = hdr.sent.status;
    this._sentDate = hdr.sent.date;
    const bound = hdr.sent.bound;
    if (this._blockRefused || this.session.sendHeaders(this.id, block, false, bound)) {
      this._blockRefused = true;
      // node has already called self.end() by this point (processRespondWithFD ends
      // the writable before the wire write), so the half-close happens even here.
      this._endLocalSide();
      return;
    }
    this._startFilePipe(fd, offset, length);
  }

  // node's startFilePipe: read the descriptor in chunks and hand each to the writable
  // side, end at EOF, honour the write path's backpressure; teardown closes an owned
  // descriptor (node's onFileUnpipe), and a read error other than EOF raises
  // NGHTTP2_INTERNAL_ERROR on the stream -- the client then reports
  // ERR_HTTP2_STREAM_ERROR with that rstCode, the shape upstream's
  // test-http2-respond-file-fd-invalid.js pins. The reads go through write()/end(),
  // so credit, the outbound batch and the session hold behave exactly as for a body
  // written by hand.
  _startFilePipe(fd, offset, length) {
    const pump = {
      remaining: length === undefined || length < 0 ? Infinity : length,
      position: offset === undefined || offset < 0 ? -1 : offset,
      stopped: false
    };
    this.once('close', () => {
      pump.stopped = true;
      if (this.ownsFd) {
        fs.close(fd, noopClose);
      }
    });
    const step = () => {
      if (pump.stopped || this._destroyed) {
        return;
      }
      const want = Math.min(FILE_CHUNK, pump.remaining);
      const buf = Buffer.allocUnsafe(want);
      const pos = pump.position < 0 ? null : pump.position;
      fs.read(fd, buf, 0, want, pos, (err, n) => {
        if (pump.stopped || this._destroyed) {
          return;
        }
        if (err && err.code !== 'EOF') {
          this.destroy(streamErrorOf(frames.INTERNAL_ERROR));
          return;
        }
        if (n === 0) {
          this._pumpEnd();
          return;
        }
        pump.remaining -= n;
        if (pump.position >= 0) {
          pump.position += n;
        }
        const view = n === want ? buf : buf.subarray(0, n);
        if (this.write(view)) {
          if (pump.remaining > 0) {
            step();
          } else {
            this._pumpEnd();
          }
        } else {
          this.once('drain', step);
        }
      });
    };
    step();
  }

  // The file pump's EOF. node's pump never runs Writable.end: StreamPipe writes into
  // the nghttp2 handle directly (core.js startFilePipe), the writable side was closed
  // in processRespondWithFD (`self._final = null; self.end()`) and the application's
  // end() is the no-op Writable.end() is on an ended stream. h2lean's pump shares the
  // application's write()/sendData path, so its EOF mirrors end()'s body without the
  // ended-guard, and the same waitForTrailers split applies.
  _pumpEnd() {
    const oweTrailers = this._waitForTrailers;
    this.session.sendData(this, EMPTY, !oweTrailers);
    if (oweTrailers) {
      this._endLocalSide();
    }
  }

  write(chunk, encoding, cb) {
    if (typeof encoding === 'function') {
      cb = encoding; encoding = undefined;
    }
    // The response starts itself if the application never called respond(). Node does this on
    // the first WRITE of a server stream, not on the first end(): measured, `write('x')` alone
    // puts HEADERS{:status 200} on the wire ahead of the DATA. Doing it here as well is what
    // keeps DATA from arriving on a stream that has no response headers yet -- a peer that sees
    // DATA first has nothing to attach it to, and nghttp2 answers that with a stream error.
    // The started response may itself end the writable (a HEAD request, see respond()),
    // so the after-end check below runs after this, not before.
    if (!this.headersSent && !this._endQueued && this._state.localClose !== 1) {
      this.respond({ ':status': 200 });
    }
    if (this._endQueued || this._state.localClose === 1) {
      // node: Writable's _write answers ERR_STREAM_WRITE_AFTER_END ("write after
      // end") through the callback and errorOrDestroy -- which emits 'error' and
      // destroys a LIVE stream, but is a no-op on one already destroyed
      // (internal/streams/writable.js; measured v26.12.1, pinned by
      // test/upstream-push.test.js, session-destroy).
      const err = errorOf('ERR_STREAM_WRITE_AFTER_END', 'write after end');
      if (cb) {
        this._tick(cb, err);
      }
      if (!this._destroyed) {
        this.destroy(err);
      } else if (this._gracefulClose) {
        // node's close is asynchronous, so a write in the same turn as the
        // respond()/end() that finished the stream still hits a LIVE writable:
        // errorOrDestroy emits 'error' (measured on live node: the HEAD-push shape,
        // respond() then write()). h2lean closes synchronously, so
        // the event is owed here instead. A reset or a session destroy is not
        // this shape -- there node's errorOrDestroy is a no-op and no 'error'
        // goes out (the session-destroy case of test/upstream-push.test.js).
        this._tick(() => emitErrorOnlyNT(this, err));
      }
      return false;
    }
    // node's encodeString: an encoding-less write(string) uses the writable
    // default, which setDefaultEncoding is the way to change (writable.js:465).
    const buf = typeof chunk === 'string'
      ? Buffer.from(chunk, encoding || this._defaultEnc || 'utf8') : chunk;
    const canContinue = this.session.sendData(this, buf, false);
    // writableNeedDrain is node's needDrain bit: set when a write left the buffer
    // over the highWaterMark, cleared when the buffer drops back under it (the
    // session's drain path). It reports the credit stall, nothing else.
    this._needDrain = !canContinue;
    if (cb) {
      this._tick(cb);
    }
    return canContinue;
  }

  end(chunk, encoding, cb) {
    if (typeof chunk === 'function') {
      cb = chunk; chunk = null;
    } else if (typeof encoding === 'function') {
      cb = encoding; encoding = null;
    }
    if (this._endQueued || this._ending || this._state.localClose === 1) {
      // node: Writable.end() on an ended writable is a no-op that still answers
      // the callback (internal/streams/writable.js end() -> writableEnded checks;
      // measured v26.12.1: respond() on a HEAD request ends the writable itself,
      // and the application's end() after it neither errors nor destroys).
      // The same state is what respondWithFD leaves: node's processRespondWithFD
      // closes the writable before the pump starts (`self._final = null; self.end()`,
      // core.js), so the application's end() after it is the no-op and the pump's
      // EOF goes out through the pipe, not through end(). h2lean's pump reaches for
      // _pumpEnd() for exactly that reason; write() after end IS the error -- see
      // write() above.
      if (cb) {
        this._tick(cb);
      }
      return this;
    }
    // node's Writable.end flips _writableState.ending here, before anything is sent
    // -- even when the body is still parked on window credit. 'aborted' reads it.
    this._ending = true;
    if (!this.headersSent) {
      // A body takes the auto-respond of write() above; an empty end() is where h2lean and node
      // part company, and the split is written down in AGENTS.md section 10: node puts NOTHING on
      // the wire for `end()` before respond() -- no HEADERS, no DATA, no END_STREAM, and
      // headersSent stays false -- while h2lean answers a plain 200 rather than leave a stream
      // that no peer will ever see an answer on.
      this.respond({ ':status': 200 });
    }
    if (this._state.localClose === 1) {
      // the auto-respond above already carried END_STREAM (a HEAD request):
      // there is no body to send, RFC 9113 8.1 forbids one on a HEAD answer
      if (cb) {
        this._tick(cb);
      }
      return this;
    }
    const buf = chunk == null ? EMPTY : (typeof chunk === 'string'
      ? Buffer.from(chunk, encoding || 'utf8') : chunk);
    // A stream that still owes a trailer block must not close the stream with its body.
    // RFC 9113 6.1 puts a trailing HEADERS before END_STREAM, and node's frame sequence
    // shows the placement: HEADERS/EH DATA HEADERS/ES/EH for a body, and no DATA at all
    // for an empty one -- where h2lean used to send DATA/ES first and then a trailer block
    // that no peer could still read. The application-level half-close happens here (that
    // is what emits 'wantTrailers'), the wire-level one happens in sendTrailers().
    const oweTrailers = this._waitForTrailers;
    this.session.sendData(this, buf, !oweTrailers);
    if (oweTrailers) {
      this._endLocalSide();
    }
    if (cb) {
      this._tick(cb);
    }
    return this;
  }

  // The compat layer's empty-trailer finish: stage the END_STREAM frame HERE, inside
  // the read batch that produced the response, instead of from the 'wantTrailers'
  // tick after the batch has left. The octets, the frame order and every event are
  // the ones the deferred path produces -- _waitForTrailers stays set, so the tick
  // still fires 'wantTrailers', the compat handler still answers through
  // sendTrailers(), and the close machinery still runs from that tick; sendTrailers
  // sees _esStaged and skips only the second staging. What changes is which socket
  // batch the frame leaves in: measured, moving it out of the tick was worth ~2.4
  // microseconds of cpuPerReq on the compat showcase arm (item 44). Only for a stream
  // with nothing queued and nothing refused -- a body parked on window credit needs
  // its END_STREAM behind the queued DATA, which the deferred path already arranges.
  // addTrailers() after end() recalls the frame the way the pushStream cut does:
  // node withholds END_STREAM until the tick, so a trailer legally added in the
  // same turn as end() must supersede it; after the flush the frame is gone and the
  // trailer is lost on node too, because its tick already answered the empty block.
  endWithStagedEnd() {
    // end() sets _ending before anything is sent, and the peer-reset 'aborted' rule
    // reads it -- the fast path must carry the same state (test/compat.test.js).
    this._ending = true;
    this.session._frame(frames.DATA, frames.F_END_STREAM, this.id, null);
    this._esStaged = true;
    this._endLocalSide();
  }

  // Undo endWithStagedEnd() while the frame is still in the staging buffer: cut it
  // out the way the pushStream path cuts a parent's not-yet-written END_STREAM, and
  // re-arm the deferred machinery. Returns false -- leaving everything as it is --
  // when the frame has already been committed to the queue or written.
  _recallStagedEnd() {
    if (this.session._cutStagedES(this.id)) {
      this._esStaged = false;
      this._waitForTrailers = true;
    }
  }

  // Writable-side corking, as a counting stub. node's Http2Stream inherits Writable.cork,
  // which buffers write()/end() and defers the DATA to the wire until corked reaches 0;
  // h2lean's write() sends straight through (the per-read socket batch already coalesces a
  // synchronous burst). Only the count is observable here -- the cross-tick deferral is a
  // KNOWN DIVERGENCE written up in the header and pinned in test/cork-parity.test.js.
  // cork()/uncork() return undefined like Writable's, and uncork() floors at 0 the way
  // Writable's does (internal/streams/writable.js: `if (state.corked) state.corked--`).
  cork() {
    this._corked++;
  }

  uncork() {
    if (this._corked > 0) {
      this._corked--;
    }
  }

  get writableCorked() {
    return this._corked;
  }

  get writableHighWaterMark() {
    return WRITABLE_HWM;
  }

  get writableFinished() {
    return this._writableFinished;
  }

  sendTrailers(trailers) {
    // node's three guards, in node's order, and all three as synchronous throws --
    // not emitted errors (internal/http2/core.js Http2Stream.sendTrailers). Measured
    // live: each of the three messages below is what a node stream raises in the
    // matching case, and the case that decides most is the third -- the permission is
    // `state.trailersReady`, granted by the 'wantTrailers' callback, so a call that
    // arrives after respond({waitForTrailers:true}) but before that callback throws
    // rather than quietly putting a trailer block on the wire.
    if (this._destroyed || this.closed) {
      throw errorOf('ERR_HTTP2_INVALID_STREAM', 'The stream has been destroyed');
    }
    if (this.sentTrailers) {
      throw errorOf('ERR_HTTP2_TRAILERS_ALREADY_SENT',
        'Trailing headers have already been sent');
    }
    if (!this._trailersReady) {
      throw errorOf('ERR_HTTP2_TRAILERS_NOT_READY',
        'Trailing headers cannot be sent until after the wantTrailers event is emitted');
    }
    let block;
    let bound;
    // An empty trailer map is skipped, not run through block(): nothing in it can fail
    // validation (no name to check, no single-value rule to trip) and it encodes to zero
    // octets, while block() allocates the parse key list, the strict-singles scratch and
    // the parse result for every one of them -- and every compat response ends with an
    // empty trailer map, because the (req,res) layer always answers 'wantTrailers' with
    // what it recorded: nothing at all when the application added none (item 44).
    // hdr.sent must not be read for the skipped case: it still holds the previous
    // block's result.
    let empty = true;
    for (const key in trailers) {
      if (Object.prototype.hasOwnProperty.call(trailers, key)) {
        empty = false;
        break;
      }
    }
    if (empty) {
      block = EMPTY;
      bound = 0;
    } else {
      block = hdr.block(trailers, { trailer: true }, this.session);
      bound = hdr.sent.bound;
    }
    // node records a null-prototype copy, not the caller's map (`ObjectAssign({
    // __proto__: null }, headers)`, internal/http2/core.js sendTrailers -- the shared
    // base method, so the client stream records the same shape).
    this.sentTrailers = Object.assign({ __proto__: null }, trailers);
    // the trailers are out: the flag that permitted this call must not keep asking for
    // wantTrailers, whatever happens to the bytes below
    this._waitForTrailers = false;
    if (this._esStaged) {
      // endWithStagedEnd() already put the END_STREAM octets into the batch that
      // produced this response (item 44); the wire half is done, only the
      // application-level half-close -- finish, wantTrailers were already fired, and
      // the close pair -- remains, exactly where it fires without the staging.
      this._esStaged = false;
      this._endLocalSide();
      return this;
    }
    // An empty trailer block does not become a HEADERS frame. nghttp2 has nothing to
    // put in a fieldless trailing header section, so node lets the END_STREAM the body
    // withheld land on a zero-length DATA instead -- measured: HEADERS/EH, DATA len4
    // flags 0x0, DATA len0 flags 0x1. This is the shape of *every* compat response,
    // because node's (req,res) layer always asks for trailers (internal/http2/compat.js
    // kBeginSend passes waitForTrailers: true) and answers with the empty trailer map
    // when the application added none.
    empty = block.length === 0;
    if (this._queued !== null) {
      // The body is still waiting for credit or for the socket, and this block has to
      // follow it: END_STREAM rides on the trailers, so a HEADERS sent now would outrun
      // DATA that has not gone out. Stash a copy (the block is a view into shared scratch;
      // the zero-length marker needs none) and let the session put it on the wire when the
      // queue drains.
      this._pendingTrailers = empty ? EMPTY : Buffer.from(block);
      this._pendingTrailersBound = bound;
      return this;
    }
    if (empty) {
      // sendData() frames the zero-length DATA and ends the local half with it.
      this.session.sendData(this, EMPTY, true);
      return this;
    }
    if (this.session.sendHeaders(this.id, block, true, bound)) {
      // The END_STREAM this block carried never went out, so the stream has not finished
      // on the wire and must not close on its own terms ahead of the deferred
      // FRAME_SIZE_ERROR close (session._refuseBlock).
      this._blockRefused = true;
    }
    // the local half closes for good now: the bytes that owed it are on the wire
    this._endLocalSide();
  }

  close(code = NO_ERROR, callback) {
    // node: Http2Stream.close (internal/http2/core.js:2474) -- validateInteger 0..2^32-1,
    // validateFunction, a second call on a closed stream is a silent no-op, and the
    // callback rides 'close' with no arguments (measured: cb(0)). The old (code, reason)
    // shape was h2lean's invention: RST_STREAM carries no reason text (RFC 9113 6.4) and
    // node's second argument is this callback.
    validateRstCode(code, callback);
    if (this.closed) {
      return;
    }
    if (callback !== undefined) {
      this.once('close', callback);
    }
    // closeStream (core.js:2071-2101) is the base method both sides share. It sets
    // STREAM_FLAGS_CLOSED and rstCode at ENTRY, before the abort and the RST decision
    // -- a second close() is a no-op even while the teardown still waits on 'finish'.
    // h2lean sets the flag after the end() below instead: this end() is the one place
    // the auto-respond runs, and respond() refuses a closed stream -- setting the flag
    // first would throw out of close() on the unresponded shape node's plain end()
    // never reaches (AGENTS.md section 10).
    const ending = this._ending;
    if (!ending) {
      this.aborted = true;
      this.emit('aborted');
      this.end();
    }
    this._closedFlag = true;
    this.rstCode = code;
    if (ending && this._writableFinished !== true && code === NO_ERROR) {
      this.once('finish', () => this._destroy(code, true));
    } else {
      this._destroy(code, true);
    }
  }

  destroy(codeOrError) {
    // node: an Error argument means NGHTTP2_INTERNAL_ERROR on the wire
    // (Http2Stream._destroy, internal/http2/core.js:2518); a number is the RST
    // code itself, and no argument at all is a graceful NO_ERROR close.
    const code = typeof codeOrError === 'number' ? codeOrError
      : (codeOrError != null ? INTERNAL_ERROR : NO_ERROR);
    this._destroy(code, true, typeof codeOrError === 'object' ? codeOrError : null);
  }

  // An informational (1xx) HEADERS block, sent before the final response.
  // node: Http2Stream.additionalHeaders().
  additionalHeaders(headers) {
    // node: `if (this.destroyed || this.closed) throw new ERR_HTTP2_INVALID_STREAM()`
    // (internal/http2/core.js additionalHeaders()).
    if (this._destroyed || this.closed) {
      throw errorOf('ERR_HTTP2_INVALID_STREAM', 'The stream has been destroyed');
    }
    // `{ info: true }` is node's separate rule for these blocks: :status must be 100..199
    // (101 has its own error), there is no default status and no generated date.
    const block = hdr.block(headers, { info: true }, this.session);
    const bound = hdr.sent.bound;
    // node stores a null-proto copy of each informational block, created at the
    // first call (internal/http2/core.js:3265, 3285) -- the caller's object is
    // not retained, and the array does not exist before the first call.
    const copy = Object.assign({ __proto__: null }, headers);
    if (this.sentInfoHeaders === undefined) {
      this.sentInfoHeaders = [copy];
    } else {
      this.sentInfoHeaders.push(copy);
    }
    this.session.sendHeaders(this.id, block, false, bound);
    return this;
  }

  priority() {
    // RFC 9218 deprecates the priority scheme; node still accepts the call but
    // refuses a destroyed stream (internal/http2/core.js:2617). Returning true
    // without reordering anything is the honest v1 answer. The DEP0194 warning
    // is attached below the class, byte-identical to node's (typo included).
    if (this._destroyed) {
      throw errorOf('ERR_HTTP2_INVALID_STREAM', 'The stream has been destroyed');
    }
    return true;
  }

  // node: ServerHttp2Stream.pushAllowed (internal/http2/core.js:2961).
  // Truthiness of remoteSettings.enablePush: the CLIENT's advertisement decides whether
  // the server may push. Measured on v26.12.1: a client with settings:{enablePush:false}
  // makes pushAllowed false and pushStream throw ERR_HTTP2_PUSH_DISABLED synchronously.
  get pushAllowed() {
    // node's ServerHttp2Stream.pushAllowed (core.js) reads the same terms, but node's
    // stream reaches `closed` only when nghttp2 has actually closed it -- for a local
    // end() that is the send-loop turn after the call, so a pushStream in the same turn
    // still sees a live stream (upstream's respond({})/end()/pushStream() shape,
    // test/upstream/respond-file-push.test.js). h2lean frames END_STREAM inside the call
    // and flips closed/destroyed there, a tick earlier than node, so a graceful close
    // whose event has not been delivered yet still counts as open. A peer reset has no
    // such window: node's nghttp2 closes that stream inside the read batch.
    if (this._destroyed) {
      return this._gracefulClose && !this._closeDelivered;
    }
    return !this.closed && !this.session.closed && !this.session.destroyed
      && !!this.session.remoteSettings.enablePush;
  }

  // node: ServerHttp2Stream.pushStream (internal/http2/core.js:2971).
  // Synchronous throws: ERR_HTTP2_PUSH_DISABLED, ERR_HTTP2_NESTED_PUSH.
  // Asynchronous errors (allocation, closed stream) go to callback via nextTick.
  // The pushed stream's readable side is pre-ended (a push has no request body);
  // the application answers it through the normal respond()/write()/end() path.
  pushStream(headers, options, callback) {
    if (!this.pushAllowed) {
      throw errorOf('ERR_HTTP2_PUSH_DISABLED', 'HTTP/2 client has disabled push streams');
    }
    if ((this.id & 1) === 0) {
      throw errorOf('ERR_HTTP2_NESTED_PUSH', 'Nested push is not allowed');
    }
    if (typeof options === 'function') {
      callback = options;
      options = undefined;
    }
    // node: validateFunction(callback, 'callback') -- the callback is mandatory,
    // checked before options/headers, and the error names what was received
    // (measured v26.12.1: pushStream(h, {}, 'callback') and pushStream(h) both
    // throw ERR_INVALID_ARG_TYPE; pinned by test/upstream-push.test.js).
    if (typeof callback !== 'function') {
      const received = callback === undefined ? 'Received undefined'
        : `Received type ${typeof callback}` +
          (typeof callback === 'string' ? ` ('${callback}')` : '');
      const err = new TypeError(`The "callback" argument must be of type function. ${received}`);
      err.code = 'ERR_INVALID_ARG_TYPE';
      throw err;
    }
    if (options === undefined || options === null) {
      options = {};
    }
    if (typeof options !== 'object' || Array.isArray(options)) {
      const err = new TypeError('The "options" argument must be of type object');
      err.code = 'ERR_INVALID_ARG_TYPE';
      throw err;
    }
    const endStream = !!options.endStream;

    // Defaults from the parent request (node: core.js pushStream fills :method GET,
    // :authority and :scheme from the request, :path '/'). The headers object is copied
    // into a null-proto map so the application's object is not mutated. The parent's
    // values come off the request object when it exists and off the stable field list
    // otherwise -- the compat request object may not have been built at all
    // (OPTIMIZATION.md item 49), and a pseudo-header cannot repeat, so a first match
    // on the list is the value the object would carry.
    const h = Object.assign(Object.create(null), headers);
    if (h[':method'] === undefined) {
      h[':method'] = 'GET';
    }
    let parentAuthority;
    let parentScheme;
    const src = this._requestHeaders;
    if (src !== undefined) {
      parentAuthority = src[':authority'];
      parentScheme = src[':scheme'];
    } else {
      const fields = this._reqFields;
      for (let i = 0; i < fields.length; i += 2) {
        if (fields[i] === ':authority') {
          parentAuthority = fields[i + 1];
        } else if (fields[i] === ':scheme') {
          parentScheme = fields[i + 1];
        }
      }
    }
    if (h[':authority'] === undefined && parentAuthority !== undefined) {
      h[':authority'] = parentAuthority;
    }
    if (h[':scheme'] === undefined && parentScheme !== undefined) {
      h[':scheme'] = parentScheme;
    }
    if (h[':path'] === undefined) {
      h[':path'] = '/';
    }
    const isHead = h[':method'] === 'HEAD';

    // Allocate the promised id. Errors here are asynchronous (callback via nextTick),
    // matching node's nghttp2_submit_push_promise error path.
    let promisedId;
    try {
      promisedId = this.session._allocPushSid();
    } catch (err) {
      this._tick(callback, err);
      return;
    }

    // Validation errors are synchronous in node (buildNgHeaderString throws before
    // the frame is submitted). The id was already reserved; it stays consumed.
    // Like respond(), the never-indexed names come only off the headers object's
    // sensitiveHeaders symbol -- node's pushStream has no options.sensitiveHeaders.
    const block = hdr.pushBlock(h, this.session);
    const refused = this.session.sendPushPromise(this.id, promisedId, block, hdr.sent.bound);

    // Create the pushed stream and register it. The readable side is pre-ended:
    // remoteClose=1 means _endLocalSide() takes the graceful close path (no RST),
    // and no inbound credit is ever charged for a request body that does not exist.
    const stream = new Http2Stream(this.session, promisedId);
    if (refused) {
      // nghttp2 closed the promised stream at prep time, before the callback below runs,
      // so the respond()/end() the application makes there submit into a closed stream
      // and reach no wire. The stream object is still handed over with no error -- node
      // creates it before the send loop too -- and its INTERNAL_ERROR close is the
      // deferred one session._refusePush schedules.
      stream._blockRefused = true;
    }
    // The pushed stream's map is a request: node fills kSentHeaders with the resolved
    // request map at pushStream() time (core.js:3038), so it is already final here and
    // the getter above hands it back unchanged.
    stream._sentView = h;
    stream._requestHeaders = h;
    stream._reqMethod = h[':method'];
    this.session._streams.set(promisedId, stream);
    this.session._liveStreams++;
    stream._remoteEnded();

    if (endStream || isHead) {
      // node runs stream.end() here, but its Writable end only shuts the writable
      // half down -- the stream stays alive for the application's respond(), which
      // then carries END_STREAM (measured on live node: destroyed:false, closed:false
      // inside the callback). Marking the end instead of closing is
      // what keeps that shape; respond() reads _endQueued, write() refuses it.
      stream._endQueued = true;
    }
    this._tick(() => callback(null, stream, h, 0));
  }

  // Readable-side control, node's contract: while paused no credit is released,
  // so the sender is the one that waits, and whatever arrives in the meantime is
  // buffered and replayed on resume(). Returns this, like the Duplex does.
  pause() {
    this._flowing = false;
    this._pauseConsuming();
    return this;
  }

  resume() {
    this._flowing = true;
    this._scheduleResume();
    return this;
  }

  // node's resume() flips the flowing bit synchronously but the delivery itself
  // runs on the kResumeScheduled next tick, and an attaching 'data' listener only
  // calls resume when the stream is neither explicitly paused nor in pull mode --
  // the 'readable' attach has set kHasFlowing, and measured: a 'data' attach
  // inside a pull handler leaves the buffer for read() untouched.
  _scheduleResume() {
    if (this._resumeScheduled === true || this._flowing === false ||
        this._destroyed) {
      return;
    }
    this._resumeScheduled = true;
    this._tick(() => {
      this._resumeScheduled = false;
      if (this._destroyed || this._flowing === false) {
        return;
      }
      this._startConsuming();
    });
  }

  isPaused() {
    return this._consumeState === 2;
  }

  // --- the readable pull surface: read() and push() -----------------------------
  //
  // A mini-Readable over the existing `_pending` queue, reproduced member by
  // member from internal/streams/readable.js (v26) and pinned against a live
  // node by tools/probe-duplex-surface.js: an arrival emits 'readable' and
  // nothing else until the application pulls; read() with no argument returns
  // the whole first chunk, read(n) merges across chunks and hands the
  // remainder back, an ask past the buffered end returns what the queue can
  // cover (nothing at all before the EOF is known), every data-returning read
  // flips dataRead and emits 'data', and a read past the end of an empty,
  // EOF-known queue schedules the end-of-stream. push() after the EOF errors
  // with ERR_STREAM_PUSH_AFTER_EOF through 'error', push() on a destroyed
  // stream is a silent false, push(null) always returns false. The queue holds
  // two entry kinds: a bare Buffer is octets off the socket (credit-owed), a
  // `{ data }` wrapper is octets the application pushed (never credited — they
  // never came off the wire, and crediting them would let a peer send bytes we
  // never advertised).
  //
  // The EOF becomes known to node when the END_STREAM is processed in the read
  // callback — measured by stack (stream_base_commons:236 -> Readable.push ->
  // onEofChunk): that push(null) emits 'readable' synchronously from
  // onEofChunk's non-sync branch, and onStreamClose pushes it again for the
  // paths that end without a final frame (reset, teardown). h2lean knows the
  // EOF at the same frame and parks it in `_endPending` when no reader is
  // watching, which matches the visible sequences (data, end, close, and the
  // measured-identical push-after-EOF matrix) with the parked EOF standing in
  // for the buffered one.

  read(n) {
    // node's argument normalisation, kept exact: no argument is NaN and means
    // the whole first chunk; a non-integer goes through parseInt.
    if (n === undefined) {
      n = NaN;
    } else if (!Number.isInteger(n)) {
      n = Number.parseInt(n, 10);
    }
    if (this._destroyed) {
      return null;
    }
    const pending = this._pending;
    let avail = 0;
    let firstLen = 0;
    if (pending !== null) {
      for (let i = 0; i < pending.length; i++) {
        const c = pending[i];
        const l = c.length === undefined ? c.data.length : c.length;
        avail += l;
        if (i === 0) {
          firstLen = l;
        }
      }
    }
    // howMuchToRead, byte mode (readable.js:678): the NaN fast path is the
    // first chunk's length; more-than-buffered is only satisfiable past the
    // EOF, where the whole remainder comes back instead.
    const eofKnown = this._eofSeen === true || this._endPending === true;
    let want;
    if (n <= 0 || (avail === 0 && eofKnown)) {
      want = 0;
    } else if (Number.isNaN(n)) {
      // node's decoder branch of howMuchToRead (readable.js:684): the
      // one-chunk-at-a-time fast path belongs to flowing mode -- in pull mode
      // an argumentless read returns the WHOLE buffered character count,
      // because the queue now holds strings, not buffers.
      want = this._decoder === undefined ? firstLen
        : (this._flowing === true && avail !== 0) ? firstLen : avail;
    } else if (n <= avail) {
      want = n;
    } else {
      want = eofKnown ? avail : 0;
    }
    let ret = null;
    if (want > 0) {
      ret = this._takeQueued(want);
    }
    if (this._pending === null || this._pending.length === 0) {
      // the tail of node's read(): asking past what the queue holds — node
      // compares the asked amount with what howMuchToRead allowed (nOrig !== n),
      // which the argumentless NaN form always is — with the EOF known and
      // nothing left is what schedules the end-of-stream: endReadable.
      if (n !== want && eofKnown) {
        this._scheduleEOF();
      } else if (!eofKnown && typeof this._read === 'function') {
        // node fires maybeReadMore after a consumption drops the buffer below
        // the mark, and that is where _read gets called -- the only thing in
        // h2lean that installs an _read is the legacy wrap(), whose paused
        // source needs exactly this nudge to continue; the empty-and-not-EOF
        // condition is where node's own call lands for a pull consumer.
        this._read();
      }
    }
    if (ret !== null && this._errorEmitted !== true && this._closeDelivered !== true) {
      // node's read() hands the chunk to the consumer as a 'data' event too —
      // measured: three reads delivered three data events to a listener
      // attached for the second one. dataEmitted flips with the emission.
      this._dataRead = true;
      this.emit('data', ret);
    }
    return ret;
  }

  // Pull `n` octets off the queue: the exact-first-chunk case returns the buffer
  // view itself (no copy, the AGENTS.md 5 rule that a chunk the app holds is
  // never recycled); a read that splits or merges allocates one buffer and
  // re-queues the remainder with the origin it had. Credit goes out for the
  // wire octets handed over, in one call, only for them.
  _takeQueued(n) {
    const pending = this._pending;
    const first = pending[0];
    const firstLen = first.length === undefined ? first.data.length : first.length;
    if (firstLen === n) {
      pending.shift();
      if (pending.length === 0) {
        this._pending = null;
      }
      if (first.length !== undefined) {
        this._release(n);
        return first;
      }
      if (first.bytes !== undefined) {
        this._release(first.bytes);
      }
      return first.data;
    }
    if (first.length === undefined && typeof first.data === 'string') {
      // node's fromList decoder branch (readable.js:2060): string entries
      // concatenate toward the asked length and a split lands on character
      // boundaries. The wire octets an entry stands for are credited per slice
      // by the slice's own length in the encoding -- the queue is homogeneous
      // once an encoding is set (setEncoding merged what stood there, every
      // later arrival is decoded at the door), so a string entry is the only
      // kind this loop sees.
      let ret = '';
      let need = n;
      let j = 0;
      while (need > 0) {
        const e = pending[j];
        const s = e.data;
        if (need > s.length) {
          ret += s;
          need -= s.length;
          if (e.bytes !== undefined) {
            this._release(e.bytes);
          }
          j++;
        } else {
          if (need === s.length) {
            ret += s;
            if (e.bytes !== undefined) {
              this._release(e.bytes);
            }
            j++;
          } else {
            const head = s.slice(0, need);
            ret += head;
            if (e.bytes !== undefined) {
              const owed = Math.min(Buffer.byteLength(head, this._encoding), e.bytes);
              this._release(owed);
              e.bytes -= owed;
            }
            e.data = s.slice(need);
          }
          need = 0;
        }
      }
      if (j > 0) {
        pending.splice(0, j);
      }
      if (pending.length === 0) {
        this._pending = null;
      }
      return ret;
    }
    const out = Buffer.allocUnsafe(n);
    let off = 0;
    let i = 0;
    let wire = 0;
    while (off < n) {
      const c = pending[i];
      const buf = c.length === undefined ? c.data : c;
      const take = buf.length <= n - off ? buf.length : n - off;
      frames.copyInto(out, off, buf, 0, take);
      off += take;
      if (c.length !== undefined) {
        wire += take;
      }
      if (take === buf.length) {
        i++;
      } else {
        pending[i] = c.length === undefined ? { data: buf.subarray(take) } : buf.subarray(take);
      }
    }
    if (i > 0) {
      pending.splice(0, i);
    }
    if (pending.length === 0) {
      this._pending = null;
    }
    if (wire !== 0) {
      this._release(wire);
    }
    return out;
  }

  // node's Writable-side sibling call: push queued readable data with NO wire
  // accounting — the octets did not come off the socket, so _release must never
  // see them (a credit for them would advertise window the peer never spent).
  push(chunk, encoding) {
    if (chunk === null) {
      // push(null) is the EOF into the readable queue: it never returns true and
      // is silent when the EOF is already owed (node's onEofChunk early return).
      if (!this._eofSeen && !this._endPending && this._eofEmitted !== true) {
        this._eofSeen = true;
        this._endPending = true;
        this._flushDecoder();
        if (this._pending === null || this._pending.length === 0) {
          if (this._isConsuming()) {
            this._endPending = false;
            this._scheduleEOF();
          } else if (this.listenerCount('readable') > 0) {
            // node's onEofChunk sync branch, same mechanism as the wire EOF in
            // _remoteEnded: the pull consumer is woken synchronously, and the
            // 'end' waits for a read() (or a resume) that reaches the EOF.
            this.emit('readable');
          }
        }
      }
      return false;
    }
    if (chunk === undefined) {
      // node's byte-mode chain lets undefined fall past the type error into the
      // empty-chunk branch: no queueing, no event, the canPushMore return only.
      return this._canPushMore();
    }
    // node's readableAddChunkPushByteMode order is load-bearing: convert,
    // then the empty-chunk branch, and only after it the after-EOF error and
    // the destroyed silence -- an empty chunk after EOF returns canPushMore,
    // it does not error.
    let buf = chunk;
    let enc = encoding;
    if (typeof buf === 'string') {
      if (enc === undefined || enc === '') {
        enc = 'utf8'; // the readable side's defaultEncoding; setDefaultEncoding is the WRITABLE's
      }
      if (this._encoding !== enc) {
        buf = Buffer.from(buf, enc);
        enc = '';
      }
    } else if (buf instanceof Buffer) {
      enc = '';
    } else if (ArrayBuffer.isView(buf)) {
      buf = Buffer.from(buf.buffer, buf.byteOffset, buf.byteLength);
      enc = '';
    } else {
      this.destroy(errorOf('ERR_INVALID_ARG_TYPE',
        'The "chunk" argument must be of type string or an instance of Buffer, ArrayBufferView, or DataView'));
      return false;
    }
    if (buf.length === 0) {
      return this._canPushMore();
    }
    if (this._eofSeen === true || this._eofEmitted === true) {
      const err = errorOf('ERR_STREAM_PUSH_AFTER_EOF', 'push() after EOF');
      if (!this._destroyed) {
        // node's errorOrDestroy destroys the stream through its autoDestroy, so
        // this arrives as 'error' then 'close' on the next ticks — the same
        // route the write-after-end shape takes in write() above.
        this.destroy(err);
      }
      return false;
    }
    if (this._destroyed || this._errorEmitted === true) {
      return false; // node: kDestroyed|kErrored is the silent false
    }
    if (this._decoder !== undefined && !enc) {
      // decode at the door, node's kDecoder branch: the queue holds characters
      // from here on. A chunk the decoder swallowed whole (a split multi-byte
      // sequence) queues nothing and wakes nothing -- canPushMore only.
      const str = this._decoder.write(buf);
      if (str.length === 0) {
        return this._canPushMore();
      }
      buf = str;
    }
    if (this._pending === null) {
      this._pending = [];
    }
    this._pending.push({ data: buf });
    this._scheduleReadable();
    return this._canPushMore();
  }

  // node's canPushMore: below the watermark, or nothing buffered, and never
  // past the EOF the readable queue has received.
  _canPushMore() {
    if (this._eofSeen === true) {
      return false;
    }
    const n = this.readableLength;
    return n < READABLE_HWM || n === 0;
  }

  // node's Readable.prototype.setEncoding (readable.js:631), member by member:
  // a FRESH StringDecoder replaces whatever was set before (an unknown name
  // throws ERR_UNKNOWN_ENCODING synchronously out of the StringDecoder
  // constructor; `null` and `undefined` decode as utf8, and the getter reports
  // what the decoder normalised, not what the caller passed), the octets
  // already queued are decoded through it and merged into ONE string entry, and
  // if the EOF is already known the decoder's flush rides along. From here the
  // queue holds strings and `readableLength` counts characters -- node's
  // state.length does the same once a decoder exists, which is why the
  // watermark arithmetic in _canPushMore needs no special case. The wire
  // octets the merged string stands for stay credited as a bundle on its
  // consumption (the `bytes` field), so a setEncoding between DATA frames
  // cannot leak or invent window.
  setEncoding(enc) {
    const decoder = new StringDecoder(enc);
    this._decoder = decoder;
    this._encoding = decoder.encoding;
    const pending = this._pending;
    if (pending !== null) {
      let content = '';
      // octets the old decoder still held: they were never delivered and were
      // never credited; the merged entry inherits the debt.
      let wire = this._decHeld === undefined ? 0 : this._decHeld;
      this._decHeld = undefined;
      for (let i = 0; i < pending.length; i++) {
        const c = pending[i];
        if (c.length !== undefined) {
          content += decoder.write(c);
          wire += c.length;
        } else {
          content += decoder.write(c.data);
          if (c.bytes !== undefined) {
            wire += c.bytes;
          }
        }
      }
      if (this._eofSeen === true || this._endPending === true) {
        content += decoder.end();
      }
      pending.length = 0;
      this._pending = null;
      if (content !== '') {
        this._pending = [{ data: content, bytes: wire }];
      }
    }
    return this;
  }

  // node's Writable.prototype.setDefaultEncoding (writable.js:537): the name is
  // lower-cased first because node::ParseEncoding requires it, an unknown one
  // throws ERR_UNKNOWN_ENCODING synchronously, and the call returns the stream.
  // It is the WRITABLE half's default -- what an encoding-less write(string)
  // encodes with; the readable side keeps its own 'utf8'.
  setDefaultEncoding(encoding) {
    if (typeof encoding === 'string') {
      encoding = encoding.toLowerCase();
    }
    if (!Buffer.isEncoding(encoding)) {
      const err = new TypeError(`Unknown encoding: ${encoding}`);
      err.code = 'ERR_UNKNOWN_ENCODING';
      throw err;
    }
    this._defaultEnc = encoding;
    return this;
  }

  // The EOF flush of the readable decoder -- node's onEofChunk head
  // (readable.js:849): the tail a split multi-byte sequence left in the decoder
  // becomes one last queue entry before the end machinery runs, carrying the
  // octets held there as its credit.
  _flushDecoder() {
    if (this._decoder === undefined) {
      return;
    }
    const tail = this._decoder.end();
    if (tail.length !== 0) {
      if (this._pending === null) {
        this._pending = [];
      }
      const bytes = this._decHeld === undefined ? 0 : this._decHeld;
      this._decHeld = undefined;
      this._pending.push({ data: tail, bytes });
    }
  }

  // node's Readable.prototype.pipe (internal/streams/readable.js:978), not the
  // legacy Stream.prototype.pipe the bare base would supply: the tracked
  // destination list, the unpipe() surface, and the teardown that makes a
  // destroyed or finished source end and unpipe its destinations -- measured
  // on a live node the sink of a stream destroyed mid-pipe reports
  // pipe,finish,unpipe,close where the legacy base stops at pipe,close
  // (test/pipe-parity.test.js). The await-drain bookkeeping is node's
  // single-dest fast value promoted to a Set for the second destination.
  pipe(dest, options) {
    const src = this;
    if (src._pipes === null) {
      src._pipes = [];
    }
    src._pipes.push(dest);

    const doEnd = (!options || options.end !== false) &&
                  dest !== process.stdout && dest !== process.stderr;
    const endFn = doEnd ? onend : unpipe;
    if (src._eofEmitted === true) {
      src._tick(endFn);
    } else {
      src.once('end', endFn);
    }

    dest.on('unpipe', onunpipe);
    function onunpipe(readable, unpipeInfo) {
      if (readable === src) {
        if (unpipeInfo && unpipeInfo.hasUnpiped === false) {
          unpipeInfo.hasUnpiped = true;
          cleanup();
        }
      }
    }

    function onend() {
      dest.end();
    }

    let ondrain;
    let cleanedUp = false;
    function cleanup() {
      dest.removeListener('close', onclose);
      dest.removeListener('finish', onfinish);
      if (ondrain) {
        dest.removeListener('drain', ondrain);
      }
      dest.removeListener('error', onerror);
      dest.removeListener('unpipe', onunpipe);
      src.removeListener('end', onend);
      src.removeListener('end', unpipe);
      src.removeListener('data', ondata);
      cleanedUp = true;
      // a dest that errored or closed while the source waited on its drain
      // must not leave the flow parked for a writer that is gone
      if (ondrain && src._awaitDrain !== null) {
        ondrain();
      }
    }

    function pause() {
      if (!cleanedUp) {
        if (src._pipes.length === 1 && src._pipes[0] === dest) {
          src._awaitDrain = dest;
        } else if (src._pipes.includes(dest)) {
          if (!(src._awaitDrain instanceof Set)) {
            src._awaitDrain = new Set(src._awaitDrain === null ? [] : [src._awaitDrain]);
          }
          src._awaitDrain.add(dest);
        }
        src.pause();
      }
      if (!ondrain) {
        ondrain = pipeOnDrain;
        dest.on('drain', ondrain);
      }
    }

    function pipeOnDrain() {
      const a = src._awaitDrain;
      if (a === dest) {
        src._awaitDrain = null;
      } else if (a instanceof Set) {
        a.delete(dest);
      }
      const still = src._awaitDrain;
      if ((still === null || still.size === 0) && src.listenerCount('data') > 0) {
        src.resume();
      }
    }

    src.on('data', ondata);
    function ondata(chunk) {
      try {
        if (dest.write(chunk) === false) {
          pause();
        }
      } catch (error) {
        dest.destroy(error);
      }
    }

    // If the dest has an error, then stop piping into it. However, don't
    // suppress the throwing behavior for this (node's comment, verbatim rule).
    function onerror(er) {
      unpipe();
      dest.removeListener('error', onerror);
      if (dest.listenerCount('error') === 0) {
        const s = dest._writableState || dest._readableState;
        if (s && !s.errorEmitted) {
          dest.destroy(er);
        } else {
          dest.emit('error', er);
        }
      }
    }
    dest.prependListener('error', onerror);

    // Both close and finish should trigger unpipe, but only once.
    function onclose() {
      dest.removeListener('finish', onfinish);
      unpipe();
    }
    dest.once('close', onclose);
    function onfinish() {
      dest.removeListener('close', onclose);
      unpipe();
    }
    dest.once('finish', onfinish);

    function unpipe() {
      src.unpipe(dest);
    }

    dest.emit('pipe', src);

    if (dest.writableNeedDrain === true) {
      pause();
    } else if (src._flowing !== true) {
      src.resume();
    }
    return dest;
  }

  // node's Readable.prototype.unpipe (readable.js:1180): no argument removes
  // every destination and stops the flow; one argument removes that
  // destination if it is piped to, and the call is its own 'unpipe' event
  // onto the dest with the hasUnpiped record the pipe closure cleans up on.
  unpipe(dest) {
    const pipes = this._pipes;
    if (pipes === null || pipes.length === 0) {
      return this;
    }
    if (!dest) {
      const dests = pipes;
      this._pipes = [];
      this.pause();
      for (let i = 0; i < dests.length; i++) {
        dests[i].emit('unpipe', this, { hasUnpiped: false });
      }
      return this;
    }
    const index = pipes.indexOf(dest);
    if (index === -1) {
      return this;
    }
    pipes.splice(index, 1);
    if (pipes.length === 0) {
      this.pause();
    }
    dest.emit('unpipe', this, { hasUnpiped: false });
    return this;
  }

  // --- the async-iteration surface -------------------------------------------
  // node's readable-iteration protocol (internal/streams/readable.js:1552-1805)
  // and the fourteen helpers the public `stream` module bolts onto the same
  // prototype (stream.js:72-103, wrapping internal/streams/operators): the
  // transform family returns `Readable.from(generator)` -- measured on a live
  // node server stream: `map(fn)` yields an objectMode Readable -- and the
  // promise family returns the operation's promise. The iterator itself is a
  // pull machine over read(); break over for-await destroys through the
  // iterator's return() (AbortError into _destroy, RST CANCEL(8), events
  // aborted, error:ABORT_ERR, close), while a natural end leaves the stream
  // alive -- node reaches finalize() in both cases, but Http2Stream sets
  // autoDestroy false (core.js:2132), so only the still-active return()
  // branch satisfies finalize's second clause (measured: destroyed false,
  // readableEnded true after a clean loop; destroyed true, rstCode 8 after
  // break, both read inside the same handler turn).
  [Symbol.asyncIterator]() {
    return createStreamIterator(this, undefined);
  }

  iterator(options) {
    if (options !== undefined) {
      validateObjectArg(options, 'options');
    }
    return createStreamIterator(this, options);
  }

  map(fn, options) {
    return Readable.from(opMap(this, fn, options));
  }

  filter(fn, options) {
    return Readable.from(opFilter(this, fn, options));
  }

  flatMap(fn, options) {
    return Readable.from(opFlatMap(this, fn, options));
  }

  drop(number, options) {
    return Readable.from(opDrop(this, number, options));
  }

  take(number, options) {
    return Readable.from(opTake(this, number, options));
  }

  reduce(reducer, initialValue, options) {
    // node's reduce tests `arguments.length > 1` inside the operator to tell
    // "no initial value" from "initial value undefined"; the arity has to be
    // read at the call, which is here.
    return opReduce(this, arguments.length > 1, reducer, initialValue, options);
  }

  forEach(fn, options) {
    return opForEach(this, fn, options);
  }

  toArray(options) {
    return opToArray(this, options);
  }

  some(fn, options) {
    return opSome(this, fn, options);
  }

  every(fn, options) {
    return opEvery(this, fn, options);
  }

  find(fn, options) {
    return opFind(this, fn, options);
  }

  // node's Readable.prototype.compose (readable.js:1810 plus
  // internal/streams/compose.js, the Node-stream branch): the composed Duplex
  // writes into this and reads out of the chain behind it. h2lean drives the
  // two-stream chain with its own pipe() -- the port of Readable.prototype.pipe
  // above -- where node uses internal/streams/pipeline; for the prototype
  // method's single argument those are the same chain (src 'end' -> dest.end(),
  // src error -> dest teardown), and the rest is node's wiring verbatim:
  // d._write into head with the drain callback, d._final = head.end(),
  // tail 'data'/'end' into d.push, teardown destroying the tail. Web streams
  // (TransformStream and friends) are refused here where node composes them --
  // KNOWN DIVERGENCE, stated in the header of this file's difference list.
  compose(stream, options) {
    if (options != null) {
      validateObjectArg(options, 'options');
    }
    validateSignalArg(options);
    const tail = typeof stream === 'function' ? Duplex.from(stream) : stream;
    if (tail === null || typeof tail !== 'object' ||
        typeof tail.pipe !== 'function' || typeof tail.write !== 'function') {
      // node's internal compose SKIPS non-streams in its own loop (the
      // "TODO: add checks for non streams" branch) and the refusal actually
      // comes from pipeline's `body` validation -- measured code:
      // ERR_INVALID_ARG_TYPE, not ERR_INVALID_ARG_VALUE.
      throw errorOf('ERR_INVALID_ARG_TYPE',
        'The "body" argument must be of type function or an instance of Stream. ' +
        `Received type ${typeof stream} (${inspect(stream)}).`);
    }
    let ondrain = null;
    let onfinish = null;
    let onclose = undefined;
    const src = this;
    const d = new Duplex({
      writableObjectMode: !!src.writableObjectMode,
      readableObjectMode: !!tail.readableObjectMode,
      writable: true,
      readable: true
    });

    function onfinished(err) {
      const cb = onclose;
      onclose = null;
      if (cb) {
        cb(err);
      } else if (err) {
        d.destroy(err);
      }
    }

    // the writable half, node's d._write/d._final over head = this.
    d._write = function (chunk, encoding, callback) {
      if (src.write(chunk, encoding)) {
        callback();
      } else {
        ondrain = callback;
      }
    };
    d._final = function (callback) {
      src.end();
      onfinish = callback;
    };
    src.on('drain', () => {
      if (ondrain) {
        const cb = ondrain;
        ondrain = null;
        cb();
      }
    });

    // node's pipeline([head, tail], onfinished): the chain is this pipe, and
    // any chain error reaches onfinished the way the pipeline callback takes
    // it (the pipe's own dest-side teardown is already node's behaviour).
    src.pipe(tail);
    src.on('error', onfinished);
    tail.on('error', onfinished);

    // node's eos(toRead, cb) that releases d._final's callback.
    finished(tail, () => {
      if (onfinish) {
        const cb = onfinish;
        onfinish = null;
        cb();
      }
    });

    // the readable half, node's tail 'data'/'end' push.
    d._read = function () {
      tail.resume();
    };
    tail.on('data', (chunk) => {
      if (!d.push(chunk)) {
        tail.pause();
      }
    });
    tail.on('end', () => {
      d.push(null);
    });

    d._destroy = function (err, callback) {
      if (!err && onclose !== null) {
        err = abortError();
      }
      ondrain = null;
      onfinish = null;
      destroyStream(tail, err);
      if (onclose === null) {
        callback(err);
      } else {
        onclose = callback;
      }
    };

    if (options && options.signal) {
      addAbortSignal(options.signal, d);
    }
    return d;
  }

  // node's legacy Readable.prototype.wrap (readable.js:1503) -- the "ugly
  // unfortunate mess of history" that turns any event source into readable
  // data on this stream. It is honest machinery here because push() is node's
  // (task 39) and the pull-side resume hook fires where node's maybeReadMore
  // would call _read.
  wrap(stream) {
    let paused = false;
    stream.on('data', (chunk) => {
      if (!this.push(chunk) && stream.pause) {
        paused = true;
        stream.pause();
      }
    });
    stream.on('end', () => {
      this.push(null);
    });
    stream.on('error', (err) => {
      if (!this.destroyed) {
        this.destroy(err);
      }
    });
    stream.on('close', () => {
      if (!this.destroyed) {
        this.destroy();
      }
    });
    stream.on('destroy', () => {
      if (!this.destroyed) {
        this.destroy();
      }
    });
    this._read = () => {
      if (paused && stream.resume) {
        paused = false;
        stream.resume();
      }
    };
    const streamKeys = Object.keys(stream);
    for (let j = 0; j < streamKeys.length; j++) {
      const i = streamKeys[j];
      if (this[i] === undefined && typeof stream[i] === 'function') {
        this[i] = stream[i].bind(stream);
      }
    }
    return this;
  }

  // The pull model's arrival event: node's readable-mode consumer is woken by
  // 'readable', never by the bytes themselves. Coalescing is node's
  // needReadable/emitReadable pair — one event per un-observed stretch, so two
  // DATA frames in one read batch produce one event (measured: readablePasses 2
  // for three reads over one arrival).
  _scheduleReadable() {
    if (this._readableScheduled === true || this.listenerCount('readable') === 0) {
      return;
    }
    this._readableScheduled = true;
    this._tick(() => {
      this._readableScheduled = false;
      if (this._destroyed || this._flowing === true ||
          this.listenerCount('readable') === 0) {
        return;
      }
      // nothing to report if the queue drained between the schedule and the tick
      // (node's read() clears needReadable the same way)
      if (this._pending === null && !this._endPending && this._eofSeen !== true) {
        return;
      }
      this.emit('readable');
    });
  }

  // The end-of-stream schedule — node's endReadable: the 'end' never overtakes
  // buffered octets, and one schedule is enough (the kEndScheduled bit).
  _scheduleEOF() {
    if (this._eofEmitted === true || this._eofScheduled === true) {
      return;
    }
    this._eofScheduled = true;
    this._tick(() => {
      this._eofScheduled = false;
      if (this._destroyed || this._eofEmitted === true) {
        return;
      }
      if (this._pending !== null && this._pending.length > 0) {
        // a push landed between the trigger and the tick: the EOF is owed to the
        // drain again (node's endReadableNT re-checks state.length === 0 and
        // simply skips the emission here)
        this._endPending = true;
        return;
      }
      this._endPending = false;
      emitEndNT(this);
    });
  }

  // node maps a per-stream timeout onto the connection's idle timeout.
  setTimeout(ms, cb) {
    this.session.setTimeout(ms, cb);
    return this;
  }

  // --- internals used by the session ------------------------------------------
  // Both halves have to converge: a handler that answers synchronously inside
  // the 'stream' emit closes the local side BEFORE the peer's END_STREAM is
  // reported, and vice versa. Whichever call sees both halves closed is the one
  // that removes the stream from the session -- without it every request leaks
  // an Http2Stream (and _liveStreams never falls, so close() never finishes).
  _remoteEnded() {
    if (this._state.remoteClose === 1) {
      return;
    }
    // The other half of the content-length promise: too many octets is caught as they arrive
    // (session _onDataFrame, a connection error), too few can only be seen here, where the
    // message ends. Measured on node (h2spec http2/8.1.2.6): RST_STREAM(PROTOCOL_ERROR) and the
    // application is told ERR_HTTP2_STREAM_ERROR -- the short body is one request's failure, not
    // the session's, which is the same split nghttp2 makes and the reason the two directions of
    // the same lie get two different codes.
    if (this._expLen >= 0 && this._bodyLen < this._expLen) {
      this.session._streamError(this, PROTOCOL_ERROR, `content-length ${this._expLen} with only ` +
        `${this._bodyLen} octets received`);
      return;
    }
    this._state.remoteClose = 1;
    this.endAfterHeaders = true;
    // node's onEofChunk runs when the END_STREAM is processed, and with a
    // decoder set it flushes the split sequence held there into the queue
    // BEFORE any of the end machinery below -- the tail octets are owed to the
    // reader that arrives later, exactly like the bytes before them.
    this._flushDecoder();
    // the readable side is done: 'end' after the last 'data', like a Readable.
    // No auto-destroy: the application still has to answer. node keeps the
    // writable side of an unanswered request open as well.
    if (this._state.localClose === 1 && !this._waitForTrailers) {
      // The local half is only *finished* once END_STREAM left on the wire. A stream that
      // still owes a trailer block owes that END_STREAM too -- the body DATA was framed
      // without it (sendTrailers() puts the close on the trailer block, or on an empty DATA
      // when the block has no fields) -- so closing here would leave the response
      // unanswered for the peer and drop the owed frame. node's rule is the same and lives
      // in the writable shutdown, not in the read path: a stream with
      // STREAM_FLAGS_HAS_TRAILERS set is not shut down early
      // (internal/http2/core.js, `Trailers are pending, so the writable side cannot be
      // shut down early`). Measured: a compat response that ends with no body against an
      // unread request put HEADERS then a zero-length DATA/END_STREAM on node's wire, with
      // the stream close after both; ending here sent the HEADERS only and the client
      // waited for an answer that never came.
      this._closeNow();
      this._tick(emitEndCloseNT, this);
      return;
    }
    if (this._state.state === ST_OPEN) {
      this._state.state = ST_HALF_CLOSED_REMOTE;
    }
    if (!this._isConsuming()) {
      // Nothing has read the buffered bytes yet, so 'end' must not overtake them:
      // a reader that attaches later is owed the whole sequence, EOF included.
      this._endPending = true;
      // node's onEofChunk, measured stack (emitReadable_ <- onEofChunk <- the
      // stream_base read callback at END_STREAM): the EOF push emits 'readable'
      // SYNCHRONOUSLY inside the frame batch, not on a tick — the merge arm sees
      // the second 'readable' fire in the ES callback itself while the arrival
      // tick still runs its own. With no pull listener the sync emit is the
      // no-op node's listener-less emit performs, and the parked EOF waits for
      // the reader exactly as before.
      if (this.listenerCount('readable') > 0) {
        this.emit('readable');
      }
      return;
    }
    this._tick(emitEndNT, this);
  }

  // The writable-side 'finish' -- node's Writable fires it once every write has been
  // accepted by the stream machinery and the writable half has ended; a destroy in
  // the same turn as the end() cancels it (upstream's test-http2-respond-with-fd-finish.js
  // pins both shapes: finish, then close with writableFinished true on a clean send;
  // close with writableFinished false and no 'finish' on an abort). The tick is also
  // what keeps the event behind 'wantTrailers' -- measured on v26.12.1, 'finish'
  // precedes 'wantTrailers' on the trailers shape. A body still queued on window
  // credit re-runs _endLocalSide when the queue drains (session._release), which is
  // where the second scheduling comes from.
  _scheduleFinish() {
    if (this._writableFinished || this._finishQueued) {
      return;
    }
    this._finishQueued = true;
    this._tick(finishNT, this);
  }

  _endLocalSide() {
    const first = this._state.localClose !== 1;
    this._state.localClose = 1;
    this._endQueued = false;
    if (this._blockRefused) {
      // The half-close is the application's, and node records it whether or not the
      // octets went out (`_writableState.ending` is what decides 'aborted'). The close
      // machinery below must not run: it would finish the stream with NO_ERROR here,
      // synchronously, ahead of the deferred FRAME_SIZE_ERROR close node's onFrameError
      // schedules -- measured, node reports rstCode 6 for this shape and h2lean reported 0.
      return;
    }
    if (this._queued === null) {
      // every octet handed over has been accepted by the session: node's condition
      // for the writable 'finish'
      if (!this._waitForTrailers && this._state.remoteClose === 1 && !this._destroyed) {
        // The graceful close below schedules a close-delivery tick in this same call,
        // and finishNT would have run in the same tick drain directly before it: the
        // finish work rides at the head of that tick instead of paying one of its own.
        // Measured (item 45): the tick of its own is ~0.05 us/req on the GET/empty-
        // response shape and the fuse recovers ~0.03 of it; what is left is the flag
        // flip and the emit, which the unpatched shape paid too. The trailers and
        // auto-close shapes keep their own tick: there the ordering against
        // 'wantTrailers'/autoCloseNT's setImmediate is what node pins.
        this._finishFuse = true;
      } else {
        this._scheduleFinish();
      }
    }
    if (this._state.state === ST_OPEN) {
      this._state.state = ST_HALF_CLOSED_LOCAL;
    }
    if (this._waitForTrailers) {
      // one shot: a later end() must not ask for trailers a second time. The flag
      // itself stays set, because sendTrailers() is only allowed while it is set.
      if (first) {
        this._tick(wantTrailersNT, this);
      }
      return;
    }
    if (this._state.remoteClose === 1) {
      this._closeIfBothDone();
    } else {
      // the response is over and the peer's half is not: this is the shape node
      // closes for the application (see _maybeAutoClose). A stream the peer has
      // already ended takes the graceful close above, which is also what node's
      // wire shows there -- no RST, because nghttp2 refuses to reset what both
      // halves have closed (tools/probe-stream-teardown.js, 'request-ended').
      this._maybeAutoClose();
    }
  }

  // node's Http2Stream[kMaybeDestroy] (internal/http2/core.js): a response the
  // server session has finished, with trailers neither requested nor sent
  // (STREAM_FLAGS_HAS_TRAILERS) and a request side nobody ever started to consume
  // (`!state.didRead && readableFlowing === null`), is closed by the session
  // itself -- `setImmediate(callStreamClose)` off the writable side's 'finish',
  // and closeStream submits RST_STREAM(NO_ERROR). Measured on v26.12.1
  // (tools/probe-stream-teardown.js, 'answer-only'): HEADERS, DATA, then
  // RST_STREAM(NO_ERROR) on the wire and the stream destroyed -- and the
  // boundaries with it: 'resume-then-answer' shows that touching the readable
  // side stops the auto-close, and 'request-ended' that a stream the peer already
  // ended never gets one. Without it a peer that sends HEADERS without END_STREAM
  // and no DATA holds a stream and a _liveStreams slot until the idle timeout,
  // and a closing session waits for it forever (AGENTS.md 10, item 2).
  // `_consumeState === 0` is this file's reading of `!didRead && flowing ===
  // null`: no reader attached and no pause()/resume() called -- either has
  // touched the request, and node stops there too.
  _maybeAutoClose() {
    if (this._destroyed || !this.headersSent || this._waitForTrailers ||
        this._consumeState !== 0 || this._flowing === false ||
        this._dataRead === true) {
      return;
    }
    // node's own deferral: the RST goes out a turn after the response, and the
    // stream's 'close' with it (autoCloseNT above guards against a close() the
    // application made in between)
    setImmediate(autoCloseNT, this);
  }

  _closeIfBothDone() {
    if (this._destroyed || this._state.localClose !== 1 || this._state.remoteClose !== 1) {
      return;
    }
    this._closeNow();
    // An EOF that arrived while nobody was reading is still owed to the application, and it
    // goes out before 'close' -- the same pair the both-halves-in-one-turn path above uses.
    // Without this the stream simply never reported 'end' for a request that ended on its
    // HEADERS frame (END_STREAM on HEADERS is every GET): _remoteEnded() had parked the EOF
    // in _endPending for a reader that never appeared, and the local close below was the last
    // event the stream ever produced. Measured against node on exactly that shape: it emits
    // stream.end then stream.close (test/event-order.test.js, scenario eof).
    if (this._endPending || this._eofSeen === true) {
      this._endPending = false;
      this._tick(emitEndCloseNT, this);
      return;
    }
    this._tick(emitCloseDeliveredNT, this);
  }

  _closeNow() {
    this._state.state = ST_CLOSED;
    this._destroyed = true;
    this._gracefulClose = true;
    this._pending = null;
    this.session._dropStream(this, false);
    // node drops the stream's session reference in _destroy (internal/http2/core.js:2546,
    // `this[kSession] = undefined`) -- which for node runs only when nghttp2 closes the
    // stream, a tick after the end() that queued this close. The drop therefore moves to
    // the close-delivery tick (emitEndCloseNT/emitCloseDeliveredNT), keeping the
    // same-turn window live for pushStream exactly as node's window is. The _destroy path
    // (a peer reset) keeps its own synchronous drop -- node's nghttp2 closes that stream
    // inside the read batch.
  }

  _destroy(code, sendRst, err) {
    if (this._destroyed) {
      return;
    }
    if (this._finishFuse) {
      // The end() in this turn fused its finish into a close-delivery tick that this
      // destroy now replaces. The destroy is not the hot shape: hand the finish back the
      // separate tick it would have had, scheduled before the close ticks below -- the
      // position (and the post-destroy session view) finishNT had when it was always
      // scheduled from _endLocalSide.
      this._finishFuse = false;
      this._tick(finishNT, this);
    }
    this._destroyed = true;
    // node's destroy does not touch state.flowing — the readableFlowing getter keeps
    // reporting the last resume()/pause()/listener verdict even after the destroy
    // (measured: snapError inside the 'error' handler reads flowing true post-resume),
    // and every consumer here gates on _destroyed first.
    // node's destroy() runs checkError BEFORE the destroyed bit and before the
    // nextTick that emits: state.errored is already set in the same turn the
    // destroy happens (destroy.js checkError), so a getter read right after
    // destroy(err) sees it — the deferred emitErrorCloseNT only carries the event.
    if (err) {
      this._streamErrored = err;
    }
    this.rstCode = code;
    // node's rule for 'aborted' is about the WRITABLE side: "if the writable side of
    // the Http2Stream is still open, emit the 'aborted' event" -- closeStream's
    // `const { ending } = stream._writableState; if (!ending) ...`. The same shapes
    // measured against a live node server: a peer that resets a stream whose response
    // never started and whose end() never ran reports 'aborted'; a stream whose
    // writable ended -- by end(), by a file pump (node's processRespondWithFD calls
    // self.end() before the pump) -- does not, even when the octets are still in
    // flight. _ending is the portable reading of `ending`; _state.localClose would
    // answer the file paths wrong.
    const responseOpen = !this._ending;
    this._state.localClose = 1;
    this._state.state = ST_CLOSED;
    if (sendRst && this.session._open) {
      this.session.sendRst(this.id, code);
    }
    this._pending = null;
    this.session._dropStream(this, true);
    // The event is emitted synchronously -- before the 'end' that an already-queued
    // tick would otherwise deliver first. Marking the remote half closed keeps a
    // late END_STREAM from emitting 'end' after 'close'.
    this._state.remoteClose = 1;
    if (responseOpen) {
      this.aborted = true;
      this.emit('aborted');
    }
    // node clears the session reference before 'error'/'close' go out
    // (internal/http2/core.js:2546); 'aborted' above still sees it, the way
    // node's closeStream emits 'aborted' before _destroy runs.
    this.session = undefined;
    if (err) {
      this._tick(() => emitErrorCloseNT(this, err));
    } else if (this._isConsuming() &&
               (this._endPending || code === NO_ERROR || code === frames.CANCEL)) {
      // node's _destroy (internal/http2/core.js:2527) calls `this.push(null)`
      // unconditionally, but the EOF it pushes only reaches the readable when the
      // destroy was not an error: core.js:2541 turns every other code into
      // ERR_HTTP2_STREAM_ERROR first, and an errored destroy reports error+close
      // with no 'end' at all (measured on the over-long content-length refusal:
      // aborted, error, close). So the owed EOF goes out for exactly the codes
      // streamErrorOf does not name -- a plain destroy() and an abort (CANCEL) --
      // plus the parked-END_STREAM case this branch has always replayed. Measured
      // shapes: respond + close(8), request ended on its HEADERS -- aborted, end,
      // close; and a stream destroyed mid-pipe with no END_STREAM ever sent --
      // again aborted, end, close, which is what ends and unpipes the dest
      // (test/pipe-parity.test.js). Without it the deferred resume of an attached
      // reader is cancelled by the destroy bit and the owed 'end' never goes out
      // (test/event-order.test.js, scenario reset).
      this._endPending = false;
      this._tick(emitEndCloseNT, this);
    } else {
      this._tick(emitCloseNT, this);
    }
  }

  // --- the compat layer's handlers ------------------------------------------------
  // The compat layer does not subscribe to the stream's events: it installs one
  // dispatch function and the stream calls it -- subscriptions are an order of
  // magnitude more expensive per request than the dispatch (OPTIMIZATION.md
  // item 5) -- and the handlers want the stream as `this` anyway.
  //
  // The dispatch runs BEFORE the event reaches the emitter, which is the order
  // the subscriptions had: the compat layer's own handlers first, the
  // application's listeners after.
  emit(name, arg) {
    const dispatch = this._compatDispatch;
    if (dispatch !== null) {
      dispatch.call(this, name, arg);
    }
    // The argument list is forwarded as it came: a listener that counts its
    // arguments must not see an extra undefined.
    if (arguments.length === 1) {
      return super.emit(name);
    }
    if (arguments.length === 2) {
      return super.emit(name, arg);
    }
    return super.emit.apply(this, arguments);
  }

  // --- inbound flow control ----------------------------------------------------
  // Attaching a reader is how the application says "send me the body": whatever
  // arrived before it did is replayed -- on the next tick, like node's
  // kResumeScheduled resume_, not inside the on() call (measured: a read() in the
  // same turn as the attach still sees the buffer). once()/addListener are
  // covered by the listenerCount() check at delivery time.
  on(name, fn) {
    const firstReader = (name === 'data' || name === 'readable') &&
                        this.listenerCount(name) === 0;
    const r = super.on(name, fn);
    if (name === 'data') {
      if (firstReader) {
        this._readerFlow(name);
      }
      this._scheduleResume();
    } else if (name === 'readable') {
      if (firstReader) {
        this._readerFlow(name);
      }
      this._scheduleReadable();
    }
    return r;
  }

  once(name, fn) {
    const firstReader = (name === 'data' || name === 'readable') &&
                        this.listenerCount(name) === 0;
    const r = super.once(name, fn);
    if (name === 'data') {
      if (firstReader) {
        this._readerFlow(name);
      }
      this._scheduleResume();
    } else if (name === 'readable') {
      if (firstReader) {
        this._readerFlow(name);
      }
      this._scheduleReadable();
    }
    return r;
  }

  // node's Readable.prototype.on: attaching 'data' resumes, unless the stream was
  // explicitly paused; attaching 'readable' takes the stream out of flowing mode
  // even after resume() (measured: resume() then on('readable') reads false).
  // Both rules show up on the readableFlowing getter only — the replay that
  // actually moves the bytes stayed where it was.
  _readerFlow(name) {
    if (name === 'data') {
      if (this._flowing !== false) {
        this._flowing = true;
      }
    } else if (this._eofEmitted !== true) {
      this._flowing = false;
    }
  }

  // Credit goes back when the application takes the bytes, so a body nobody
  // reads closes the sender's window instead of growing our heap. The buffer of
  // unread chunks cannot exceed the window we advertised, because the peer is
  // not allowed to send more than that without a credit we never gave.
  // A 'readable' listener is NOT consuming: the pull model buffers and waits
  // for read(), which is where that credit comes back (node's readable mode
  // releases nothing until the app pulls). A 'data' listener is not consuming
  // either while the stream sits in pull or paused mode (_flowing === false) --
  // node's kHasFlowing rule measured in the merge arm: the chunks stay in the
  // buffer for read() and only read()'s own data emission delivers them.
  _isConsuming() {
    if (this._consumeState === 2) {
      return false;
    } // the reader asked us to stop
    return this._consumeState === 1 ||
           (this._flowing !== false && this.listenerCount('data') > 0);
  }

  // Called when a reader shows up: replay what was buffered, in order, and let
  // later frames through directly.
  _startConsuming() {
    this._consumeState = 1;
    const pending = this._pending;
    if (pending !== null) {
      this._pending = null;
      for (let i = 0; i < pending.length; i++) {
        const c = pending[i];
        this._dataRead = true;
        if (c.length === undefined) {
          // a pushed or decoded chunk: delivered, and it owes no credit for
          // itself -- but a string entry that stands for wire octets carries
          // their count and pays it here
          if (c.bytes !== undefined) {
            this._release(c.bytes);
          }
          this.emit('data', c.data);
        } else {
          this._release(c.length);
          this.emit('data', c);
        }
      }
    }
    if ((this._endPending || this._eofSeen === true) && !this._destroyed) {
      this._endPending = false;
      this._scheduleEOF();
    }
  }

  // Internal pause, used by the compat layer when its Readable is full. There is
  // no public pause()/resume() yet, and this is the only reason it exists.
  _pauseConsuming() {
    this._consumeState = 2;
  }

  _release(n) {
    if (n > 0) {
      this.session._consume(this, n);
    }
  }

  _recvData(buf) {
    const n = buf.length;
    if (n === 0) {
      return;
    } // an empty DATA frame carries no payload
    this._recvUsed += n;
    if (this._decoder !== undefined) {
      // arrival decodes at the door, node's push path with a decoder set: the
      // queue holds characters from here on. A chunk the decoder swallowed
      // whole (split multi-byte sequence) produces no entry and no event --
      // node's `chunk.length === 0` return -- and its octets are held against
      // the credit of the entry that finally comes out.
      let held = 0;
      if (this._decHeld !== undefined) {
        held = this._decHeld;
        this._decHeld = undefined;
      }
      const str = this._decoder.write(buf);
      if (str.length === 0) {
        this._decHeld = n + held;
        return;
      }
      if (this._isConsuming() && this._pending === null) {
        this._dataRead = true;
        this._release(n + held);
        this.emit('data', str);
        return;
      }
      if (this._pending === null) {
        this._pending = [];
      }
      this._pending.push({ data: str, bytes: n + held });
      this._scheduleReadable();
      return;
    }
    if (this._isConsuming() && this._pending === null) {
      this._dataRead = true;
      this._release(n);
      this.emit('data', buf);
      return;
    }
    // the chunk is either a view of a socket read or a buffer built for this frame
    // alone; both outlive the tick, so it can simply be queued. A consuming reader
    // with a queue still standing lands here too: resume()'s delivery is scheduled,
    // not synchronous (node's resume_ tick), and arriving bytes must not overtake
    // the buffered ones.
    if (this._pending === null) {
      this._pending = [];
    }
    this._pending.push(buf);
    // readable-mode arrival: the pull consumer learns about it through
    // 'readable', not through the bytes (node's needReadable/emitReadable).
    this._scheduleReadable();
  }
}

// node wraps the whole method in util.deprecate, so the warning fires once per
// process with this exact message -- typo included, byte-identical to
// internal/http2/core.js:2620 (DEP0194).
Http2Stream.prototype.priority = deprecate(
  Http2Stream.prototype.priority,
  'http2Stream.priority is longer supported after priority signalling was deprecated in RFC 9113',
  'DEP0194');

function errorOf(code, msg) {
  const err = new Error(msg);
  err.code = code;
  return err;
}

// node's Http2Stream.close validates its code with validateInteger(code, 'code', 0,
// kMaxInt) and the callback with validateFunction (internal/http2/core.js:2474,
// kMaxInt = 2^32 - 1 at core.js:239). The messages are internal/validators', read
// out of it in the same session: a non-number is ERR_INVALID_ARG_TYPE, a
// non-integer or an out-of-range integer is ERR_OUT_OF_RANGE.
// The Received-tail is determineSpecificType (internal/errors.js), ported from the
// bundled source and measured through Http2Stream.close on a live v26.12.1 client:
// strings quote with '' and flip to JSON.stringify when the value itself carries a
// quote, both truncated at 28 octets to 25 plus '...'; -0/NaN/Infinity are named;
// an object reports `an instance of ${constructor.name}` only when that name is a
// non-empty string, else the inspect fallback at depth -1; `function ${name}` keeps
// the trailing space for an anonymous function; the generic tail inspects, it does
// not String().
function specType(v) {
  if (v === null) {
    return 'null';
  }
  if (v === undefined) {
    return 'undefined';
  }
  const t = typeof v;
  if (t === 'string') {
    if (v.length > 28) {
      v = `${v.slice(0, 25)}...`;
    }
    return v.indexOf("'") === -1 ? `type string ('${v}')`
      : `type string (${JSON.stringify(v)})`;
  }
  if (t === 'number') {
    if (v === 0) {
      return 1 / v === -Infinity ? 'type number (-0)' : 'type number (0)';
    }
    if (v !== v) {
      return 'type number (NaN)';
    }
    if (v === Infinity) {
      return 'type number (Infinity)';
    }
    if (v === -Infinity) {
      return 'type number (-Infinity)';
    }
    return `type number (${v})`;
  }
  if (t === 'boolean') {
    return v ? 'type boolean (true)' : 'type boolean (false)';
  }
  if (t === 'bigint') {
    return `type bigint (${v}n)`;
  }
  if (t === 'symbol') {
    return `type symbol (${String(v)})`;
  }
  if (t === 'function') {
    return `function ${v.name}`;
  }
  if (t === 'object') {
    // `constructor` may be user-controlled: node reads it once and only trusts a
    // non-empty string name (internal/errors.js).
    const name = v.constructor?.name;
    if (typeof name === 'string' && name !== '') {
      return `an instance of ${name}`;
    }
    return inspect(v, { depth: -1 });
  }
  let shown = inspect(v, { colors: false });
  if (shown.length > 28) {
    shown = `${shown.slice(0, 25)}...`;
  }
  return `type ${t} (${shown})`;
}

// node's Http2Stream.close (core.js:2474) validates its code through
// validateInteger(code, 'code', 0, kMaxInt) -- kMaxInt is 2^32-1 (core.js:239) -- and
// its callback through validateFunction; the three verdicts and their exact texts are
// measured on a live v26.12.1 client: a non-number code is ERR_INVALID_ARG_TYPE
// ("must be of type number"), a non-integer number is ERR_OUT_OF_RANGE ("It must be an
// integer"), and a code outside [0, 2^32-1] is ERR_OUT_OF_RANGE ("It must be >= 0 &&
// <= 4294967295"). The callback's own message names "callback" and follows the same
// determineSpecificType shapes (measured: string, null, number).
function validateRstCode(code, callback) {
  if (typeof code !== 'number') {
    throw errorOf('ERR_INVALID_ARG_TYPE',
      `The "code" argument must be of type number. Received ${specType(code)}`);
  }
  if (!Number.isInteger(code)) {
    throw errorOf('ERR_OUT_OF_RANGE',
      `The value of "code" is out of range. It must be an integer. Received ${code}`);
  }
  if (code < 0 || code > 4294967295) {
    throw errorOf('ERR_OUT_OF_RANGE',
      `The value of "code" is out of range. It must be >= 0 && <= 4294967295. Received ${code}`);
  }
  if (callback !== undefined && typeof callback !== 'function') {
    throw errorOf('ERR_INVALID_ARG_TYPE',
      `The "callback" argument must be of type function. Received ${specType(callback)}`);
  }
}

// --- the async-iteration machinery ----------------------------------------------
// Everything below reproduces node's internal/streams/readable.js:1552-1805
// (streamToAsyncIterator/createAsyncIterator) and internal/streams/operators,
// read from the binary in the same session as the measurements cited at the
// methods. Two simplifications are honest, not inventions: (a) the iterator
// never meets a thenable chunk -- push() validates its argument, so the queue
// holds only Buffer/string/null and node's `chunk?.then` unwrapping and the
// two-error AggregateError race it guards cannot occur (measured: an errored
// iteration rejects with the bare error); (b) the FixedQueue node parks
// queued requests in is an array here -- queue depth is a behaviour of the
// consumer, not of the protocol.

const kEmpty = Symbol('kEmpty');
const kEof = Symbol('kEof');
// %AsyncIteratorPrototype% in V8: the function's .prototype is an INSTANCE of
// the (shared) async-generator prototype, so the intrinsic with
// [Symbol.asyncIterator]/[Symbol.asyncDispose] and no own methods sits TWO
// levels up. Verified identity with the proto of a live node v26 iterator
// object; the single getPrototypeOf lands on the generator prototype instead.
// Node's own iterator is NOT this shape on every major: 22 and 24 hand back a
// real async-generator instance, whose proto has no own keys at all. The
// intrinsic is the only anchor stable across majors, and the behaviour that
// depends on it ([Symbol.asyncIterator] resolving through the chain,
// self-identical) is verified per major; exact proto identity is unportable.
const ASYNC_ITERATOR_PROTO =
  Object.getPrototypeOf(Object.getPrototypeOf(async function* () {}.prototype));

function noop() {}

// node's internal AbortError as the stream machinery constructs it (measured
// on a live node break: name 'AbortError', code 'ABORT_ERR'). core.js:2516
// maps it onto RST CANCEL(8) inside _destroy.
function abortError(cause) {
  const err = new Error('The operation was aborted',
    cause === undefined ? undefined : { cause });
  err.name = 'AbortError';
  err.code = 'ABORT_ERR';
  return err;
}

function validateObjectArg(value, name) {
  if (value === null || typeof value !== 'object') {
    throw errorOf('ERR_INVALID_ARG_TYPE',
      `The "${name}" argument must be of type object. Received ${inspect(value)}`);
  }
}

function validateFunctionArg(value, name) {
  if (typeof value !== 'function') {
    throw errorOf('ERR_INVALID_ARG_TYPE',
      `The "${name}" argument must be of type function. Received ${inspect(value)}`);
  }
}

// node's pair in every operator: validateObject(options) then
// validateAbortSignal(options.signal).
function validateSignalArg(options) {
  if (options != null && options.signal != null && !(options.signal instanceof AbortSignal)) {
    throw errorOf('ERR_INVALID_ARG_TYPE',
      'The "options.signal" argument must be an instance of type AbortSignal.');
  }
}

function validateOperatorOptions(options) {
  if (options != null) {
    validateObjectArg(options, 'options');
  }
  validateSignalArg(options);
}

// node's toIntegerOrInfinity (operators:298): Number coercion per the
// iterator-helpers proposal, then the range refusal.
function toIntegerOrInfinity(number) {
  number = Number(number);
  if (Number.isNaN(number)) {
    return 0;
  }
  if (number < 0) {
    throw errorOf('ERR_OUT_OF_RANGE',
      `The value of "number" is out of range. It must be >= 0. Received ${number}`);
  }
  return number;
}

// node's createAsyncIterator (readable.js:1576). The request protocol -- next
// fast path, queue behind an inFlight request, return/throw draining through
// the same pump -- is reproduced member by member; the wake is h2lean's
// 'readable' event (node's emitReadable, same coalescing) and the end verdict
// comes from the error/end/close trio standing in for
// eos(stream, { writable: false }).
function createStreamIterator(stream, options) {
  let callback = noop;
  let error; // undefined: active, null: ended cleanly, else: the Error
  let started = false;
  let completed = false;
  let inFlight = false; // an asynchronous request is outstanding
  let queue = null; // requests received while inFlight
  let draining = false;
  let detach = noop;

  function fire() {
    const cb = callback;
    callback = noop;
    cb();
  }

  function wait() {
    return new Promise((resolve) => {
      callback = resolve;
    });
  }

  function start() {
    started = true;
    stream.on('readable', fire);
    // node's eos(stream, { writable: false }, cb), adapted: the verdict
    // handlers record the FIRST verdict and wake the pump (node's once-wrapped
    // callback suppresses the rest -- an 'end' followed by a destroy(err) is
    // swallowed on node, measured off a live client), and the LISTENERS stay
    // attached until finalize's detach branch -- the part that matters here:
    // node's eos keeps its 'error' handler attached through the teardown, so a
    // destroy that races a natural end does not turn into an unhandled
    // 'error'. A close with neither end nor error is node's eos verdict
    // ERR_STREAM_PREMATURE_CLOSE ('Premature close', read out of
    // internal/errors with --expose-internals).
    const settle = (err) => {
      if (error !== undefined) {
        return;
      }
      error = err;
      fire();
    };
    const onEnd = () => {
      settle(null);
    };
    const onClose = () => {
      settle(errorOf('ERR_STREAM_PREMATURE_CLOSE', 'Premature close'));
    };
    stream.on('error', settle);
    stream.on('end', onEnd);
    stream.on('close', onClose);
    detach = () => {
      stream.removeListener('readable', fire);
      stream.removeListener('error', settle);
      stream.removeListener('end', onEnd);
      stream.removeListener('close', onClose);
    };
    // node's eos settles immediately (on the next tick) when the stream has
    // ALREADY reached its verdict at start(): a second iterator over an ended
    // stream gets `{done:true}` (measured on live node: every() after some()
    // on the same stream answers true without hanging), and over a destroyed
    // one gets the premature-close error.
    if (stream.readableEnded === true) {
      stream._tick(() => settle(null));
    } else if (stream.destroyed === true) {
      stream._tick(() => settle(errorOf('ERR_STREAM_PREMATURE_CLOSE', 'Premature close')));
    }
  }

  function finalize() {
    completed = true;
    // node's finalize (readable.js:1609) reads autoDestroy off the state
    // object; Http2Stream fixes it false (core.js:2132), so the second
    // clause reduces to `error === undefined`: only a still-active
    // return()/break destroys -- node's destroyer(stream, null) on a
    // not-finished stream is destroy(new AbortError()), which core.js:2516
    // turns into RST CANCEL. h2lean's public destroy() derives
    // INTERNAL_ERROR from any Error object (its own documented rule, task
    // 17), so the iterator calls the engine with node's derived pair
    // directly. Measured: break -- destroyed true, rstCode 8, aborted,
    // error:ABORT_ERR, close; natural end -- destroyed stays false.
    if ((error || options?.destroyOnReturn !== false) && error === undefined) {
      if (!stream.destroyed) {
        stream._destroy(frames.CANCEL, true, abortError());
      }
    } else {
      stream.removeListener('readable', fire);
      detach();
    }
  }

  function drain() {
    // node's guard: requests settled synchronously call back into drain(),
    // and one loop runs instead of one recursion per request.
    if (draining) {
      return;
    }
    draining = true;
    try {
      while (!inFlight && queue !== null && queue.length > 0) {
        const req = queue.shift();
        if (req.type === 'next') {
          processNext(req.resolve, req.reject);
        } else if (req.type === 'return') {
          processReturn(req.value, req.resolve);
        } else {
          processThrow(req.value, req.reject);
        }
      }
    } finally {
      draining = false;
    }
  }

  function pump(resolve, reject) {
    const chunk = stream.destroyed ? null : stream.read();
    if (chunk !== null) {
      inFlight = false;
      resolve({ done: false, value: chunk });
      if (queue !== null) {
        drain();
      }
    } else if (error) {
      inFlight = false;
      finalize();
      reject(error);
      if (queue !== null) {
        drain();
      }
    } else if (error === null) {
      inFlight = false;
      finalize();
      resolve({ done: true, value: undefined });
      if (queue !== null) {
        drain();
      }
    } else {
      // nothing buffered yet: wait for the next 'readable' or end verdict
      // and retry, node's wakeup-promise tail.
      wait().then(() => pump(resolve, reject));
    }
  }

  function processNext(resolve, reject) {
    if (completed) {
      resolve({ done: true, value: undefined });
      return;
    }
    if (!started) {
      start();
    }
    inFlight = true;
    pump(resolve, reject);
  }

  function processReturn(value, resolve) {
    if (!completed) {
      if (started) {
        finalize();
      } else {
        // never started: complete without touching the stream.
        completed = true;
      }
    }
    resolve({ done: true, value });
  }

  function processThrow(err, reject) {
    if (completed || !started) {
      completed = true;
      reject(err);
      return;
    }
    error = err;
    finalize();
    reject(err);
  }

  const iter = {
    __proto__: ASYNC_ITERATOR_PROTO,
    next() {
      if (!inFlight && !completed) {
        if (!started) {
          start();
        }
        const chunk = stream.destroyed ? null : stream.read();
        if (chunk !== null) {
          return Promise.resolve({ done: false, value: chunk });
        }
        if (error) {
          finalize();
          return Promise.reject(error);
        }
        if (error === null) {
          finalize();
          return Promise.resolve({ done: true, value: undefined });
        }
        inFlight = true;
        return new Promise((resolve, reject) => {
          wait().then(() => pump(resolve, reject));
        });
      }
      return new Promise((resolve, reject) => {
        if (inFlight) {
          (queue ??= []).push({ __proto__: null, type: 'next', value: undefined, resolve, reject });
        } else {
          resolve({ done: true, value: undefined });
        }
      });
    },
    return(value) {
      return new Promise((resolve) => {
        if (inFlight) {
          (queue ??= []).push({ __proto__: null, type: 'return', value, resolve, reject: null });
        } else {
          processReturn(value, resolve);
        }
      });
    },
    throw(err) {
      return new Promise((resolve, reject) => {
        if (inFlight) {
          (queue ??= []).push({ __proto__: null, type: 'throw', value: err, resolve, reject });
        } else {
          processThrow(err, reject);
        }
      });
    }
  };
  // node's streamToAsyncIterator hangs the source on the iterator object
  // (readable.js:1563-1565); measured raw.stream === rd on a live node.
  iter.stream = stream;
  return iter;
}

// node's operators (internal/streams/operators). Each is a plain function or
// async function mirroring the original's argument shape, so the synchronous
// validation the transform family performs (measured: map('nope') throws
// ERR_INVALID_ARG_TYPE out of the call) and the rejection the promise family
// produces land exactly where node puts them.

function opMap(stream, fn, options) {
  validateFunctionArg(fn, 'fn');
  validateOperatorOptions(options);
  let concurrency = 1;
  if (options?.concurrency != null) {
    concurrency = Math.floor(options.concurrency);
  }
  let highWaterMark = concurrency - 1;
  if (options?.highWaterMark != null) {
    highWaterMark = Math.floor(options.highWaterMark);
  }
  if (!Number.isInteger(concurrency) || concurrency < 1) {
    throw errorOf('ERR_OUT_OF_RANGE',
      `The value of "options.concurrency" is out of range. It must be >= 1. Received ${concurrency}`);
  }
  if (!Number.isInteger(highWaterMark) || highWaterMark < 0) {
    throw errorOf('ERR_OUT_OF_RANGE',
      `The value of "options.highWaterMark" is out of range. It must be >= 0. Received ${highWaterMark}`);
  }
  highWaterMark += concurrency;
  // node builds its always-present signal with AbortSignal.any([...]) --
  // any([]) is a fresh never-aborted signal, which a never-aborted
  // controller's signal is byte-equivalent to for everything the operator
  // reads off it.
  const signal = options?.signal ?? new AbortController().signal;

  return (async function* map() {
    const queue = [];
    const signalOpt = { signal };
    let next = null;
    let resume = null;
    let done = false;
    let cnt = 0;

    function onCatch() {
      done = true;
      afterItemProcessed();
    }

    function afterItemProcessed() {
      cnt -= 1;
      maybeResume();
    }

    function maybeResume() {
      if (resume && !done && cnt < concurrency && queue.length < highWaterMark) {
        const r = resume;
        resume = null;
        r();
      }
    }

    async function pump() {
      try {
        for await (let val of stream) {
          if (done) {
            return;
          }
          if (signal.aborted) {
            throw abortError();
          }
          try {
            val = fn(val, signalOpt);
            if (val === kEmpty) {
              continue;
            }
            val = Promise.resolve(val);
          } catch (err) {
            val = Promise.reject(err);
          }
          cnt += 1;
          val.then(afterItemProcessed, onCatch);
          queue.push(val);
          if (next) {
            const n = next;
            next = null;
            n();
          }
          if (!done && (queue.length >= highWaterMark || cnt >= concurrency)) {
            await new Promise((resolve) => {
              resume = resolve;
            });
          }
        }
        queue.push(kEof);
      } catch (err) {
        const val = Promise.reject(err);
        val.then(afterItemProcessed, onCatch);
        queue.push(val);
      } finally {
        done = true;
        if (next) {
          const n = next;
          next = null;
          n();
        }
      }
    }

    pump();

    try {
      while (true) {
        while (queue.length > 0) {
          const val = await queue[0];
          if (val === kEof) {
            return;
          }
          if (signal.aborted) {
            throw abortError();
          }
          if (val !== kEmpty) {
            yield val;
          }
          queue.shift();
          maybeResume();
        }
        await new Promise((resolve) => {
          next = resolve;
        });
      }
    } finally {
      done = true;
      if (resume) {
        const r = resume;
        resume = null;
        r();
      }
    }
  })();
}

function opFilter(stream, fn, options) {
  validateFunctionArg(fn, 'fn');
  async function filterFn(value, opt) {
    if (await fn(value, opt)) {
      return value;
    }
    return kEmpty;
  }
  return opMap(stream, filterFn, options);
}

async function opForEach(stream, fn, options) {
  validateFunctionArg(fn, 'fn');
  async function forEachFn(value, opt) {
    await fn(value, opt);
    return kEmpty;
  }
  // node drains the mapped generator with an empty for-await body. The same
  // descent is spelled out here -- an fn error propagates out of the mapped
  // generator's own body, so its cleanup runs at the throw point and no
  // abrupt-close return() call from this loop would add anything.
  const it = opMap(stream, forEachFn, options)[Symbol.asyncIterator]();
  let res = await it.next();
  while (!res.done) {
    res = await it.next();
  }
}

function opFlatMap(stream, fn, options) {
  const values = opMap(stream, fn, options);
  return (async function* flatMap() {
    for await (const val of values) {
      yield* val;
    }
  })();
}

function opDrop(stream, number, options) {
  validateOperatorOptions(options);
  const limit = toIntegerOrInfinity(number);
  return (async function* drop() {
    if (options?.signal?.aborted) {
      throw abortError();
    }
    let numberLeft = limit;
    for await (const val of stream) {
      if (options?.signal?.aborted) {
        throw abortError();
      }
      if (numberLeft-- <= 0) {
        yield val;
      }
    }
  })();
}

function opTake(stream, number, options) {
  validateOperatorOptions(options);
  const limit = toIntegerOrInfinity(number);
  return (async function* take() {
    if (options?.signal?.aborted) {
      throw abortError();
    }
    let numberLeft = limit;
    for await (const val of stream) {
      if (options?.signal?.aborted) {
        throw abortError();
      }
      if (numberLeft-- > 0) {
        yield val;
      }
      // Don't get another item from iterator in case we reached the end --
      // node's comment; the return() this early exit triggers on the source
      // iterator is what destroys a stream taken short of its EOF.
      if (numberLeft <= 0) {
        return;
      }
    }
  })();
}

async function opSome(stream, fn, options) {
  for await (const unused of opFilter(stream, fn, options)) {
    return true;
  }
  return false;
}

async function opEvery(stream, fn, options) {
  validateFunctionArg(fn, 'fn');
  // https://en.wikipedia.org/wiki/De_Morgan%27s_laws -- node's comment.
  return !(await opSome(stream, async (...args) => !(await fn(...args)), options));
}

async function opFind(stream, fn, options) {
  for await (const result of opFilter(stream, fn, options)) {
    return result;
  }
  return undefined;
}

async function opReduce(stream, hasInitial, reducer, initialValue, options) {
  validateFunctionArg(reducer, 'reducer');
  validateOperatorOptions(options);
  if (options?.signal?.aborted) {
    const err = abortError(options.signal.reason);
    stream.once('error', () => {}); // the error is already propagated
    // node awaits its internal eos, which RESOLVES on the errored teardown;
    // the callback form wrapped here is that promise, since the public
    // callback-less `finished` refuses instead.
    await new Promise((resolve) => {
      // h2lean's destroy() returns nothing, unlike node's, so the stream is
      // handed to eos on its own line.
      stream.destroy(err);
      finished(stream, resolve);
    });
    throw err;
  }
  const ac = new AbortController();
  const signal = ac.signal;
  if (options?.signal) {
    options.signal.addEventListener('abort', () => ac.abort(), { once: true });
  }
  let gotAnyItemFromStream = false;
  try {
    for await (const value of stream) {
      gotAnyItemFromStream = true;
      if (options?.signal?.aborted) {
        throw abortError();
      }
      if (!hasInitial) {
        initialValue = value;
        hasInitial = true;
      } else {
        initialValue = await reducer(initialValue, value, { signal });
      }
    }
    if (!gotAnyItemFromStream && !hasInitial) {
      // node's ReduceAwareErrMissingArgs: same code, same custom message.
      throw errorOf('ERR_MISSING_ARGS', 'Reduce of an empty stream requires an initial value');
    }
  } finally {
    ac.abort();
  }
  return initialValue;
}

async function opToArray(stream, options) {
  validateOperatorOptions(options);
  const result = [];
  for await (const val of stream) {
    if (options?.signal?.aborted) {
      throw abortError(options.signal.reason);
    }
    result.push(val);
  }
  return result;
}

// The error a stream reports when an RST_STREAM ends it, on either side. node's rule is
// one line (internal/http2/core.js:2543): `if (err == null && code !== NGHTTP2_NO_ERROR &&
// code !== NGHTTP2_CANCEL) err = new ERR_HTTP2_STREAM_ERROR(nameForErrorCode[code] || code)`.
// So a graceful reset (0) and a client abort (8) are NOT errors -- measured on a live node
// client and a live node server, both report only 'aborted'/'close' for those two codes --
// and every other code names itself in the message. h2lean used to answer every code with
// 'HTTP/2 stream error' on the client and with no error at all on the server.
function streamErrorOf(code) {
  if (code === frames.NO_ERROR || code === frames.CANCEL) {
    return null;
  }
  return errorOf('ERR_HTTP2_STREAM_ERROR',
    `Stream closed with error code ${frames.ERROR_NAMES[code] || code}`);
}

module.exports = { Http2Stream, errorOf, streamErrorOf, validateRstCode, emitNT, emitCloseNT, emitDrainNT };

// Http2ServerStream: the stream a server request handler is handed.
//
// v1 deliberately implements the parts of the contract that can be honoured
// honestly, and omits the ones that cannot:
//   * this class extends the shared `Http2Stream` base, which itself rests on
//     `stream.Stream`, not Duplex and not a bare EventEmitter. node's Http2Stream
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
//     all says nothing on the wire and leaves headersSent false on both stacks; the
//     writable side finishes and the stream goes with the connection. A body of zero
//     octets still counts as a write and starts the response (tools/probe-end-empty.js).
//   * a response STARTED and then destroyed in the same turn of the loop is the other:
//     node submits the HEADERS to nghttp2 and nothing sends them before the destroy, so
//     the teardown discards them and the peer sees only RST_STREAM. respond() here frames
//     them into the session's staging buffer immediately, so _destroy() carves that
//     stream's frames out before queuing its reset -- the same purge the refuse path uses.
//     A body node had already submitted (a non-empty write with the response open) is kept.
//     The trigger is the turn, not the empty write: that write flushes in the same turn on
//     both stacks, and a destroy a setImmediate later agrees too. headersSent and rstCode
//     are the same either way. Measured by tools/probe-zero-write.js, pinned in
//     test/response-start.test.js; respond()+end('body') still keeps the END_STREAM node
//     loses, which that file pins on h2lean's side.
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
//     the destroy path. An array-form headers argument passes through hdr.prepare() as-is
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
const { Duplex, finished, addAbortSignal, destroy: destroyStream } = require('node:stream');
const { inspect, deprecate } = require('node:util');
const frames = require('../frames');
const {
  ST_OPEN, ST_HALF_CLOSED_LOCAL, ST_HALF_CLOSED_REMOTE, ST_CLOSED, NO_ERROR,
  PROTOCOL_ERROR, INTERNAL_ERROR, HEADERS
} = frames;
const hdr = require('../headers');
const { setTimeout: idleSetTimeout, clearTimeout: idleClearTimeout } = require('../fast-timer');
const { Http2Stream: BaseHttp2Stream, EMPTY, kCompatSocket, READABLE_HWM, WRITABLE_HWM, emitCloseNT, emitErrorCloseNT, emitErrorOnlyNT, emitEndNT, wantTrailersNT, finishNT, emitEndCloseNT, emitCloseDeliveredNT, noopClose, FILE_CHUNK, isFileHandle, argTypeError, fdOptions, prepareResponseHeadersObject, errorOf, validateRstCode, abortError, validateObjectArg, validateSignalArg, validateTimeout, streamErrorOf, createStreamIterator } = require('../Http2Stream');

// The bags respond() passes into the header path are read-only there: hdr.prepare()
// and session.sendHeadersAt()/_writeBlockAt() only read sendDate, and nothing stores
// the bag. Sharing them removes one object per cache-hit response (measured: 32 B/op
// on the call-shaped probe) and one more when the stream API omits options.
const NO_OPTIONS = Object.freeze({});
const SEND_DATE_OPTIONS = Object.freeze({ sendDate: true });
const NO_SEND_DATE_OPTIONS = Object.freeze({ sendDate: false });

// node's Writable.afterWrite: one deferred pass per burst resets the buffered
// length to zero and emits 'drain' only when a needDrain bit was set and the
// writable is still able to go on. A queued body keeps its own credit drain in
// the session's _release(), so the two never fire twice for one stall.
function resetWritableLength(stream) {
  const ws = stream._writableState;
  ws.tickScheduled = false;
  ws.length = 0;
  if (ws.needDrain && !stream._ending && !stream._destroyed && stream._queued === null) {
    ws.needDrain = false;
    stream._needDrain = false;
    stream.emit('drain');
  }
}

// node's per-stream idle timer (setStreamTimeout in internal/stream_base_commons.js)
// emits on the STREAM, not on its session. The session timer is a separate
// handle, so a paused request body can produce both events at the same deadline
// (measured on a live node v26.14.0 server: stream-timeout and server-timeout
// 6 ms after a reader paused with a 300 ms timeout on both).
function armStreamTimer(stream, ms) {
  const timer = idleSetTimeout(onStreamTimeout, ms, stream);
  if (timer.unref) {
    timer.unref();
  }
  return timer;
}

function onStreamTimeout(stream) {
  stream._streamIdleTimer = null;
  if (stream._destroyed) {
    return;
  }
  // A response body parked on credit is a write in progress: node's callTimeout
  // refreshes instead of firing for that whole turn (core.js:2628-2649). The
  // session timer still watches the connection's silence independently, so this
  // never leaves a stalled stream immortal.
  if (stream._queued !== null) {
    stream._streamIdleTimer = armStreamTimer(stream, stream.timeout);
    return;
  }
  stream.emit('timeout');
}

// The unread-request auto-close, checked when the deferred turn runs rather than
// when the writable half ended. node's Http2Stream[kMaybeDestroy] makes the same
// decision at that point: a DATA frame in the same read batch as the answer can
// start a reader before the setImmediate fires, and an application that has begun
// reading keeps the request half until the peer's END_STREAM or a reset. Measured
// with a 100 MB unread POST on v26.14.0: node delivers all of it before 'end',
// and a raw client sees no RST_STREAM; the eager check ended h2lean's stream after
// the first 65535 octets and reset it. The still-unread shape keeps node's close.
function deferredAutoCloseNT(stream) {
  stream._autoCloseScheduled = false;
  if (stream._destroyed || !stream.headersSent || stream._waitForTrailers ||
      stream._consumeState !== 0 || stream._flowing === false ||
      stream._dataRead === true) {
    return;
  }
  stream._tick(emitEndNT, stream);
  stream._destroy(NO_ERROR, true);
}

// A peer's RST_STREAM(NO_ERROR) before END_STREAM: node's closeStream() emits
// 'aborted', ends the writable and pushes the readable EOF, so the application
// sees 'finish' then 'end' before 'close', with the public destroyed bit still
// false until that close (measured on v26.14.0 with a response started and no
// queued body). The stream's internal bit is already set by then, so the public
// getter is held back for this one path and released here.
function peerRstEndCloseNT(stream) {
  if (stream._finishFuse) {
    stream._finishFuse = false;
  }
  finishNT(stream);
  if (stream._eofEmitted !== true) {
    stream._eofEmitted = true;
    stream.emit('end');
  }
  stream._closeDelivered = true;
  stream.session = undefined;
  stream._rstPublicDestroyed = false;
  stream.emit('close');
}

class Http2Stream extends BaseHttp2Stream {
  constructor(session, id) {
    super();
    this.id = id;
    this.session = session;
    // The session's one tick route -- node's queue or the batched pump of
    // lib/fast-tick.js; every deferred callback of this stream goes through it.
    this._tick = session._tick;
    // The session's one immediate route -- node's setImmediate or the batched
    // pump of lib/fast-immediate.js; the deferred auto-close goes through it.
    this._immediate = session._immediate;
    // A stream's own setTimeout handle, independent of the session's. Both are
    // armed by the application explicitly (server.timeout arms only the latter).
    this._streamIdleTimer = null;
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
    // node seeds this from the initialWindowSize in effect when the stream opens: the C++
    // default of 65535 until our SETTINGS is acked, the advertised value afterwards
    // (measured on v26.12.1 with initialWindowSize 18: HEADERS before the ACK reports
    // 65535, one after reports 18). A stream therefore keeps the window it was born with
    // even if SETTINGS changes later, which is why the credit math uses this same value.
    this._streamInitialWindow = session._settingsAcked
      ? session.localSettings.initialWindowSize : 65535;
    this._state = {
      state: ST_OPEN,
      weight: 16,
      sumDependencyWeight: 0,
      localClose: 0,
      remoteClose: 0,
      localWindowSize: this._streamInitialWindow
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
    // node's Writable/nghttp2 hand-off decides which of this turn's frames a destroy can
    // still discard (tools/probe-zero-write.js): a non-empty body written with the response
    // already open was submitted to nghttp2, while an empty write that STARTED the response
    // leaves the writes that follow it queued in the Duplex. The destroy-side purge reads
    // both bits; the empty-start bit is only for the turn it happened in.
    this._submittedBody = false;
    this._emptyStart = false;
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
    this._pendingTrailers = null; // trailer map waiting behind a queued body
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
    // node's Duplex writable state: a per-stream object whose highWaterMark the
    // application sets through `res.stream._writableState`. A lightweight view
    // keeps the knob and its length/needDrain bits without paying for a Writable
    // (DIVERGENCES.md entry 20). The public `writableState` points at the same
    // object, so res.writableHighWaterMark sees the assignment too.
    this._writableState = {
      highWaterMark: WRITABLE_HWM,
      objectMode: false,
      length: 0,
      needDrain: false,
      ended: false,
      tickScheduled: false,
      errorEmitted: false
    };
    this.writableState = this._writableState;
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
    // Reserved here, as node reserves kProxySocket in its stream constructor, so
    // the compat layer's first `.socket` read fills a slot instead of adding one
    // to an already-live object. Only filled when the application reads it.
    this[kCompatSocket] = null;
    // Opt-in borrowed-buffer contract for inbound DATA. Inherits the session's
    // slab at creation; the 'stream' handler may set it synchronously before
    // the first DATA. true = the chunk is a view of the server's shared slab
    // and is valid only until the read callback returns (the next read on ANY
    // connection overwrites it); false = copied with allocUnsafeSlow before
    // delivery. With no slab installed, setting this alone has no effect.
    this.borrowBuffers = session._ephemeralBuffers !== null;
    // node's Http2Stream[kInit](id, handle) emits 'ready' as the id is assigned,
    // inside the constructor on the server side (core.js:2186-2200). No listener
    // can see it there -- the 'stream' delivery is a nextTick later -- but the
    // event belongs to the stream's construction, not to respond() or to a write.
    this.emit('ready');
  }

  get destroyed() {
    // A peer RST keeps node's public bit low until 'close' (see peerRstEndCloseNT).
    return this._rstPublicDestroyed === true ? false : this._destroyed;
  }
  // node's stream exposes these as writable fields (Duplex's data properties;
  // `destroyed` writes _destroyed). The compat socket proxy forwards an
  // assignment to them. Prototype-only accessors keep the per-request shape
  // unchanged; the override fields exist only after an assignment.
  set destroyed(value) {
    this._destroyed = value;
    if (value) {
      this._rstPublicDestroyed = false;
    }
  }

  get closed() {
    // node's STREAM_FLAGS_CLOSED (core.js:2458) -- set by close() at entry, so the
    // second-call guard holds even while the teardown waits on 'finish'; the state
    // check keeps the machinery paths (peer RST, destroy) answering as they did.
    return this._closedFlag === true || this._state.state === ST_CLOSED;
  }

  get state() {
    return this._destroyed ? {} : this._state;
  }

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

  get readable() {
    if (this._readableOverridden === true) {
      return this._readableOverride;
    }
    return !this._destroyed && this._errorEmitted !== true && this._eofEmitted !== true;
  }
  set readable(value) {
    this._readableOverridden = true;
    this._readableOverride = value;
  }

  get readableEnded() {
    return this._eofEmitted === true;
  }

  get readableAborted() {
    return (this._destroyed || this._streamErrored !== undefined) &&
      this._eofEmitted !== true;
  }

  get readableEncoding() {
    return this._encoding === undefined ? null : this._encoding;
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

  get writable() {
    if (this._writableOverridden === true) {
      return this._writableOverride;
    }
    return !this._destroyed && !this._ending && this._streamErrored === undefined;
  }
  set writable(value) {
    this._writableOverridden = true;
    this._writableOverride = value;
  }

  get writableEnded() {
    return this._ending || (this._destroyed && this._streamErrored === undefined);
  }

  get writableHighWaterMark() {
    return this._writableState.highWaterMark;
  }

  get writableLength() {
    let n = this._writableState.length;
    const queued = this._queued;
    if (queued !== null) {
      for (let i = 0; i < queued.length; i++) {
        n += queued[i].length;
      }
    }
    return n;
  }

  get writableBuffer() {
    return this._queued === null ? [] : this._queued.slice();
  }

  get writableNeedDrain() {
    return (this._writableState.needDrain || this._needDrain === true) &&
      !this._destroyed && !this._ending;
  }

  get errored() {
    return this._streamErrored === undefined ? null : this._streamErrored;
  }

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
    const opts = options || NO_OPTIONS;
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
    // A refused PUSH_PROMISE closed the promised stream at submit time: node never
    // submits its response block, so sending it here would put HEADERS on a stream
    // the peer never opened (GOAWAY(PROTOCOL_ERROR) there). Keep parsing the block so
    // sentHeaders still reports this response, but do not encode or write it: a live
    // node probe measured the parent's next HEADERS byte-identical to a session that
    // never built the discarded block, so our encoder must not advance either, and
    // sendHeadersAt() writes straight into the session's stage where it cannot be
    // called and then discarded.
    const dateOpts = sendDate ? SEND_DATE_OPTIONS : NO_SEND_DATE_OPTIONS;
    // node's respond() ends the writable for three statuses that cannot carry a
    // payload (internal/http2/core.js: `statusCode === NO_CONTENT || RESET_CONTENT
    // || NOT_MODIFIED -> this.end()`), so their HEADERS carry END_STREAM even when
    // the application never called end(). Measured on a live v26.14.0 server:
    // respond({':status':204|205|304}) puts HEADERS/ES/EH on the wire and closes
    // the stream; the same applies to a 304 started from a cancelled statCheck.
    // Prepare once so the status is known before the block is framed, then hand
    // the plan to the session -- a second prepare would read the caller's getters
    // and encode the block again.
    const prep = hdr.prepare(headers, dateOpts, this.session);
    const status = hdr.sent.status;
    const empty = opts.endStream === true || head || this._endQueued ||
      status === 204 || status === 205 || status === 304;
    let refused = this._blockRefused;
    if (!refused) {
      refused = this.session.sendHeadersAt(this.id, headers, dateOpts, empty, prep);
    }
    // Read the encoder's result slots before anything else can build a block: they are
    // what `sentHeaders` reports, so they have to be this response's, not a later one's.
    this._sentSrc = headers;
    this._sentStatus = status;
    this._sentDate = hdr.sent.date;
    // node copies an object header map into kSentHeaders inside respond()
    // (internal/http2/core.js:2666-2671), so a later write to the caller's map
    // is not visible there. Take the same snapshot for the only mutable form.
    // Arrays and frozen maps keep the getter-time view: node folds arrays when
    // the getter runs (core.js:2228-2256) and a frozen map cannot change; no
    // copy is needed for either. The option keeps h2lean's old lazy path.
    if (!this.session._lazySentHeaders &&
        !Array.isArray(headers) && !Object.isFrozen(headers)) {
      this._sentView = hdr.responseView(headers, this._sentStatus, this._sentDate);
    }
    this.headersSent = true;
    this.pending = false;
    this._waitForTrailers = !!opts.waitForTrailers;
    // node does not infer END_STREAM from the request having ended: the local
    // side only closes when the application says so -- except for the shapes
    // above, where node's own end() has already run or runs inside respond().
    if (this._blockRefused || refused) {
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
      this._writableState.ended = true;
      this._endLocalSide();
    }
    return this;
  }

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

  _processRespondWithFD(fd, prepared, offset, length, sendDate) {
    this.headersSent = true;
    this.pending = false;
    this._ending = true;
    this._writableState.ended = true;
    let prep;
    try {
      // prepare() reads the map here, inside the descriptor's error handling, and
      // _writeBlockAt writes the octets straight into the session's staging buffer.
      prep = hdr.prepare(prepared, { sendDate }, this.session);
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
    if (this._blockRefused ||
        this.session._writeBlockAt(this.id, prepared, { sendDate }, HEADERS,
          false, undefined, true, prep)) {
      this._blockRefused = true;
      // node has already called self.end() by this point (processRespondWithFD ends
      // the writable before the wire write), so the half-close happens even here.
      this._endLocalSide();
      return;
    }
    this._startFilePipe(fd, offset, length);
  }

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
    this._touchStreamTimer();
    // The response starts itself if the application never called respond(). Node does this on
    // the first WRITE of a server stream, not on the first end(): measured, `write('x')` alone
    // puts HEADERS{:status 200} on the wire ahead of the DATA. Doing it here as well is what
    // keeps DATA from arriving on a stream that has no response headers yet -- a peer that sees
    // DATA first has nothing to attach it to, and nghttp2 answers that with a stream error.
    // The started response may itself end the writable (a HEAD request, see respond()),
    // so the after-end check below runs after this, not before.
    const wasUnstarted = !this.headersSent;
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
    if (wasUnstarted && buf.length === 0) {
      this._emptyStart = true;
      this._tick(() => {
        this._emptyStart = false;
      });
    } else if (buf.length !== 0 && !this._emptyStart) {
      this._submittedBody = true;
    }
    const canContinue = this.session.sendData(this, buf, false);
    // node's writeOrBuffer verdict is `length < highWaterMark || length === 0`,
    // where length is what the application handed over this turn; the credit
    // stall is a second reason to say false on h2lean's flow-controlled path.
    const ws = this._writableState;
    ws.length += buf.length;
    if (!ws.tickScheduled) {
      ws.tickScheduled = true;
      this._tick(resetWritableLength, this);
    }
    ws.needDrain = !canContinue ||
      (ws.length !== 0 && ws.length >= ws.highWaterMark);
    this._needDrain = ws.needDrain;
    if (cb) {
      this._tick(cb);
    }
    return !ws.needDrain;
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
    this._writableState.ended = true;
    if (chunk == null && !this.headersSent && !this._closing) {
      // node's _final reaches shutdownWritable on a stream that never wrote a body,
      // and no HEADERS or DATA was ever submitted to nghttp2: nothing goes on the wire,
      // headersSent stays false, and the writable side simply finishes while the stream
      // is let go with the connection (measured v26.14.0, tools/probe-end-empty.js).
      // A body of any length -- including '' and an empty Buffer -- takes write() and
      // does start the response, so only a bodyless end() belongs here.
      this._scheduleFinish();
      if (cb) {
        this._tick(cb);
      }
      return this;
    }
    if (!this.headersSent && !this._closing) {
      // A body takes the auto-respond of write() above; a bodyless end() returned earlier.
      // close() ends the writable side too, but node's closeStream does not start a
      // response there, so the flag close() sets at entry keeps this answer out of the
      // teardown.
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
    if (this._closing && !this.headersSent) {
      // A stream close ends the writable side of an unresponded stream without
      // staging anything: node's shutdownWritable has no HEADERS and no DATA to
      // submit there, and a DATA/ES on an unopened stream is a protocol error
      // for the peer. The RST_STREAM close() submits is the only wire work;
      // close()'s _destroy records the local half after this returns. The
      // writable 'finish' is still owed before that teardown, as on node.
      this._scheduleFinish();
      if (cb) {
        this._tick(cb);
      }
      return this;
    }
    const buf = chunk == null ? EMPTY : (typeof chunk === 'string'
      ? Buffer.from(chunk, encoding || 'utf8') : chunk);
    if (buf.length !== 0 && !this._emptyStart) {
      this._submittedBody = true;
    }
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

  endWithStagedEnd() {
    // end() sets _ending before anything is sent, and the peer-reset 'aborted' rule
    // reads it -- the fast path must carry the same state (test/compat.test.js).
    this._ending = true;
    this._writableState.ended = true;
    // node's compat end() also submits an empty DATA before the trailer END.
    // Without padding that zero-payload frame is invisible; with padding its
    // pad-length octet reaches the peer ahead of the END_STREAM frame.
    if (this.session._padding !== frames.PADDING_NONE) {
      this.session._frame(frames.DATA, 0, this.id, null);
    }
    this.session._frame(frames.DATA, frames.F_END_STREAM, this.id, null);
    this._esStaged = true;
    this._endLocalSide();
  }

  _recallStagedEnd() {
    if (this.session._cutStagedES(this.id)) {
      this._esStaged = false;
      this._waitForTrailers = true;
    }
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
    // An empty trailer map is skipped, not run through the encoder: nothing in it can
    // fail validation (no name to check, no single-value rule to trip) and it encodes to
    // zero octets, while prepare() still allocates the parse key list, the
    // strict-singles scratch and the parse result -- and every compat response ends with
    // an empty trailer map, because the (req,res) layer always answers 'wantTrailers'
    // with what it recorded: nothing at all when the application added none (item 44).
    let empty = true;
    for (const key in trailers) {
      if (Object.prototype.hasOwnProperty.call(trailers, key)) {
        empty = false;
        break;
      }
    }
    // node records a null-prototype copy, not the caller's map (`ObjectAssign({
    // __proto__: null }, headers)`, internal/http2/core.js sendTrailers -- the shared
    // base method, so the client stream records the same shape). Reading the getters
    // here once also fixes the values for a body that is still queued: the block is
    // encoded when that body drains, and prepare()/writePrepared() write straight into
    // the session's stage from parsed values, so a reentrant getter cannot rewrite it.
    // The copy is skipped for the compat layer's own empty map: on a quiet CPU the
    // whole call measures 54.6 ns/op through Object.assign and 20.4 ns/op through a
    // fresh literal, standalone 51.7 against 17.9 (OPTIMIZATION.md item 81). The result
    // still has to be fresh and mutable: measured against a live node server,
    // sentTrailers is a distinct, extensible object on every call, so a shared frozen
    // empty would change what the application can observe. The identity check keeps the
    // public entry point on Object.assign, including its copy of own enumerable symbol
    // keys; the compat map cannot acquire one through setTrailer()/addTrailers(), which
    // take string names only.
    const compatMap = this._response !== undefined && trailers === this._response._trailers;
    this.sentTrailers = empty && compatMap ? { __proto__: null }
      : Object.assign({ __proto__: null }, trailers);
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
    if (this._queued !== null) {
      // The body is still waiting for credit or for the socket, and this block has to
      // follow it: END_STREAM rides on the trailers, so a HEADERS sent now would outrun
      // DATA that has not gone out. Stash the fixed copy; the session encodes it when
      // the queue drains. A zero-length stash is the empty-map marker above.
      this._pendingTrailers = empty ? EMPTY : this.sentTrailers;
      return this;
    }
    if (empty) {
      // node's compat end() submits an empty DATA before the trailers arrive.
      // Without padding that zero-payload frame is invisible on the wire; with
      // padding it carries a pad-length octet, so it goes out here ahead of the
      // END_STREAM frame (measured: f=8 then f=9 on a live node 26 server).
      if (this.session._padding !== frames.PADDING_NONE) {
        this.session._frame(frames.DATA, 0, this.id, null);
      }
      // sendData() frames the zero-length DATA and ends the local half with it.
      this.session.sendData(this, EMPTY, true);
      return this;
    }
    if (this.session.sendHeadersAt(this.id, this.sentTrailers, { trailer: true }, true)) {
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
    // The end() below still ends the writable side, but its h2lean-only auto-respond
    // is suppressed through _closing: respond() refuses a closed stream, so the
    // marker cannot be deferred past that call the way it used to be.
    this._closedFlag = true;
    this.rstCode = code;
    const ending = this._ending;
    if (!ending) {
      this.aborted = true;
      this.emit('aborted');
      this._closing = true;
      this.end();
      this._closing = false;
    }
    if (ending && this._writableFinished !== true && code === NO_ERROR) {
      // node's closeStream defers this RST to 'finish' (core.js:2106-2141), but
      // its _destroy submits it when destroy wins the race (core.js:2596-2602):
      // the writable never finishes, so nghttp2 would keep an open stream with
      // no data provider. Measured 5/5 rounds on each of v22.24.0, v24.24.0 and
      // v26.15.0: a 1 MB body behind a 16384 window, close(); destroy() gives
      // four DATA frames followed by RST_STREAM(NO_ERROR). _destroy below owes
      // that reset; the 'finish' listener is the other route to it.
      this._rstDeferred = true;
      this.once('finish', () => {
        this._rstDeferred = false;
        this._destroy(code, true);
      });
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

  additionalHeaders(headers) {
    // node: `if (this.destroyed || this.closed) throw new ERR_HTTP2_INVALID_STREAM()`
    // (internal/http2/core.js additionalHeaders()).
    if (this._destroyed || this.closed) {
      throw errorOf('ERR_HTTP2_INVALID_STREAM', 'The stream has been destroyed');
    }
    // node checks headersSent immediately after the liveness rule
    // (internal/http2/core.js:3260, v26.12.1): a call after respond() throws
    // ERR_HTTP2_HEADERS_AFTER_RESPOND before validation or framing, so no extra
    // HEADERS reaches the peer (message from internal/errors.js:1271).
    if (this.headersSent) {
      throw errorOf('ERR_HTTP2_HEADERS_AFTER_RESPOND',
        'Cannot specify additional headers after response initiated');
    }
    // `{ info: true }` is node's separate rule for these blocks: :status must be 100..199
    // (101 has its own error), there is no default status and no generated date.
    // prepare() performs that validation before the copy is made, and the plan it
    // returns lets _writeBlockAt write the octets straight into the session's stage
    // without a scratch view or a second walk over getters.
    const prep = hdr.prepare(headers, { info: true }, this.session);
    // node stores a null-proto copy of each informational block, created at the
    // first call (internal/http2/core.js:3265, 3285) -- the caller's object is
    // not retained, and the array does not exist before the first call.
    const copy = Object.assign({ __proto__: null }, headers);
    if (this.sentInfoHeaders === undefined) {
      this.sentInfoHeaders = [copy];
    } else {
      this.sentInfoHeaders.push(copy);
    }
    this.session._writeBlockAt(this.id, copy, { info: true }, HEADERS, false,
      undefined, true, prep);
    // node's additionalHeaders() has no return statement (core.js:3260+).
  }

  priority() {
    // RFC 9218 deprecates the priority scheme; node still accepts the call but
    // refuses a destroyed stream (internal/http2/core.js:2617) and returns
    // undefined -- the shared prototype method has no return statement. The
    // DEP0194 warning is attached below the class, byte-identical to node's
    // (typo included).
    if (this._destroyed) {
      throw errorOf('ERR_HTTP2_INVALID_STREAM', 'The stream has been destroyed');
    }
  }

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

  pushStream(headers, options, callback) {
    if (!this.pushAllowed) {
      throw errorOf('ERR_HTTP2_PUSH_DISABLED', 'HTTP/2 client has disabled push streams');
    }
    if ((this.id & 1) === 0) {
      throw errorOf('ERR_HTTP2_NESTED_PUSH', 'A push stream cannot initiate another push stream.');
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
    // sendPushPromise prepares the request-shaped block itself and writes its
    // promised-id prefix plus the HPACK octets straight into the session's stage.
    const refused = this.session.sendPushPromise(this.id, promisedId, h);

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
      // node's end() also flipped _writableState.ending here, which is what
      // `push.writableEnded` reads inside the callback before respond() runs.
      stream._endQueued = true;
      stream._ending = true;
      stream._writableState.ended = true;
    }
    this._tick(() => callback(null, stream, h, 0));
  }

  setTimeout(ms, cb) {
    // node's setStreamTimeout returns untouched on a destroyed stream, records
    // the raw delay, replaces an armed handle and registers the callback as a
    // once('timeout') listener. Validation is shared with the base class.
    if (this._destroyed) {
      return this;
    }
    this.timeout = ms;
    ms = validateTimeout(ms, cb);
    if (this._streamIdleTimer !== null) {
      idleClearTimeout(this._streamIdleTimer);
      this._streamIdleTimer = null;
    }
    if (ms === 0) {
      if (cb !== undefined) {
        this.removeListener('timeout', cb);
      }
      return this;
    }
    if (cb !== undefined) {
      this.once('timeout', cb);
    }
    this._streamIdleTimer = armStreamTimer(this, ms);
    // node's setStreamTimeout calls session[kUpdateTimer](): arming a stream
    // timer refreshes the session's idle deadline as well.
    if (this.session !== undefined) {
      this.session._touchIdleTimer();
    }
    return this;
  }

  _touchStreamTimer() {
    if (this._streamIdleTimer !== null) {
      this._streamIdleTimer.refresh();
    }
  }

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

  _canPushMore() {
    if (this._eofSeen === true) {
      return false;
    }
    const n = this.readableLength;
    return n < READABLE_HWM || n === 0;
  }

  setEncoding(enc) {
    const decoder = this._setEncoding(enc);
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
        // 'wantTrailers'/deferredAutoCloseNT's setImmediate is what node pins.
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

  _maybeAutoClose() {
    if (this._destroyed || !this.headersSent || this._waitForTrailers ||
        this._autoCloseScheduled === true) {
      return;
    }
    // node's own deferral: the RST goes out a turn after the response, and the
    // stream's 'close' with it. The read state is re-checked in that turn, not
    // here -- see deferredAutoCloseNT above for the measured 100 MB shape.
    this._autoCloseScheduled = true;
    this._immediate(deferredAutoCloseNT, this);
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
    if (this._streamIdleTimer !== null) {
      idleClearTimeout(this._streamIdleTimer);
      this._streamIdleTimer = null;
      this.removeAllListeners('timeout');
    }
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

  // `noSynthesize` is the inbound-refusal case: that caller emits its own specific
  // error, so _destroy must not add node's code-derived one on top of it.
  _destroy(code, sendRst, err, noSynthesize, peerRst) {
    if (this._destroyed) {
      return;
    }
    if (this._streamIdleTimer !== null) {
      idleClearTimeout(this._streamIdleTimer);
      this._streamIdleTimer = null;
    }
    this.removeAllListeners('timeout');
    // node's Http2Stream._destroy (core.js:2543-2547) turns a non-clean RST code with
    // no explicit error into ERR_HTTP2_STREAM_ERROR; NO_ERROR and CANCEL stay silent.
    if (err == null && !noSynthesize &&
        !(this.session !== undefined && this.session._silentStreamDestroy)) {
      err = streamErrorOf(code);
    }
    // A clean reset before END_STREAM, with no body parked on credit, is the one
    // shape whose teardown node runs through both halves of its Duplex. See
    // peerRstEndCloseNT above for the measured event order.
    const cleanPeerRst = peerRst === true && code === NO_ERROR && err == null &&
      this._queued === null;
    if (this._finishFuse && !cleanPeerRst) {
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
    if (sendRst && !this._submittedBody && code !== frames.CANCEL) {
      // node submits the HEADERS to nghttp2 but discards them when the stream is
      // torn down in the same turn, so the peer sees RST_STREAM alone
      // (tools/probe-zero-write.js: write(''), respond(), respond()+end(),
      // respond()+close()). The frames here are staged the moment respond()/write()
      // runs and the batch would otherwise leave at the end of the read, so carve
      // them out before this destroy queues its reset. A body node had already
      // submitted is kept -- see _submittedBody -- and so is the answer to a
      // CANCEL close: node sends HEADERS plus the empty DATA ahead of RST(8)
      // (measured with a raw peer), unlike close(0) and close(1), which discard.
      // Only outbound bytes move: the _endPending replay and the close order below
      // are untouched.
      this.session._purgeQueued(new Set([this.id]));
    }
    // node's _destroy (internal/http2/core.js:2594-2603) has two routes to a
    // reset: closeStream's immediate submit, and the deferred one when close()
    // was still waiting on 'finish' -- destroy() submits it there instead of
    // dropping it (flags cleared, handle.rstStream(code)). Measured 5/5 rounds
    // on v22.24.0, v24.24.0 and v26.15.0 with a queued 1 MB body.
    if (this._rstDeferred) {
      this._rstDeferred = false;
    }
    if (sendRst && this.session._open) {
      this.session.sendRst(this.id, code);
    }
    this._pending = null;
    this.session._dropStream(this, true);
    // The event is emitted synchronously -- before the 'end' that an already-queued
    // tick would otherwise deliver first. Marking the remote half closed keeps a
    // late END_STREAM from emitting 'end' after 'close'.
    this._state.remoteClose = 1;
    if (cleanPeerRst) {
      // node's public destroyed bit stays low through 'aborted', 'finish' and
      // 'end'; the helper below releases it just before 'close'.
      this._rstPublicDestroyed = true;
    }
    if (responseOpen) {
      this.aborted = true;
      this.emit('aborted');
    }
    if (cleanPeerRst) {
      // The finish that the writable shutdown had fused into a close tick now
      // rides here, ahead of the readable EOF and the close, in that order.
      this._endPending = false;
      this._tick(peerRstEndCloseNT, this);
      return;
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

  _readerFlow(name) {
    if (name === 'data') {
      if (this._flowing !== false) {
        this._flowing = true;
      }
    } else if (this._eofEmitted !== true) {
      this._flowing = false;
    }
  }

  _isConsuming() {
    if (this._consumeState === 2) {
      return false;
    } // the reader asked us to stop
    return this._consumeState === 1 ||
           (this._flowing !== false && this.listenerCount('data') > 0);
  }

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
    this._touchStreamTimer();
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
      // A flowing reader also gets a borrowed view when the slab is installed.
      // A stream that opted out takes its own copy before delivery, so the
      // chunk stays valid after this callback returns.
      if (this.session._ephemeralBuffers !== null && this.borrowBuffers === false) {
        const owned = Buffer.allocUnsafeSlow(buf.length);
        buf.copy(owned);
        this.emit('data', owned);
      } else {
        this.emit('data', buf);
      }
      return;
    }
    // the chunk is either a view of a socket read or a buffer built for this frame
    // alone; both outlive the tick, so it can simply be queued. A consuming reader
    // with a queue still standing lands here too: resume()'s delivery is scheduled,
    // not synchronous (node's resume_ tick), and arriving bytes must not overtake
    // the buffered ones.
    // With the slab installed, a queued chunk would be overwritten by the next
    // read. A stream that opted out of borrowing takes an owned copy here;
    // allocUnsafeSlow, not allocUnsafe, whose pooled backing store could be
    // recycled while the application still holds the chunk. At the default
    // (no slab) nothing is copied and node's stable buffers are handed on.
    if (this.session._ephemeralBuffers !== null && this.borrowBuffers === false) {
      const owned = Buffer.allocUnsafeSlow(buf.length);
      buf.copy(owned);
      buf = owned;
    }
    if (this._pending === null) {
      this._pending = [];
    }
    this._pending.push(buf);
    // readable-mode arrival: the pull consumer learns about it through
    // 'readable', not through the bytes (node's needReadable/emitReadable).
    this._scheduleReadable();
  }

  _abortError() {
    return abortError();
  }

  _createIterator(options) {
    return createStreamIterator(this, options);
  }
}

// node wraps the whole method in util.deprecate, so the warning fires once per
// process with this exact message -- typo included, byte-identical to
// internal/http2/core.js:2620 (DEP0194).
Http2Stream.prototype.priority = deprecate(
  Http2Stream.prototype.priority,
  'http2Stream.priority is longer supported after priority signalling was deprecated in RFC 9113',
  'DEP0194');

module.exports = { Http2ServerStream: Http2Stream };

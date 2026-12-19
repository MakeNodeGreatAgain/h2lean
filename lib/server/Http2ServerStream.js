// Http2ServerStream: the stream a server request handler is handed.
//
// Implements the contract parts that can be honoured; omits the rest:
//   * extends the shared `Http2Stream` base on `stream.Stream`, not Duplex and not a bare
//     EventEmitter; node's Http2Stream extends Duplex (internal/http2/core.js:2128). Duplex
//     surface as methods/getters over the hand-rolled core: #41 in OPTIMIZATION.md. pipe() is
//     node's Readable.prototype.pipe reimplemented, not Stream.prototype.pipe (tracked
//     destinations, unpipe(), destroy-time EOF ends and unpipes the dest --
//     test/pipe-parity.test.js); read()/push()/setEncoding() mirror node's pull surface
//     member-by-member (test/duplex-surface.test.js); [Symbol.asyncIterator], iterator(),
//     operator helpers and compose() ported from node v26's createAsyncIterator, operators.js
//     and compose.js; web streams refused by compose() where node composes them; writev()
//     absent -- node throws TypeError here. cork()/uncork(), writableCorked and
//     writableHighWaterMark: counting stub. node's Writable cork buffers write()/end() and
//     defers DATA until corked reaches 0 (v26.12.1: corked write('AAA') leaves writableLength
//     3, no peer bytes until the second uncork); h2lean writes straight through, its per-read
//     socket batch coalescing a synchronous burst -- only cross-tick deferral differs.
//     KNOWN DIVERGENCE, test/cork-parity.test.js.
//   * read side releases flow-control credit as the application takes the bytes. No reader:
//     the peer's window stays shut, so an unread body costs the sender, not our heap; data
//     before any listener is buffered and replayed in order, late listeners lose nothing.
//     pause()/resume()/isPaused() ride that mechanism; no partial credit accounting -- the
//     side either is read or it isn't.
//   * a delivered chunk stays readable while the application holds it: a view of the
//     socket-read buffer or the private buffer for a frame that straddled two reads. Neither
//     is ever recycled underneath the application; queuing an unread chunk is safe, the
//     receive path performs no copy.
//   * write()/end() respect both send windows, returning false when a window is exhausted.
//     A body above the reference threshold is queued as a view of the caller's buffer and
//     copied nowhere, so the caller must not write into it before the bytes have gone out --
//     the same promise node:http2 makes.
//   * unstarted response starts on the first write(): HEADERS{:status 200} before DATA.
//     end() with no body says nothing on the wire, leaves headersSent false on both stacks;
//     the writable finishes and the stream goes with the connection. Zero octets still count
//     as a write and start the response (tools/probe-end-empty.js).
//   * started then destroyed in the same turn: node submits HEADERS to nghttp2, nothing
//     sends them before destroy, teardown discards, peer sees only RST_STREAM. respond()
//     frames into the staging buffer immediately; _destroy() carves that stream's frames out
//     before its reset (the refuse path's purge). A body node already submitted (non-empty
//     write with the response open) is kept. Trigger is the turn, not the empty write: that
//     write flushes the same turn on both stacks, a destroy a setImmediate later agrees,
//     headersSent and rstCode agree. tools/probe-zero-write.js, test/response-start.test.js;
//     respond()+end('body') keeps the END_STREAM node loses, pinned there.
//   * outbound block over maxSendHeaderBlockLength refused like nghttp2: 'frameError' on the
//     stream, deferred close carrying FRAME_SIZE_ERROR, session close behind it -- not a throw
//     out of the send call. With no reader on the request half, node's unread-request
//     auto-close reaches the stream first (rstCode 0 vs h2lean 6): same pair, opposite orders
//     -- node's writable 'finish' before the frame pump refuses, h2lean's half-close after
//     (test/upstream/exceeds-server-trailer-size.test.js).
//   * respondWithFD()/respondWithFile(): file body straight from the descriptor. HEADERS
//     framed in the call (headersSent true on return), then chunked read/pump through
//     write()/end() with normal backpressure, node's StreamPipe shape. statCheck (3-arg FD,
//     2-arg file) may rewrite 'content-length' in the prepared copy and may cancel by false;
//     FD cancel leaves the descriptor open (caller owns it), file path closes it. Non-regular
//     files refuse seek options, directories refuse outright (ERR_HTTP2_SEND_FILE /
//     ERR_HTTP2_SEND_FILE_NOSEEK), as node's doSendFileFD. Read/async errors destroy with
//     ERR_HTTP2_STREAM_ERROR(NGHTTP2_INTERNAL_ERROR), not throw out of the call, matching
//     node's buildNgHeaderString/processRespondWithFD teardown: a bad field name leaves
//     headersSent true (node sets HEADERS_SENT before validating) and takes the destroy path.
//     Array-form headers pass through hdr.prepare() as-is, not node's for..in over indices
//     (field names '0', '1', ...); the content-length statCheck injects only object-form.
//   * 'finish' and writableFinished: 'finish' on a nextTick once the writable half ended with
//     every octet accepted (no queued DATA), before any wantTrailers/close tick, never for a
//     stream destroyed before completion -- node's Writable semantics (v26.12.1: clean
//     respondWithFD -- finish after the pump, close with writableFinished true; abort after
//     respondWithFD -- only close, writableFinished false).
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
const { Http2Stream: BaseHttp2Stream, EMPTY, kCompatSocket, READABLE_HWM, WRITABLE_HWM, emitCloseNT, emitErrorCloseNT, emitErrorOnlyNT, emitEndNT, wantTrailersNT, finishNT, emitEndCloseNT, emitCloseDeliveredNT, noopClose, FILE_CHUNK, isFileHandle, argTypeError, fdOptions, prepareResponseHeadersObject, errorOf, validateRstCode, abortError, validateObjectArg, validateSignalArg, validateTimeout, streamErrorOf, createStreamIterator, writableChunk } = require('../Http2Stream');

// Bags passed into the header path are read-only there: hdr.prepare() and
// session.sendHeadersAt()/_writeBlockAt() only read sendDate, nothing stores the bag. Sharing
// removes one object per cache-hit response: #82 in OPTIMIZATION.md.
const NO_OPTIONS = Object.freeze({});
const SEND_DATE_OPTIONS = Object.freeze({ sendDate: true });
const NO_SEND_DATE_OPTIONS = Object.freeze({ sendDate: false });

// node's Writable.afterWrite: one deferred pass per burst resets buffered length to zero and emits
// 'drain' only when needDrain was set and the writable can go on. A queued body has its own credit
// drain in session._release(); the two never fire twice per stall.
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

// node's per-stream idle timer (setStreamTimeout in internal/stream_base_commons.js) emits on the
// STREAM, not its session; the session timer is a separate handle. A paused body can produce both
// at one deadline (v26.14.0: both 300 ms timers fired 6 ms after the reader paused).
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
  // A body parked on credit is a write in progress: node's callTimeout refreshes for that whole
  // turn (core.js:2628-2649). The session timer still watches connection silence, so a stalled
  // stream is never immortal.
  if (stream._queued !== null) {
    stream._streamIdleTimer = armStreamTimer(stream, stream.timeout);
    return;
  }
  stream.emit('timeout');
}

// Auto-close checked when the deferred turn runs, not at writable end (node's
// Http2Stream[kMaybeDestroy] decides there): DATA in the answer's read batch can start a reader
// before the setImmediate; a begun reader keeps the request half until peer END_STREAM or reset.
// v26.14.0, 100 MB unread POST: node delivered all before 'end', no RST_STREAM; the eager check
// ended h2lean after 65535 octets and reset it. The still-unread shape keeps node's close.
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

// Peer RST_STREAM(NO_ERROR) before END_STREAM: node's closeStream() emits 'aborted', ends the
// writable, pushes the readable EOF, so 'finish' then 'end' precede 'close'; public destroyed bit
// stays false until that close (v26.14.0, response started, no queued body). Internal bit already
// set, so public getter held back on this one path, released here.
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
    // The session's one tick route: node's queue or the batched pump of lib/fast-tick.js.
    this._tick = session._tick;
    // The session's one immediate route: node's setImmediate or the batched pump of
    // lib/fast-immediate.js; the deferred auto-close goes through it.
    this._immediate = session._immediate;
    // A stream's own setTimeout handle, independent of the session's. Both are armed by the
    // application explicitly (server.timeout arms only the latter).
    this._streamIdleTimer = null;
    this.rstCode = 0;
    this._closedFlag = false;
    // What respond() put on the wire, for the `sentHeaders` getter below: the caller's map plus the
    // two values the encoder resolved. node keeps the same three pieces (kRawHeaders /
    // kSentHeaders, internal/http2/core.js:2225).
    this._sentSrc = undefined;
    this._sentStatus = 0;
    this._sentDate = undefined;
    this._sentView = undefined;
    // sentInfoHeaders stays unset until the first informational block: node's kInfoHeaders is
    // created by the first additionalHeaders() call (internal/http2/core.js:3285), and the getter
    // reads undefined before it.
    this.sentTrailers = undefined;
    // Inbound request, scanned off the field list in one pass by the session's accept path
    // (lib/server/Http2ServerSession.js): :method for HEAD/compat CONNECT, :path for req.url,
    // stable list the compat request object builds at first read (#49 in OPTIMIZATION.md).
    // _reqFields null without compat server or raw-list request; _requestHeaders unset until object
    // exists.
    this._reqFields = null;
    this._reqMethod = undefined;
    this._reqPath = undefined;
    this._reqSensitive = undefined;
    this.headersSent = false;
    this.pending = true;
    this.aborted = false;
    this.endAfterHeaders = false;
    // node v26.15.0 reports true on both server and client Http2Stream objects (live probe).
    // Hand-rolled surface only in this stage: the writable half already waits for both sides.
    this.allowHalfOpen = true;
    // initialWindowSize at stream open: 65535 (C++ default) until our SETTINGS is acked, then the
    // advertised value (v26.12.1, size 18: HEADERS before ACK 65535, after 18). Birth window
    // survives later SETTINGS changes; credit math uses it.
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
    this._heldLen = 0; // octets in _queued, for the CVE-2019-9511 small-tail wake
    this._pending = null; // inbound chunks nobody has read yet
    this._pipes = null; // destinations of pipe(), node's state.pipes
    this._awaitDrain = null; // ...a dest whose false write still parks the flow
    this._endPending = false; // END_STREAM arrived with no reader
    this._consumeState = 0; // 0 no reader, 1 delivering, 2 reader is full
    this._endQueued = false;
    // node's Writable/nghttp2 hand-off decides which frames a destroy can still discard
    // (tools/probe-zero-write.js): non-empty body written with response open was submitted; an
    // empty write that STARTED the response leaves later writes queued in the Duplex. Purge reads
    // both bits; the empty-start bit is for that turn only.
    this._submittedBody = false;
    this._emptyStart = false;
    this._corked = 0; // Writable cork count -- a stub, not a write buffer (see cork()/uncork())
    this._gracefulClose = false; // both halves closed on their own terms (_closeNow)
    // node's closed/destroyed flips only when nghttp2 closed the stream -- a local end() when the
    // send loop carried END_STREAM out, a tick after the call. h2lean flips inside the call
    // (_closeNow), so the flag marks the node-equivalent moment: graceful close's event delivery;
    // pushAllowed keeps that same-turn window open.
    this._closeDelivered = false;
    this._waitForTrailers = false;
    // node's `state.trailersReady` (internal/http2/core.js onStreamTrailers): permission to call
    // sendTrailers(), granted by 'wantTrailers', NOT by waitForTrailers. The two are separate --
    // calling after respond({waitForTrailers:true}) but before that callback throws
    // ERR_HTTP2_TRAILERS_NOT_READY, measured live.
    this._trailersReady = false;
    // set by endWithStagedEnd(): END_STREAM octets are already in the outbound batch, so
    // sendTrailers() closes without staging a second one; addTrailers() after end() recalls it.
    this._esStaged = false;
    this._pendingTrailers = null; // trailer map waiting behind a queued body
    // Refused outbound HEADERS (session._refuseBlock): no response HEADERS means no DATA may
    // follow, no END_STREAM means no graceful close; an informational block sets neither. A refused
    // PUSH_PROMISE sets it on the promised stream at construction, before the callback: nghttp2
    // already closed it, so respond()/end() submit into nothing (session._refusePush).
    this._blockRefused = false;
    this._destroyed = false;
    // Compat handler for this stream's events, or null for the stream API. See emit().
    this._compatDispatch = null;
    // node's `_writableState.ending`: writable told to end, whether or not last octet accepted;
    // decides 'aborted' in closeStream (`if (!ending) emit('aborted')`). File paths set it EARLY --
    // processRespondWithFD calls self.end() before the pump -- so a respondWithFD interrupted by
    // destroy reports no 'aborted' (only 'close', writableFinished false, measured).
    // _state.localClose stays 0 until the pump reaches EOF.
    this._ending = false;
    // node's Duplex writable state: per-stream object whose highWaterMark the application sets
    // through `res.stream._writableState`. Lightweight view keeps knob and length/needDrain bits
    // without paying for a Writable (DIVERGENCES.md entry 20); public `writableState` is the same
    // object, so res.writableHighWaterMark sees assignments.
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
    // Writable-side finish state. 'finish' = every octet handed over (body writes or file pump)
    // accepted by the session; writableFinished reads the flag set just before the event. Both
    // false for a stream destroyed before completion (v26.12.1: abort after respondWithFD --
    // 'close', writableFinished false, no 'finish').
    this._writableFinished = false;
    this._finishQueued = false;
    // The finish work carried into a close-delivery tick scheduled by the same call of
    // _endLocalSide (see the fuse there) instead of a nextTick of its own.
    this._finishFuse = false;
    // Reserved as node reserves kProxySocket in its constructor: the compat layer's first `.socket`
    // read fills the slot instead of adding one to a live object. Filled only when the application
    // reads it.
    this[kCompatSocket] = null;
    // Opt-in borrowed-buffer contract for inbound DATA. Inherits the session's slab at creation;
    // the 'stream' handler may set it synchronously before first DATA. true = chunk is a view of
    // the shared slab, valid only until the read callback returns (next read on ANY connection
    // overwrites it); false = copied with allocUnsafeSlow before delivery. No slab installed:
    // setting this alone has no effect.
    this.borrowBuffers = session._ephemeralBuffers !== null;
    // node's Http2Stream[kInit](id, handle) emits 'ready' as the id is assigned, inside the
    // constructor server-side (core.js:2186-2200). No listener can see it there ('stream' delivery
    // is a nextTick later); the event belongs to construction, not respond()/write().
    this.emit('ready');
  }

  get destroyed() {
    // A peer RST keeps node's public bit low until 'close' (see peerRstEndCloseNT).
    return this._rstPublicDestroyed === true ? false : this._destroyed;
  }
  // node exposes these as writable fields (Duplex data properties; `destroyed` writes _destroyed);
  // the compat socket proxy forwards assignments. Prototype-only accessors keep the per-request
  // shape unchanged; override fields exist only after assignment.
  set destroyed(value) {
    this._destroyed = value;
    if (value) {
      this._rstPublicDestroyed = false;
    }
  }

  get closed() {
    // node's STREAM_FLAGS_CLOSED (core.js:2458), set by close() at entry: the second-call guard
    // holds while teardown waits on 'finish'; the state check keeps machinery paths (peer RST,
    // destroy) answering as they did.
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
    // node returns the buffer list itself; h2lean hands out a copy -- the live array would let the
    // caller splice chunks out from under the replay queue. Pushed entries are reported as the
    // buffers they hold, which is what node's list shows.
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
    // node guards stream life first (internal/http2/core.js respond(): `if (this.destroyed ||
    // this.closed) throw new ERR_HTTP2_INVALID_STREAM()`), then the one-response rule. Neither
    // throw emits 'error' (v26.12.1: second respond() throws ERR_HTTP2_HEADERS_SENT, "Response has
    // already been initiated.", no 'error' event). An emit here throws out of a stream with no
    // 'error' listener, turning the application's throw into an uncaught exception node never
    // produces.
    if (this._destroyed || this.closed) {
      throw errorOf('ERR_HTTP2_INVALID_STREAM', 'The stream has been destroyed');
    }
    if (this.headersSent) {
      throw errorOf('ERR_HTTP2_HEADERS_SENT', 'Response has already been initiated.');
    }
    // respond() with no headers is legal (node's prepareResponseHeaders defaults the block to {};
    // the upstream HEAD-push test answers a push that way).
    if (headers === undefined) {
      headers = {};
    }
    const opts = options || NO_OPTIONS;
    // node closes the writable for HEAD (respond(), internal/http2/core.js: `headRequest === true`
    // calls `this.end()`), and a pushed stream whose end() already ran answers with END_STREAM on
    // HEADERS. Live node wire: HEADERS/ES/EH, no DATA, both shapes; h2lean used to send the body, a
    // protocol error for nghttp2.
    const head = this._reqMethod === 'HEAD';
    // node adds `date` on every response of this API too (prepareResponseHeadersObject,
    // internal/http2/core.js:2702) unless the application set one or options.sendDate says
    // otherwise -- test is `sendDate == null || sendDate`, default on; only an explicit false (or
    // other falsy) turns it off. Live node: respond({':status':200}) and 204/304 carry a date;
    // sendDate:false removes it.
    const sendDate = opts.sendDate == null ? true : !!opts.sendDate;
    // node reads never-indexed names only off the headers object's sensitiveHeaders symbol
    // (buildNgHeaderString, internal/http2/util.js); no options.sensitiveHeaders to ignore. A
    // refused PUSH_PROMISE closed the promised stream at submit: node never submits its response
    // block, so sending it would put HEADERS on a stream the peer never opened
    // (GOAWAY(PROTOCOL_ERROR)). Keep parsing for sentHeaders, do not encode or write: a live node
    // probe measured the parent's next HEADERS byte-identical to a session that never built the
    // block, so our encoder must not advance; sendHeadersAt() writes straight into the stage, where
    // it cannot be called then discarded.
    const dateOpts = sendDate ? SEND_DATE_OPTIONS : NO_SEND_DATE_OPTIONS;
    // node ends the writable for three statuses that cannot carry a payload
    // (internal/http2/core.js: `statusCode === NO_CONTENT || RESET_CONTENT || NOT_MODIFIED`
    // triggers `this.end()`): HEADERS carry END_STREAM without an end() call. v26.14.0:
    // respond({':status':204|205|304}) puts HEADERS/ES/EH on the wire and closes; a 304 from a
    // cancelled statCheck does too. Prepare once; a second prepare would read the caller's getters
    // and encode again.
    const prep = hdr.prepare(headers, dateOpts, this.session);
    const status = hdr.sent.status;
    const empty = opts.endStream === true || head || this._endQueued ||
      status === 204 || status === 205 || status === 304;
    let refused = this._blockRefused;
    if (!refused) {
      refused = this.session.sendHeadersAt(this.id, headers, dateOpts, empty, prep);
    }
    // Read the encoder's result slots before anything else can build a block: they are what
    // `sentHeaders` reports, so they have to be this response's, not a later one's.
    this._sentSrc = headers;
    this._sentStatus = status;
    this._sentDate = hdr.sent.date;
    // node copies an object header map into kSentHeaders inside respond()
    // (internal/http2/core.js:2666-2671), so later writes to the caller's map are not visible.
    // Snapshot the only mutable form. Arrays and frozen maps keep the getter-time view: node folds
    // arrays at getter time (core.js:2228-2256), a frozen map cannot change. The option keeps
    // h2lean's old lazy path.
    if (!this.session._lazySentHeaders &&
        !Array.isArray(headers) && !Object.isFrozen(headers)) {
      this._sentView = hdr.responseView(headers, this._sentStatus, this._sentDate);
    }
    this.headersSent = true;
    this.pending = false;
    this._waitForTrailers = !!opts.waitForTrailers;
    // node does not infer END_STREAM from the request having ended: the local side closes only when
    // the application says so -- except the shapes above, where node's end() ran or runs inside
    // respond().
    if (this._blockRefused || refused) {
      // Response HEADERS never reached the wire, so the stream never opened for a body: nghttp2's
      // response-DATA predicate requires NGHTTP2_STREAM_OPENED
      // (nghttp2_session_predicate_data_send, nghttp2_session.c), reached only by sent HEADERS.
      // v26.12.1: wire carries RST_STREAM(6) and GOAWAYs, no HEADERS/DATA, even for end('hello').
      this._blockRefused = true;
    }
    if (empty) {
      // Response already carried END_STREAM; nothing may follow on this stream. RFC 9113 6.1 puts
      // trailing HEADERS *before* the close. node: respond({waitForTrailers:true, endStream:true})
      // puts a single HEADERS/ES/EH on the wire, no trailer block. Drop the outstanding trailer
      // request instead of answering after close; 'wantTrailers' not emitted for a stream that
      // cannot send.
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
      // node's doSendFD: statCheck sees (stat, headers-copy, statOptions), statOptions defaulted to
      // { offset: 0, length: -1 }. node never injects 'content-length' and never checks for a
      // regular file here; both are the application's job via statCheck
      // (test-http2-respond-file-fd-range.js). Returning false cancels without touching the
      // descriptor: the application owns it on this path.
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
        // node's doSendFileFD: a non-regular file (or directory) refuses any seek option,
        // descriptor closed either way, error routed through options.onError when given. A
        // surviving non-regular file gets node's unseekable sentinel (-1, -1) in the copy; keep
        // node's `!== undefined || > 0` pair, as measured.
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
      // prepare() reads the map here, inside the descriptor's error handling; _writeBlockAt writes
      // the octets straight into the session's staging buffer.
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
      // node has called self.end() by now (processRespondWithFD ends the writable before the wire
      // write), so the half-close happens here too.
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
    // Response starts itself if the application never called respond(), on first WRITE (write('x')
    // sends HEADERS{:status 200} ahead of DATA). Doing it here keeps DATA off a stream with no
    // response headers -- a peer seeing DATA first has nothing to attach it to; nghttp2 answers
    // with a stream error. The started response may end the writable (HEAD), so the after-end check
    // runs after it.
    const wasUnstarted = !this.headersSent;
    if (!this.headersSent && !this._endQueued && this._state.localClose !== 1) {
      this.respond({ ':status': 200 });
    }
    if (this._endQueued || this._state.localClose === 1) {
      // node: Writable's _write answers ERR_STREAM_WRITE_AFTER_END ("write after end") via callback
      // and errorOrDestroy -- emits 'error', destroys a LIVE stream, no-op on one already destroyed
      // (internal/streams/writable.js; v26.12.1, test/upstream-push.test.js, session-destroy).
      const err = errorOf('ERR_STREAM_WRITE_AFTER_END', 'write after end');
      if (cb) {
        this._tick(cb, err);
      }
      if (!this._destroyed) {
        this.destroy(err);
      } else if (this._gracefulClose) {
        // node's close is asynchronous: a write in the same turn as the respond()/end() that
        // finished the stream still hits a LIVE writable, so errorOrDestroy emits 'error' (live
        // node, HEAD-push respond() then write()). h2lean closes synchronously, so the event is
        // owed here. A reset or session destroy is not this shape: node's errorOrDestroy is a
        // no-op, no 'error' goes out (test/upstream-push.test.js).
        this._tick(() => emitErrorOnlyNT(this, err));
      }
      return false;
    }
    // node's encodeString: an encoding-less write(string) uses the writable default, which
    // setDefaultEncoding is the way to change (writable.js:465).
    const buf = writableChunk(chunk, encoding || this._defaultEnc || 'utf8');
    if (wasUnstarted && buf.length === 0) {
      this._emptyStart = true;
      this._tick(() => {
        this._emptyStart = false;
      });
    } else if (buf.length !== 0 && !this._emptyStart) {
      this._submittedBody = true;
    }
    const canContinue = this.session.sendData(this, buf, false);
    // node's writeOrBuffer verdict: `length < highWaterMark || length === 0`, length being what the
    // application handed over this turn; credit stall is a second false reason on h2lean's
    // flow-controlled path.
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
      // node: Writable.end() on an ended writable is a no-op that still calls back
      // (internal/streams/writable.js end() checks writableEnded; v26.12.1: respond() on HEAD ends
      // it, application end() after it neither errors nor destroys). respondWithFD leaves the same
      // state: processRespondWithFD closes the writable before the pump (`self._final = null;
      // self.end()`, core.js), so application end() is the no-op and the pump's EOF goes out
      // through the pipe, not end(); h2lean's pump uses _pumpEnd(). write() after end IS the error.
      if (cb) {
        this._tick(cb);
      }
      return this;
    }
    // node's Writable.end flips _writableState.ending here, before anything is sent -- even when
    // the body is still parked on window credit. 'aborted' reads it.
    this._ending = true;
    this._writableState.ended = true;
    if (chunk == null && !this.headersSent && !this._closing) {
      // node's _final reaches shutdownWritable on a stream that never wrote a body, no HEADERS/DATA
      // submitted: nothing on the wire, headersSent false, writable finishes, stream goes with the
      // connection (v26.14.0, tools/probe-end-empty.js). Any body, including '' and an empty
      // Buffer, takes write() and starts the response; only a bodyless end() belongs here.
      this._scheduleFinish();
      if (cb) {
        this._tick(cb);
      }
      return this;
    }
    if (!this.headersSent && !this._closing) {
      // A body takes write()'s auto-respond; a bodyless end() returned earlier. close() also ends
      // the writable, but node's closeStream does not start a response there -- the flag set at
      // entry keeps this answer out of teardown.
      this.respond({ ':status': 200 });
    }
    if (this._state.localClose === 1) {
      // the auto-respond above already carried END_STREAM (a HEAD request): there is no body to
      // send, RFC 9113 8.1 forbids one on a HEAD answer
      if (cb) {
        this._tick(cb);
      }
      return this;
    }
    if (this._closing && !this.headersSent) {
      // Stream close ends the writable of an unresponded stream without staging: node's
      // shutdownWritable has no HEADERS/DATA to submit, and DATA/ES on an unopened stream is a
      // protocol error for the peer. The RST_STREAM close() submits is the only wire work;
      // close()'s _destroy records the local half after this returns. Writable 'finish' is still
      // owed before teardown, as on node.
      this._scheduleFinish();
      if (cb) {
        this._tick(cb);
      }
      return this;
    }
    const buf = chunk == null ? EMPTY : writableChunk(chunk, encoding || 'utf8');
    if (buf.length !== 0 && !this._emptyStart) {
      this._submittedBody = true;
    }
    // A stream still owing a trailer block must not close with its body. RFC 9113 6.1 puts trailing
    // HEADERS before END_STREAM; node's wire: HEADERS/EH DATA HEADERS/ES/EH, no DATA for an empty
    // body -- h2lean used to send DATA/ES first and a trailer block no peer could read.
    // Application-level half-close here (emits 'wantTrailers'); wire-level in sendTrailers().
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
    // end() sets _ending before anything is sent, and the peer-reset 'aborted' rule reads it -- the
    // fast path must carry the same state (test/compat.test.js).
    this._ending = true;
    this._writableState.ended = true;
    // node's compat end() also submits an empty DATA before the trailer END. Invisible with no
    // padding; with padding its pad-length octet reaches the peer ahead of END_STREAM.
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
    // node's three guards, in node's order, all synchronous throws -- not emitted errors
    // (internal/http2/core.js Http2Stream.sendTrailers). Measured live: each message below matches
    // node. The deciding one is the third: permission is `state.trailersReady`, granted by
    // 'wantTrailers', so a call after respond({waitForTrailers:true}) but before that callback
    // throws rather than quietly putting a trailer block on the wire.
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
    // Empty trailer map is skipped, not run through the encoder: nothing in it can fail validation,
    // it encodes to zero octets, while prepare() still allocates parse key list, strict-singles
    // scratch and parse result. Every compat response ends with an empty map -- the (req,res) layer
    // answers 'wantTrailers' with what it recorded, nothing when the application added none: #44 in
    // OPTIMIZATION.md.
    let empty = true;
    for (const key in trailers) {
      if (Object.prototype.hasOwnProperty.call(trailers, key)) {
        empty = false;
        break;
      }
    }
    // node records a null-prototype copy, not the caller's map (`ObjectAssign({ __proto__: null },
    // headers)`, internal/http2/core.js sendTrailers -- shared base, client records the same
    // shape). Reading getters once fixes values for a queued body: encoding happens on drain, and
    // prepare()/writePrepared() write straight into the stage from parsed values, so a reentrant
    // getter cannot rewrite it. Copy skipped for compat's empty map: whole call 54.6 ns/op via
    // Object.assign vs 20.4 via fresh literal, standalone 51.7 vs 17.9 (#81 in OPTIMIZATION.md).
    // Result must stay fresh and mutable: live node records a distinct, extensible sentTrailers
    // every call, so a shared frozen empty changes what the application observes. Identity check
    // keeps the public entry point on Object.assign, including its copy of own enumerable symbol
    // keys; setTrailer()/addTrailers() take string names only, so the compat map cannot acquire
    // one.
    const compatMap = this._response !== undefined && trailers === this._response._trailers;
    this.sentTrailers = empty && compatMap ? { __proto__: null }
      : Object.assign({ __proto__: null }, trailers);
    // the trailers are out: the flag that permitted this call must not keep asking for
    // wantTrailers, whatever happens to the bytes below
    this._waitForTrailers = false;
    if (this._esStaged) {
      // endWithStagedEnd() already put END_STREAM in the batch that produced this response (#44 in
      // OPTIMIZATION.md); wire half done. Only application-level half-close remains -- finish and
      // wantTrailers already fired, plus the close pair -- where it fires without staging.
      this._esStaged = false;
      this._endLocalSide();
      return this;
    }
    // An empty trailer block does not become a HEADERS frame: nghttp2 has nothing for a fieldless
    // section, so node lets the withheld END_STREAM land on a zero-length DATA -- measured
    // HEADERS/EH, DATA len4 flags 0x0, DATA len0 flags 0x1. Every compat response: node's (req,res)
    // layer always asks for trailers (internal/http2/compat.js kBeginSend passes waitForTrailers:
    // true), answering with the empty map when the application added none.
    if (this._queued !== null) {
      // Body still waiting for credit or socket: this block must follow it, END_STREAM rides on
      // trailers, so HEADERS now would outrun DATA not yet gone out. Stash the fixed copy; the
      // session encodes it when the queue drains. Zero-length stash is the empty-map marker above.
      this._pendingTrailers = empty ? EMPTY : this.sentTrailers;
      return this;
    }
    if (empty) {
      // node's compat end() submits an empty DATA before trailers arrive: invisible without
      // padding; with padding it carries a pad-length octet, so it goes out ahead of END_STREAM
      // (measured f=8 then f=9 on a live node 26 server).
      if (this.session._padding !== frames.PADDING_NONE) {
        this.session._frame(frames.DATA, 0, this.id, null);
      }
      // sendData() frames the zero-length DATA and ends the local half with it.
      this.session.sendData(this, EMPTY, true);
      return this;
    }
    if (this.session.sendHeadersAt(this.id, this.sentTrailers, { trailer: true }, true)) {
      // The END_STREAM this block carried never went out: the stream has not finished on the wire
      // and must not close ahead of the deferred FRAME_SIZE_ERROR close (session._refuseBlock).
      this._blockRefused = true;
    }
    // the local half closes for good now: the bytes that owed it are on the wire
    this._endLocalSide();
  }

  close(code = NO_ERROR, callback) {
    // node: Http2Stream.close (internal/http2/core.js:2474) -- validateInteger 0..2^32-1,
    // validateFunction, second close on a closed stream a silent no-op, callback rides 'close' with
    // no arguments (cb(0)). The (code, reason) shape was h2lean's invention: RST_STREAM carries no
    // reason text (RFC 9113 6.4); node's second argument is the callback.
    validateRstCode(code, callback);
    if (this.closed) {
      return;
    }
    if (callback !== undefined) {
      this.once('close', callback);
    }
    // closeStream (core.js:2071-2101), shared by both sides, sets STREAM_FLAGS_CLOSED and rstCode
    // at ENTRY, before abort/RST: a second close() is a no-op even while teardown waits on
    // 'finish'. end() still ends the writable, but its h2lean-only auto-respond is suppressed
    // through _closing: respond() refuses a closed stream, so the marker cannot be deferred past
    // that call.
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
      // node's closeStream defers this RST to 'finish' (core.js:2106-2141), but its _destroy
      // submits it when destroy wins (core.js:2596-2602): the writable never finishes, so nghttp2
      // keeps an open stream with no data provider. 5/5 rounds each on v22.24.0, v24.24.0,
      // v26.15.0: 1 MB body behind a 16384 window, close(); destroy() gives four DATA frames then
      // RST_STREAM(NO_ERROR). _destroy owes that reset; the 'finish' listener is the other route.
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
    // node: an Error argument means NGHTTP2_INTERNAL_ERROR on the wire (Http2Stream._destroy,
    // internal/http2/core.js:2518); a number is the RST code itself; no argument at all is a
    // graceful NO_ERROR close.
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
    // node checks headersSent right after the liveness rule (internal/http2/core.js:3260,
    // v26.12.1): a call after respond() throws ERR_HTTP2_HEADERS_AFTER_RESPOND before validation or
    // framing, so no extra HEADERS reaches the peer (internal/errors.js:1271).
    if (this.headersSent) {
      throw errorOf('ERR_HTTP2_HEADERS_AFTER_RESPOND',
        'Cannot specify additional headers after response initiated');
    }
    // `{ info: true }`: node's separate rule -- :status 100..199 (101 has its own error), no
    // default status, no generated date. prepare() validates before the copy; the plan lets
    // _writeBlockAt write straight into the stage, no scratch view, no second getter walk.
    const prep = hdr.prepare(headers, { info: true }, this.session);
    // node stores a null-proto copy of each informational block, created at the first call
    // (internal/http2/core.js:3265, 3285); the caller's object is not retained, and the array does
    // not exist before it.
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
    // RFC 9218 deprecates the priority scheme; node still accepts the call but refuses a destroyed
    // stream (internal/http2/core.js:2617) and returns undefined -- the shared prototype method has
    // no return statement. The DEP0194 warning is attached below the class, byte-identical to
    // node's (typo included).
    if (this._destroyed) {
      throw errorOf('ERR_HTTP2_INVALID_STREAM', 'The stream has been destroyed');
    }
  }

  get pushAllowed() {
    // node's pushAllowed (core.js) reads the same terms, but node's `closed` arrives only when
    // nghttp2 closed the stream -- for a local end(), the send-loop turn after the call, so
    // pushStream in the same turn sees a live stream (respond({})/end()/pushStream(),
    // test/upstream/respond-file-push.test.js). h2lean frames END_STREAM in the call and flips
    // closed/destroyed there, a tick earlier: a graceful close whose event is undelivered still
    // counts as open. A peer reset has no such window: node's nghttp2 closes inside the read batch.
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
    // node: validateFunction(callback, 'callback') -- mandatory, checked before options/headers,
    // the error names what was received (v26.12.1: pushStream(h, {}, 'callback') and pushStream(h)
    // throw ERR_INVALID_ARG_TYPE; test/upstream-push.test.js).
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

    // Defaults from the parent request (node core.js pushStream: :method GET, :authority and
    // :scheme from the request, :path '/'). Headers object copied into a null-proto map; the
    // application's object is not mutated. Parent values come off the request object if it exists,
    // else the stable field list (the compat object may never have been built: #49 in
    // OPTIMIZATION.md); a pseudo-header cannot repeat, so first match on the list is the object's
    // value.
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

    // Allocate the promised id. Errors here are asynchronous (callback via nextTick), matching
    // node's nghttp2_submit_push_promise error path.
    let promisedId;
    try {
      promisedId = this.session._allocPushSid();
    } catch (err) {
      this._tick(callback, err);
      return;
    }

    // Validation errors synchronous in node (buildNgHeaderString throws before submission); the
    // reserved id stays consumed. Never-indexed names only off the headers object's
    // sensitiveHeaders symbol -- pushStream has no options.sensitiveHeaders. sendPushPromise
    // prepares the request-shaped block itself and writes the promised-id prefix plus HPACK octets
    // straight into the session's stage.
    const refused = this.session.sendPushPromise(this.id, promisedId, h);

    // Create the pushed stream and register it. The readable side is pre-ended: remoteClose=1 means
    // _endLocalSide() takes the graceful close path (no RST), and no inbound credit is ever charged
    // for a request body that does not exist.
    const stream = new Http2Stream(this.session, promisedId);
    if (refused) {
      // nghttp2 closed the promised stream at prep time, before the callback: respond()/end() there
      // submit into a closed stream, no wire. The stream is still handed over with no error (node
      // creates it before the send loop too); its INTERNAL_ERROR close is the deferred one
      // session._refusePush schedules.
      stream._blockRefused = true;
    }
    // The pushed stream's map is a request: node fills kSentHeaders with the resolved request map
    // at pushStream() time (core.js:3038), so it is already final here and the getter above hands
    // it back unchanged.
    stream._sentView = h;
    stream._requestHeaders = h;
    stream._reqMethod = h[':method'];
    this.session._streams.set(promisedId, stream);
    this.session._liveStreams++;
    stream._endRead();

    if (endStream || isHead) {
      // node runs stream.end() here, but its Writable end only shuts the writable half: the stream
      // stays alive for the application's respond(), which carries END_STREAM (live node:
      // destroyed:false, closed:false inside the callback). Marking the end instead of closing
      // keeps that shape; respond() reads _endQueued, write() refuses it. node's end() also flipped
      // _writableState.ending, which `push.writableEnded` reads before respond().
      stream._endQueued = true;
      stream._ending = true;
      stream._writableState.ended = true;
    }
    this._tick(() => callback(null, stream, h, 0));
  }

  setTimeout(ms, cb) {
    // node's setStreamTimeout returns untouched on a destroyed stream, records the raw delay,
    // replaces an armed handle and registers the callback as a once('timeout') listener. Validation
    // is shared with the base class.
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
    // node's setStreamTimeout calls session[kUpdateTimer](): arming a stream timer refreshes the
    // session's idle deadline as well.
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
    // node's argument normalisation, kept exact: no argument is NaN and means the whole first
    // chunk; a non-integer goes through parseInt.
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
    // howMuchToRead, byte mode (readable.js:678): the NaN fast path is the first chunk's length;
    // more-than-buffered is only satisfiable past EOF, where the whole remainder comes back
    // instead.
    const eofKnown = this._eofSeen === true || this._endPending === true;
    let want;
    if (n <= 0 || (avail === 0 && eofKnown)) {
      want = 0;
    } else if (Number.isNaN(n)) {
      // node's decoder branch of howMuchToRead (readable.js:684): the one-chunk-at-a-time fast path
      // belongs to flowing mode -- in pull mode an argumentless read returns the WHOLE buffered
      // character count, because the queue holds strings, not buffers.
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
      // The tail of node's read(): asking past what the queue holds -- node compares the asked
      // amount with howMuchToRead's allowance (nOrig !== n), always true for the argumentless NaN
      // form -- with EOF known and nothing left schedules endReadable.
      if (n !== want && eofKnown) {
        this._scheduleEOF();
      } else if (!eofKnown && typeof this._read === 'function') {
        // node fires maybeReadMore after consumption drops the buffer below the mark; that is where
        // _read gets called. The only h2lean _read is legacy wrap(), whose paused source needs this
        // nudge; the empty-and-not-EOF condition is where node's own call lands for a pull
        // consumer.
        this._read();
      }
    }
    if (ret !== null && this._errorEmitted !== true && this._closeDelivered !== true) {
      // node's read() hands the chunk to the consumer as a 'data' event too — measured: three reads
      // delivered three data events to a listener attached for the second one. dataEmitted flips
      // with the emission.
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
      this.session._unreadBytes -= this._chargePending(first);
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
      // node's fromList decoder branch (readable.js:2060): string entries concatenate toward the
      // asked length, splits land on character boundaries. Wire octets an entry stands for are
      // credited per slice's length in the encoding -- queue homogeneous once an encoding is set
      // (setEncoding merged what stood there, later arrivals decoded at the door), so a string
      // entry is the only kind this loop sees.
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
          this.session._unreadBytes -= this._chargePending(e);
          j++;
        } else {
          if (need === s.length) {
            ret += s;
            if (e.bytes !== undefined) {
              this._release(e.bytes);
            }
            this.session._unreadBytes -= this._chargePending(e);
            j++;
          } else {
            const head = s.slice(0, need);
            ret += head;
            if (e.bytes !== undefined) {
              const owed = Math.min(Buffer.byteLength(head, this._encoding), e.bytes);
              this._release(owed);
              e.bytes -= owed;
              this.session._unreadBytes -= owed;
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
        this.session._unreadBytes -= take;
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
      // push(null) is the EOF into the readable queue: it never returns true and is silent when the
      // EOF is already owed (node's onEofChunk early return).
      if (!this._eofSeen && !this._endPending && this._eofEmitted !== true) {
        this._eofSeen = true;
        this._endPending = true;
        this._flushDecoder();
        if (this._pending === null || this._pending.length === 0) {
          if (this._isConsuming()) {
            this._endPending = false;
            this._scheduleEOF();
          } else if (this.listenerCount('readable') > 0) {
            // node's onEofChunk sync branch, same mechanism as the wire EOF in _endRead: the pull
            // consumer is woken synchronously, and 'end' waits for a read() (or resume) that
            // reaches EOF.
            this.emit('readable');
          }
        }
      }
      return false;
    }
    if (chunk === undefined) {
      // node's byte-mode chain lets undefined fall past the type error into the empty-chunk branch:
      // no queueing, no event, the canPushMore return only.
      return this._canPushMore();
    }
    // node's readableAddChunkPushByteMode order is load-bearing: convert, then the empty-chunk
    // branch, only after it the after-EOF error and destroyed silence -- an empty chunk after EOF
    // returns canPushMore, it does not error.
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
        // node's errorOrDestroy destroys through autoDestroy: 'error' then 'close' on the next
        // ticks, the same route the write-after-end shape takes in write() above.
        this.destroy(err);
      }
      return false;
    }
    if (this._destroyed || this._errorEmitted === true) {
      return false; // node: kDestroyed|kErrored is the silent false
    }
    if (this._decoder !== undefined && !enc) {
      // decode at the door, node's kDecoder branch: the queue holds characters from here on. A
      // chunk the decoder swallowed whole (a split multi-byte sequence) queues nothing and wakes
      // nothing -- canPushMore only.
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
      // octets the old decoder still held: they were never delivered and were never credited; the
      // merged entry inherits the debt.
      let wire = this._decHeld === undefined ? 0 : this._decHeld;
      this._decHeld = undefined;
      for (let i = 0; i < pending.length; i++) {
        const c = pending[i];
        this.session._unreadBytes -= this._chargePending(c);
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
        this.session._unreadBytes += wire;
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
      if (bytes !== 0) {
        // The held octets were parked in the decoder uncharged; they only become a
        // queue entry here, so this is their single charge.
        this.session._unreadBytes += bytes;
      }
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
      // a dest that errored or closed while the source waited on its drain must not leave the flow
      // parked for a writer that is gone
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

    // If the dest has an error, then stop piping into it. However, don't suppress the throwing
    // behavior for this (node's comment, verbatim rule).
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
      // node's internal compose SKIPS non-streams in its own loop (node's "add checks for non
      // streams" branch); the refusal comes from pipeline's `body` validation -- measured code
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

    // node's pipeline([head, tail], onfinished): the chain is this pipe, and any chain error
    // reaches onfinished the way the pipeline callback takes it (dest-side teardown is already
    // node's behaviour).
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
      // nothing to report if the queue drained between the schedule and the tick (node's read()
      // clears needReadable the same way)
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
        // a push landed between the trigger and the tick: the EOF is owed to the drain again
        // (node's endReadableNT re-checks state.length === 0 and simply skips the emission here)
        this._endPending = true;
        return;
      }
      this._endPending = false;
      emitEndNT(this);
    });
  }

  _endRead() {
    if (this._state.remoteClose === 1) {
      return;
    }
    // Other half of the content-length promise: too many octets caught on arrival (session
    // _onDataFrame, connection error); too few only here, where the message ends. node (h2spec
    // http2/8.1.2.6): RST_STREAM(PROTOCOL_ERROR), application told ERR_HTTP2_STREAM_ERROR -- a
    // short body is one request's failure, not the session's; same split nghttp2 makes, hence two
    // codes for two directions of one lie.
    if (this._expLen >= 0 && this._bodyLen < this._expLen) {
      // nghttp2_http.c:521-530 (nghttp2_http_on_remote_end_stream) returns -1 for a
      // short body; node's core.js:2621 builds ERR_HTTP2_STREAM_ERROR from the reset
      // code, whose template is internal/errors.js:1346. The error is emitted before
      // 'close' (measured on node v26.15.0 against a raw peer).
      const err = streamErrorOf(PROTOCOL_ERROR);
      this.session._streamError(this, PROTOCOL_ERROR, err.message, undefined, err);
      return;
    }
    this._state.remoteClose = 1;
    this.endAfterHeaders = true;
    // node's onEofChunk runs when END_STREAM is processed; with a decoder set it flushes the held
    // split sequence into the queue BEFORE the end machinery below -- the tail octets are owed to
    // the reader who arrives later, exactly like the bytes before them.
    this._flushDecoder();
    // Readable side done: 'end' after the last 'data', like a Readable. No auto-destroy: the
    // application still has to answer; node keeps the writable side of an unanswered request open
    // too.
    if (this._state.localClose === 1 && !this._waitForTrailers) {
      // Local half only *finished* once END_STREAM left on the wire. A stream still owing a trailer
      // block owes that END_STREAM too -- body DATA was framed without it (sendTrailers() puts the
      // close on the trailer block, or on an empty DATA when the block has no fields) -- so closing
      // here would leave the response unanswered for the peer and drop the owed frame. node's rule
      // is the same, in writable shutdown, not the read path: STREAM_FLAGS_HAS_TRAILERS set means
      // the writable side is not shut down early (internal/http2/core.js, "Trailers are pending, so
      // the writable side cannot be shut down early"). Measured: a compat response ending with no
      // body against an unread request put HEADERS then zero-length DATA/END_STREAM on node's wire,
      // close after both; ending here sent HEADERS only and the client waited for an answer that
      // never came.
      this._closeNow();
      this._tick(emitEndCloseNT, this);
      return;
    }
    if (this._state.state === ST_OPEN) {
      this._state.state = ST_HALF_CLOSED_REMOTE;
    }
    if (!this._isConsuming()) {
      // Nothing has read the buffered bytes yet, so 'end' must not overtake them: a reader that
      // attaches later is owed the whole sequence, EOF included.
      this._endPending = true;
      // node's onEofChunk, measured stack (emitReadable_, onEofChunk, stream_base read callback at
      // END_STREAM): the EOF push emits 'readable' SYNCHRONOUSLY inside the frame batch, not on a
      // tick -- the merge arm sees the second 'readable' in the ES callback itself while the
      // arrival tick runs its own. No pull listener: node's listener-less emit is a no-op, parked
      // EOF waits for the reader as before.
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
      // Half-close is the application's, recorded whether or not octets went out
      // (`_writableState.ending` decides 'aborted'). The close machinery below must not run: it
      // would finish with NO_ERROR synchronously, ahead of the deferred FRAME_SIZE_ERROR close
      // node's onFrameError schedules -- node reports rstCode 6 for this shape, h2lean reported 0.
      return;
    }
    if (this._queued === null) {
      // Every octet handed over has been accepted by the session: node's condition for the writable
      // 'finish'.
      if (!this._waitForTrailers && this._state.remoteClose === 1 && !this._destroyed) {
        // Graceful close below schedules a close-delivery tick in this call; finish rides at its
        // head instead of a tick of its own (fuse: #45 in OPTIMIZATION.md). Trailers and auto-close
        // keep their own tick: ordering against 'wantTrailers' and deferredAutoCloseNT's
        // setImmediate is what node pins.
        this._finishFuse = true;
      } else {
        this._scheduleFinish();
      }
    }
    if (this._state.state === ST_OPEN) {
      this._state.state = ST_HALF_CLOSED_LOCAL;
    }
    if (this._waitForTrailers) {
      // one shot: a later end() must not ask for trailers a second time. The flag itself stays set,
      // because sendTrailers() is only allowed while it is set.
      if (first) {
        this._tick(wantTrailersNT, this);
      }
      return;
    }
    if (this._state.remoteClose === 1) {
      this._closeIfBothDone();
    } else {
      // Response over, peer's half not: the shape node closes for the application (see
      // _maybeAutoClose). A stream the peer already ended takes the graceful close above, also
      // node's wire there -- no RST: nghttp2 refuses to reset what both halves have closed
      // (tools/probe-stream-teardown.js, 'request-ended').
      this._maybeAutoClose();
    }
  }

  _maybeAutoClose() {
    if (this._destroyed || !this.headersSent || this._waitForTrailers ||
        this._autoCloseScheduled === true) {
      return;
    }
    // node's own deferral: the RST goes out a turn after the response, and the stream's 'close'
    // with it. The read state is re-checked in that turn, not here -- see deferredAutoCloseNT above
    // for the measured 100 MB shape.
    this._autoCloseScheduled = true;
    this._immediate(deferredAutoCloseNT, this);
  }

  _closeIfBothDone() {
    if (this._destroyed || this._state.localClose !== 1 || this._state.remoteClose !== 1) {
      return;
    }
    this._closeNow();
    // EOF that arrived while nobody was reading is still owed to the application and goes out
    // BEFORE 'close' -- the pair the both-halves-in-one-turn path uses. Without it the stream never
    // reported 'end' for a request that ended on its HEADERS (END_STREAM on HEADERS is every GET):
    // _endRead() parked the EOF in _endPending for a reader that never appeared, and the local
    // close was the last event. node on that shape: stream.end then stream.close
    // (test/event-order.test.js, scenario eof).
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
    this._unchargePending();
    this._pending = null;
    this.session._dropStream(this, false);
    // node drops the session reference in _destroy (internal/http2/core.js:2546, `this[kSession] =
    // undefined`) -- for node only when nghttp2 closed the stream, a tick after the end() that
    // queued this close. The drop moves to the close-delivery tick
    // (emitEndCloseNT/emitCloseDeliveredNT), keeping the same-turn window live for pushStream. The
    // _destroy path (peer reset) keeps its own synchronous drop: node's nghttp2 closes inside the
    // read batch.
  }

  // `noSynthesize` is the inbound-refusal case: that caller emits its own specific error, so
  // _destroy must not add node's code-derived one on top of it.
  _destroy(code, sendRst, err, noSynthesize, peerRst) {
    if (this._destroyed) {
      return;
    }
    if (this._streamIdleTimer !== null) {
      idleClearTimeout(this._streamIdleTimer);
      this._streamIdleTimer = null;
    }
    this.removeAllListeners('timeout');
    // node's Http2Stream._destroy (core.js:2543-2547) turns a non-clean RST code with no explicit
    // error into ERR_HTTP2_STREAM_ERROR; NO_ERROR and CANCEL stay silent.
    if (err == null && !noSynthesize &&
        !(this.session !== undefined && this.session._silentStreamDestroy)) {
      err = streamErrorOf(code);
    }
    // A clean reset before END_STREAM with no body parked on credit is the one shape whose teardown
    // node runs through both halves of its Duplex. See peerRstEndCloseNT above for the measured
    // event order.
    const cleanPeerRst = peerRst === true && code === NO_ERROR && err == null &&
      this._queued === null;
    if (this._finishFuse && !cleanPeerRst) {
      // end() fused finish into a close-delivery tick this destroy replaces. Not the hot shape:
      // hand finish back the separate tick it would have had, before the close ticks below, with
      // the position and post-destroy session view finishNT had when always scheduled from
      // _endLocalSide.
      this._finishFuse = false;
      this._tick(finishNT, this);
    }
    this._destroyed = true;
    // node's destroy does not touch state.flowing: readableFlowing keeps the last
    // resume()/pause()/listener verdict after destroy (snapError in the 'error' handler reads
    // flowing true post-resume); every consumer here gates on _destroyed first. node's destroy runs
    // checkError BEFORE the destroyed bit and the emitting nextTick: state.errored is set the same
    // turn (destroy.js checkError), so a getter read right after destroy(err) sees it; deferred
    // emitErrorCloseNT carries the event.
    if (err) {
      this._streamErrored = err;
    }
    this.rstCode = code;
    // node's 'aborted' rule is about the WRITABLE side: "if the writable side of the Http2Stream is
    // still open, emit the 'aborted' event" -- closeStream's `const { ending } =
    // stream._writableState; if (!ending) ...`. Live node: a peer reset of a stream whose response
    // never started and whose end() never ran reports 'aborted'; a stream whose writable ended --
    // by end(), or a file pump (processRespondWithFD calls self.end() before the pump) -- does not,
    // even with octets still in flight. _ending is the portable reading of `ending`;
    // _state.localClose answers the file paths wrong.
    const responseOpen = !this._ending;
    this._state.localClose = 1;
    this._state.state = ST_CLOSED;
    if (sendRst && !this._submittedBody && code !== frames.CANCEL) {
      // node submits HEADERS to nghttp2 but discards them when the stream is torn down the same
      // turn, so the peer sees RST_STREAM alone (tools/probe-zero-write.js: write(''), respond(),
      // respond()+end(), respond()+close()). Frames here are staged when respond()/write() runs and
      // the batch would leave at read end, so carve them out before this destroy queues its reset.
      // A body node already submitted is kept -- see _submittedBody -- as is the CANCEL close
      // answer: HEADERS plus empty DATA ahead of RST(8) (raw peer), unlike close(0) and close(1),
      // which discard. Only outbound bytes move: _endPending replay and close order untouched.
      this.session._purgeQueued(new Set([this.id]));
    }
    // node's _destroy (internal/http2/core.js:2594-2603) has two reset routes: closeStream's
    // immediate submit, and the deferred one when close() was waiting on 'finish' -- destroy()
    // submits there instead of dropping it (flags cleared, handle.rstStream(code)). 5/5 rounds on
    // v22.24.0, v24.24.0, v26.15.0 with a queued 1 MB body.
    if (this._rstDeferred) {
      this._rstDeferred = false;
    }
    if (sendRst && this.session._open) {
      this.session.sendRst(this.id, code);
    }
    this._unchargePending();
    this._pending = null;
    this.session._dropStream(this, true);
    // The event is emitted synchronously -- before the 'end' that an already-queued tick would
    // otherwise deliver first. Marking the remote half closed keeps a late END_STREAM from emitting
    // 'end' after 'close'.
    this._state.remoteClose = 1;
    if (cleanPeerRst) {
      // node's public destroyed bit stays low through 'aborted', 'finish' and 'end'; the helper
      // below releases it just before 'close'.
      this._rstPublicDestroyed = true;
    }
    if (responseOpen) {
      this.aborted = true;
      this.emit('aborted');
    }
    if (cleanPeerRst) {
      // The finish that the writable shutdown had fused into a close tick now rides here, ahead of
      // the readable EOF and the close, in that order.
      this._endPending = false;
      this._tick(peerRstEndCloseNT, this);
      return;
    }
    // node clears the session reference before 'error'/'close' go out
    // (internal/http2/core.js:2546); 'aborted' above still sees it, the way node's closeStream
    // emits 'aborted' before _destroy runs.
    this.session = undefined;
    if (err) {
      this._tick(() => emitErrorCloseNT(this, err));
    } else if (this._isConsuming() &&
               (this._endPending || code === NO_ERROR || code === frames.CANCEL)) {
      // node's _destroy (internal/http2/core.js:2527) calls `this.push(null)` unconditionally, but
      // the EOF reaches the readable only when destroy was not an error: core.js:2541 turns every
      // other code into ERR_HTTP2_STREAM_ERROR first, and an errored destroy reports error+close
      // with NO 'end' (over-long content-length refusal: aborted, error, close). The owed EOF goes
      // out for exactly the codes streamErrorOf does not name -- plain destroy() and abort (CANCEL)
      // -- plus the parked-END_STREAM case this branch has always replayed. Measured: respond +
      // close(8) and a request ended on its HEADERS -- aborted, end, close; a stream destroyed
      // mid-pipe with no END_STREAM ever sent -- again aborted, end, close, ending and unpiping the
      // dest (test/pipe-parity.test.js). Without it the deferred resume of an attached reader is
      // cancelled by the destroy bit and the owed 'end' never goes out (test/event-order.test.js,
      // scenario reset).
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
    // The argument list is forwarded as it came: a listener that counts its arguments must not see
    // an extra undefined.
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
        this.session._unreadBytes -= this._chargePending(c);
        if (c.length === undefined) {
          // A pushed or decoded chunk is delivered and owes no credit for itself -- but a string
          // entry standing for wire octets carries their count and pays it here.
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

  // The octets a queue entry stands for against session._unreadBytes. A raw Buffer
  // entry is the wire chunk itself (_deliverData queued it); a { data, bytes } entry
  // carries its wire count (the decoder's held octets included, setEncoding's merge
  // included); a { data } entry without bytes comes from the application's push(),
  // which is memory the application owns -- charged nowhere, decremented nowhere.
  _chargePending(c) {
    if (c.length !== undefined) {
      return c.length;
    }
    return c.bytes === undefined ? 0 : c.bytes;
  }

  // The queue is going away with nobody consuming it (close, destroy): return every
  // remaining entry's charge, or a refused budget would stay refused forever.
  _unchargePending() {
    const pending = this._pending;
    if (pending !== null) {
      let n = 0;
      for (let i = 0; i < pending.length; i++) {
        n += this._chargePending(pending[i]);
      }
      this.session._unreadBytes -= n;
    }
  }

  _deliverData(buf) {
    const n = buf.length;
    if (n === 0) {
      return;
    } // an empty DATA frame carries no payload
    this._touchStreamTimer();
    this._recvUsed += n;
    if (this._decoder !== undefined) {
      // Arrival decodes at the door, node's push path with a decoder: queue holds characters from
      // here on. A chunk the decoder swallowed whole (split multi-byte sequence) produces no entry
      // and no event -- node's `chunk.length === 0` return -- and its octets are held against the
      // credit of the entry that finally comes out.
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
      this.session._unreadBytes += n + held;
      this._scheduleReadable();
      return;
    }
    if (this._isConsuming() && this._pending === null) {
      this._dataRead = true;
      this._release(n);
      // A flowing reader also gets a borrowed view when the slab is installed. A stream that opted
      // out takes its own copy before delivery, so the chunk stays valid after this callback
      // returns.
      if (this.session._ephemeralBuffers !== null && this.borrowBuffers === false) {
        const owned = Buffer.allocUnsafeSlow(buf.length);
        buf.copy(owned);
        this.emit('data', owned);
      } else {
        this.emit('data', buf);
      }
      return;
    }
    // Chunk is a view of a socket read or a buffer built for this frame alone; both outlive the
    // tick, so queue it. A consuming reader with a queue standing lands here too: resume()'s
    // delivery is scheduled, not synchronous (node's resume_ tick), arriving bytes must not
    // overtake buffered ones. With the slab installed a queued chunk would be overwritten by the
    // next read: a stream that opted out of borrowing takes an owned copy -- allocUnsafeSlow, not
    // allocUnsafe, whose pooled backing could be recycled while the application holds the chunk.
    // Default (no slab): no copy, node's stable buffers handed on.
    if (this.session._ephemeralBuffers !== null && this.borrowBuffers === false) {
      const owned = Buffer.allocUnsafeSlow(buf.length);
      buf.copy(owned);
      buf = owned;
    }
    if (this._pending === null) {
      this._pending = [];
    }
    this._pending.push(buf);
    this.session._unreadBytes += n;
    // readable-mode arrival: the pull consumer learns about it through 'readable', not through the
    // bytes (node's needReadable/emitReadable).
    this._scheduleReadable();
  }

  _abortError() {
    return abortError();
  }

  _createIterator(options) {
    return createStreamIterator(this, options);
  }
}

// node wraps the whole method in util.deprecate, so the warning fires once per process with this
// exact message -- typo included, byte-identical to internal/http2/core.js:2620 (DEP0194).
Http2Stream.prototype.priority = deprecate(
  Http2Stream.prototype.priority,
  'http2Stream.priority is longer supported after priority signalling was deprecated in RFC 9113',
  'DEP0194');

module.exports = { Http2ServerStream: Http2Stream };

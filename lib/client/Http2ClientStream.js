// Http2ClientStream: stream from `session.request()`. Mirrors `ClientHttp2Stream`
// in node's bundled internal/http2/core.js. Hand-written on lib/Http2Stream.js base
// (server's option-A shape), not a Duplex: #41 (server +1.19 us/req at 0 B, x1.54)
// and #42 (client 0 B arm x0.868 of Duplex, 16 KiB/256 KiB/upload x0.94-0.98) in
// OPTIMIZATION.md -- bounded win, surface ported below rather than dropped.
//  * extends `stream.Stream`, `allowHalfOpen` observable true: ending request body
//    does not close response; `req.pipe(...)` / `for await` work;
//  * protocol work (DATA framing, flow control, HPACK) belongs to the session,
//    not here: this file moves bytes and emits 'response', 'trailers', 'close',
//    'error', informational 'headers'.
//
// Deliberate divergences from node's Duplex:
//  * `read()` = howMuchToRead/fromList (readable.js): no argument drains the queue
//    as one chunk; finite ask gathers, splits by slicing (view, never a copy). NOT
//    reproduced: watermark prefetch -- no maybeReadMore, queue grows only from wire.
//    Reproduced: split multibyte decode after gather (fromList's order); mid-char EOF
//    tail queued for pull-mode as node's onEofChunk pushes it, 'readable' wake one
//    tick late (readable.js emitReadable) -- the one path queuing inside read(),
//    before the consumer's waiter registered.
//  * Backpressure = queue length, not highWaterMark arithmetic: write() false while
//    parked/queued, 'drain' once on empty. `writableLength`/`writableBuffer` = queued
//    octets; `bufferSize` adds `_pending` remainder (write-through), node's nghttp2
//    queue location (core.js:2215, writeQueueSize + writableLength).
//  * `cork()`/`uncork()` counting stubs, as server; cross-tick Writable.cork deferral
//    a known divergence (test/cork-parity.test.js).
//  * `once('data')` does not flip flowing (server on() gap); `on('data')` does.
//  * destroy() defers teardown one tick; 'error' then 'close' from that tick, not the
//    destroy chain. Forced EOF on a flowing consumer in that tick, before 'close'
//    (push(null) inside _destroy, endReadable ahead of the chain).
//  * setEncoding decodes at delivery, not push() time: every 'data' and every read()
//    past the call yields decoded strings, split char never emits '', tail at EOF is
//    U+FFFD (measured against node).
//  * `endAfterHeaders` false on requests: node sets it only for an inbound stream
//    whose HEADERS carried END_STREAM (core.js onSessionHeaders); PUSH_PROMISE cannot
//    carry that flag (RFC 9113 6.6), so it never reads true. h2lean's record lives in
//    `_endOnHeaders`, read by the pump to suppress an empty trailing DATA.
//  * `state`, `headRequest`, `close(code, callback)` are node's surface. Two
//    divergences on shapes node observes but h2lean cannot produce: one loop turn of
//    state:1/weight:0/localWindowSize:0 between request() and first flush (HEADERS
//    framed inside the call here, so the getter reports post-HEADERS state);
//    `state.localWindowSize` shrinks when DATA ARRIVES, not on app consume (node
//    consumes in nghttp2_session_consume at delivery), so an unread body counts --
//    the client's no-partial-credit shape, also in lib/server/compat.js. close()
//    before connect parks the code; session submits RST_STREAM after queued HEADERS
//    (node's finishCloseStream shape).
//
// Ported surface below -- pipe()/unpipe() (Readable.prototype.pipe port, not legacy
// base pipe), push(), compose(), wrap(), [Symbol.asyncIterator] with fourteen
// helpers, setTimeout(), priority() -- member-by-member from lib/Http2Stream.js,
// measured against live node servers across majors (test/duplex-surface.test.js,
// test/pipe-parity.test.js).
'use strict';


const { Duplex, finished, addAbortSignal, destroy: destroyStream } = require('node:stream');
const { inspect, deprecate } = require('node:util');
const { NO_ERROR, CANCEL, INTERNAL_ERROR, PROTOCOL_ERROR, ST_OPEN, ST_HALF_CLOSED_LOCAL } = require('../frames');
const { requestView, responseContentLength } = require('../headers');

// node's Http2Stream sets no highWaterMark: machinery defaults -- 16384 on node 20,
// 65536 from 22 on (measured on live streams of all four majors, equal to
// `new Readable()/.writable().<side>HighWaterMark`; lib/Http2Stream.js carries the
// same constants for the server).

// node's request() destroys an aborted stream with an internal AbortError instance
// (core.js:1920 `stream.destroy(new AbortError(undefined, { cause: signal.reason }))`);
// _destroy tests `err instanceof AbortError` (core.js:2516), not err.name. Measured on
// a live client against a raw peer: signal path frames RST_STREAM(8), rstCode 8; a
// plain Error merely *named* 'AbortError' frames RST_STREAM(2), rstCode 2. A class
// keeps them apart; message, name, code and cause-only-when-defined are
// internal/errors AbortError's.
class AbortError extends Error {
  constructor(reason) {
    super('The operation was aborted');
    this.name = 'AbortError';
    this.code = 'ABORT_ERR';
    if (reason !== undefined) {
      this.cause = reason;
    }
  }
}

// Parked end() callback when the app passed none: the pump branches on
// `_finalCb !== null` and _writableDone calls it, so the slot needs a callable even
// with nothing to answer. One shared closure, never per-stream.
const EMPTY_CB = () => {};

// --- the async-iteration machinery ---------------------------------------------
// From lib/Http2Stream.js: node's internal/streams/readable.js:1552-1805
// (streamToAsyncIterator/createAsyncIterator) and internal/streams/operators, read
// from the binary in the same session as the measurements. One adaptation in
// finalize(): the server calls its internal destroy entry with the derived pair;
// here destroy(err) is the measured client route -- AbortError reaches _destroyBody
// and derives RST_STREAM(CANCEL) (client-destroy-code.test.js pins the transcript).

// %AsyncIteratorPrototype% in V8: the function's .prototype is an INSTANCE of the
// shared async-generator prototype, so the intrinsic with
// [Symbol.asyncIterator]/[Symbol.asyncDispose] and no own methods sits TWO levels up.
// Identity verified against a live node v26 iterator; one getPrototypeOf lands on the
// generator prototype instead. Node's iterator is NOT this shape on every major: 22
// and 24 return a real async-generator instance whose proto has no own keys. The
// intrinsic is the only anchor stable across majors; dependent behaviour
// ([Symbol.asyncIterator] resolves through the chain, self-identical) is verified per
// major. Exact proto identity is unportable.


// node's pair in every operator: validateObject(options) then
// validateAbortSignal(options.signal).


// node's toIntegerOrInfinity (operators:298): Number coercion per the
// iterator-helpers proposal, then the range refusal.

// node's createAsyncIterator (readable.js:1576): next fast path, queue behind an
// inFlight request, return/throw draining through the same pump. Wake is 'readable'
// (emitReadable, same coalescing); end verdict from the error/end/close trio standing
// in for eos(stream, { writable: false }).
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
    // node's eos(stream, { writable: false }, cb), adapted: handlers record the
    // FIRST verdict and wake the pump (node's once-wrapped callback suppresses the
    // rest -- 'end' then destroy(err) is swallowed on node, measured on a live client).
    // LISTENERS stay attached until finalize's detach branch: node's eos keeps its
    // 'error' handler through teardown, so destroy racing a natural end is not an
    // unhandled 'error'. Close with neither end nor error is eos's
    // ERR_STREAM_PREMATURE_CLOSE ('Premature close', internal/errors,
    // --expose-internals).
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
    // eos settles immediately when the stream ALREADY reached its verdict at
    // start() (end-of-stream.js:158-166): getEosOnCloseError -- tracked error FIRST,
    // then ERR_STREAM_PREMATURE_CLOSE for an unfinished readable (eos created with
    // writable:false, so that side is never premature here), else clean. Ended but
    // not closed does not settle early: 'end' only records readableFinished, verdict
    // waits for 'close'. Measured on live node v26.12.1: second iterator over an
    // ended-and-closed GET answers {done:true}; every() after some() rejects the
    // ABORT_ERR the short-circuit's destroyer handed to destroy().
    if (stream._destroyFlag === true || stream._closed === true) {
      if (stream._errored !== undefined) {
        stream._tick(() => settle(stream._errored));
      } else if (stream.readableEnded !== true) {
        stream._tick(() => settle(errorOf('ERR_STREAM_PREMATURE_CLOSE', 'Premature close')));
      } else {
        stream._tick(() => settle(null));
      }
    }
  }

  function finalize() {
    completed = true;
    // node's finalize (readable.js:1609) reads autoDestroy off state; Http2Stream
    // fixes it false (core.js:2132), so the second clause reduces to `error ===
    // undefined`: only a still-active return()/break destroys -- destroyer(stream,
    // null) on a not-finished stream is destroy(new AbortError()), core.js:2516 turns
    // it into RST CANCEL. Client destroy(err) derives that from AbortError; natural
    // end, errored end, destroyOnReturn:false only DETACH. Server: break -- destroyed
    // true, rstCode 8, aborted, error:ABORT_ERR, close; natural end -- stays false.
    if ((error || options?.destroyOnReturn !== false) && error === undefined) {
      stream.destroy(new AbortError());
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

// node's operators (internal/streams/operators): plain/async functions mirroring
// argument shapes, so synchronous validation (map('nope') throws ERR_INVALID_ARG_TYPE
// out of the call, measured) and promise-family rejections land where node puts them.
// Abort error is the client's own AbortError -- the one destroy() maps onto
// RST_STREAM(CANCEL).


// `sentHeaders`/`sentTrailers` and node's symbol state flags are plain fields, not
// the documented client surface. Inbound response/trailer objects node does not keep
// on the stream at all (events only, core.js emitStreamEvent) are prototype getters
// over the unbuilt field list, built at first read: no per-response allocations for a
// body-only client (#48 in OPTIMIZATION.md).
const { Http2Stream, errorOf, validateRstCode, ASYNC_ITERATOR_PROTO, noop,
  validateObjectArg, validateSignalArg, streamErrorOf, WRITABLE_HWM, writableChunk } =
  require('../Http2Stream');

class Http2ClientStream extends Http2Stream {
  constructor(session, id, _opts) {
    super();
    this.id = id;
    this.session = session;
    // Session's one tick route: node's queue or lib/fast-tick.js's batched pump
    // (#91 in OPTIMIZATION.md); see stream.js.
    this._tick = session._tick;
    // Per-stream flow-control state; connection window lives on the session. Both
    // start at the peer's advertised initial window (65535 until SETTINGS land), as
    // on the server. This value is the default: the session overwrites it with the
    // peer's number when the stream opens (RFC 9113 6.9.2), possibly later.
    this._sendWin = session.remoteSettings.initialWindowSize;
    this._recvUsed = 0;
    // Response content-length promise and body octets seen, for the END_STREAM check
    // below. _recvUsed cannot serve as the count: credit release resets it per batch.
    this._clPromised = -1;
    this._clReceived = 0;
    // Response status forbids a body (1xx, 204, 304): the session refuses inbound DATA before
    // its first octet reaches the app. nghttp2_http.c expect_response_body(); measured v26.15.0.
    this._bodyForbidden = false;
    // Not on the session's map until the request opens: queued behind a connecting
    // session or a concurrency slot reads {} from state and true from pending (node's
    // queued shape: pending true, id undefined). The id is reserved at request() time
    // -- the one queued-shape divergence, on the id, not pending.
    this._opened = false;
    // close() on a request with no wire id parks its reset here; the session submits
    // it in _openStream once the id is assigned (node's finishCloseStream waits for
    // 'ready', core.js:2113-2122).
    this._pendingCloseCode = undefined;
    // Whether the stream is in the session's _debt list (next credit pass visits it).
    // Declared here so every stream shares one V8 object shape; only
    // lib/client/Http2ClientSession.js reads or writes it.
    this._debtMarked = false;
    // Bytes the application has written but that flow control has not yet let us
    // frame; kept by reference so a stalled upload costs no copy.
    this._pending = null;
    this._pendingOff = 0;
    this._writeCb = null;
    this._writeCbArg = undefined;
    this._finalCb = null;
    // Writable half's queue: chunks behind the one in `_pending`, plus end()
    // bookkeeping node keeps in _writableState. Each chunk is followed by its
    // callback in the same array, not in a pair object.
    this._wq = null;
    // Write-queue trampoline: _pump frames one chunk and calls back into _driveW;
    // a flat loop, not recursion (~1700 queued writes overflowed the stack;
    // 4000 writes in node). #93 in OPTIMIZATION.md.
    this._driveWActive = false;
    this._driveAgain = false;
    this._endQueued = false; // node's _writableState.ending; `aborted` reads it
    this._endCb = undefined;
    this._needDrain = false;
    this._finishScheduled = false;
    // Three stubs the session pokes: `_writableState.finished` settled synchronously
    // on the push path (client-session.js; node at 'stream'), `errorEmitted` for
    // captureRejection routing, `decodeStrings` at node's false. Small objects, not
    // the machinery's two large ones -- the remaining saving.
    this._writableState = { finished: false, errorEmitted: false, decodeStrings: false };
    this._readableState = { errorEmitted: false };
    // Whether request HEADERS are committed to the outbound queue. _pump() returns
    // early until true, so a write() before 'connect' (or before the queued request is
    // framed) cannot put DATA ahead of HEADERS -- nghttp2 reads that as INTERNAL_ERROR.
    this._headersSent = false;
    // Whether the request message is over. `endAfterHeaders` is the GET case: HEADERS
    // carried END_STREAM, so the parked `_finalCb` must not produce an empty DATA.
    this._endSent = false;
    this.endAfterHeaders = false;
    // Request-side record that HEADERS carried END_STREAM. Public `endAfterHeaders`
    // is node's flag, only inbound streams get it (header above); the pump reads THIS
    // one (client-session.js).
    this._endOnHeaders = false;
    // The readable half has seen END_STREAM (server finished the response body).
    this._remoteEnded = false;
    // Opt-in borrowed-buffer contract for inbound DATA. Inherits the session's slab;
    // app may set it synchronously before first DATA. true = view of the slab, valid
    // only until the read callback returns (next read overwrites it); false = copied
    // with allocUnsafeSlow before delivery. No slab installed: setting this has no effect.
    this.borrowBuffers = session._ephemeralBuffers !== null;
    // Hand-written readable half: flowing emits synchronously, paused buffers.
    // undefined until the readable side is touched -- node's tri-state flowing
    // (readable.js:1901), read by the readableFlowing getter.
    this._flowing = undefined;
    this._rbuf = null;
    // the deferred 'readable' wake guard (node's kEmittedReadable coalescing)
    this._readableScheduled = false;
    // setEncoding() state: null (octets) or the StringDecoder chunks run through at
    // delivery. Construction is the validation: an unknown name throws
    // ERR_UNKNOWN_ENCODING with StringDecoder's message, as node's
    // readable.setEncoding does (measured on live node).
    this._decoder = null;
    this._encoding = null;
    // EOF known to the readable half, and whether 'end' was delivered. node's
    // endEmitted flips at emission, not scheduling: `readable`/`readableEnded` read
    // the delivered flag, the internal end machinery the scheduled one.
    this._rEof = false;
    this._endEmitted = false;
    this._endDelivered = false;
    // node's readableDidRead is the dataEmitted bit (readable.js:1857): true
    // once any delivery of octets happened.
    this._dataRead = false;
    // node's STREAM_FLAGS_ABORTED, exposed through the `aborted` getter
    // (internal/http2/core.js:2289). Set once, by the reset that found the writable
    // half still open; closeStream guards the event on it.
    this.aborted = false;
    // The peer reset this stream. nghttp2 refuses DATA and HEADERS on a closed
    // stream, so _pump must settle the writable half without framing.
    this._reset = false;
    // node keeps rstCode in C-side state, initialised NGHTTP2_NO_ERROR
    // (internal/http2/core.js:2152): a stream closed without a reset reports 0 -- the
    // upstream max-reserved-streams test reads exactly that. closeStream overwrites
    // it with the close code (peer, refusal or destroy derivation below).
    this.rstCode = 0;
    // node's STREAM_FLAGS_CLOSED (core.js:2074, set by closeStream): lets _destroy tell
    // "wire life already ended with a code" from "this destroy ends it first" -- the
    // former keeps rstCode, the latter derives a code from error and session
    // (core.js:2512). Public `closed` getter reads it.
    this._closed = false;
    this.headersSent = false; // node flips this once HEADERS are sent
    // What request() was given, for the sentHeaders getter below. node keeps the caller's
    // map as kRawHeaders and folds it on the first read (internal/http2/core.js:2225).
    this._sentSrc = undefined;
    this._sentView = undefined;
    this.sentStatus = null;
    this.responseEmitted = false;
    // Session-set for a PUSH_PROMISE stream: the first final response block emits
    // 'push' instead of 'response' (node's event model, measured v26.12.1).
    this._pushed = false;
    // Response/trailer objects built at first read, not when the block arrives (getters
    // below). Slots start undefined so the object shape is stable from construction.
    this._respFields = undefined;
    this._respFcount = 0;
    this._respSensitive = undefined;
    this._responseObject = undefined;
    this._trailerFields = undefined;
    this._trailerFcount = 0;
    this._trailerSensitive = undefined;
    this._trailersObject = undefined;
    // session.request() sets this when the app passed waitForTrailers: the last DATA
    // does not carry END_STREAM; 'wantTrailers' fires and the app is expected to call
    // sendTrailers() (or close()). Matches node's STREAM_FLAGS_HAS_TRAILERS on a
    // client stream.
    this._waitForTrailers = false;
    // node's `state.trailersReady`; same rule as server: permission to call
    // sendTrailers() comes from the 'wantTrailers' callback, not the option. Node
    // defines sendTrailers() on the shared Http2Stream base (internal/http2/core.js),
    // so a client stream answers with the same three errors.
    this._trailersReady = false;
    // undefined until a trailer block is sent, the way node's kSentTrailers reads before
    // sendTrailers() (measured on a live node client); the server stream's field is the same.
    this.sentTrailers = undefined;
    // Hand-written halves' destroy bookkeeping. allowHalfOpen stays observable:
    // ending the request body never closes the response half; auto-close (node's
    // autoDestroy) waits for both halves, as the machinery does.
    this.allowHalfOpen = true;
    this._destroyFlag = false;
    this._defaultEnc = 'utf8';
    this._corked = 0;
    // Slot the public `errored` getter reads: the Error the teardown carries, set
    // when destroy runs with one (destroy.js checkError), not when the event fires.
    this._errored = undefined;
    // The pipe surface's bookkeeping (node's Readable.prototype.pipe port): the
    // destinations and the await-drain record, both read by pipe/unpipe below.
    this._pipes = null;
    this._awaitDrain = null;
    // Assigned by the session right after construction: the origin the request
    // goes to (421 answers prune it from session.originSet) and node's kSID.
    this._origin = undefined;
    this._sid = 0;
  }

  get sentHeaders() {
    // PUSH_PROMISE stream has neither kSentHeaders nor kRawHeaders, so node's getter
    // answers undefined (core.js:2226; measured on live node client). request() with
    // no headers argument is not that case: node prepares `{}` and resolves the four
    // pseudo-headers out of it (core.js:1871-1878).
    if (this._pushed) {
      return undefined;
    }
    if (this._sentView === undefined) {
      this._sentView = requestView(this._sentSrc, this.session._scheme, this.session._authority);
    }
    return this._sentView;
  }

  get responseHeaders() {
    if (this._responseObject !== undefined) {
      return this._responseObject;
    }
    const fields = this._respFields;
    if (fields === undefined) {
      return undefined;
    }
    const o = this.session._toObject(fields, this._respFcount, this._respSensitive);
    // nghttp2_http.c:348-362 returns NGHTTP2_ERR_REMOVE_HTTP_HEADER for a 204's
    // content-length of 0, so node's header callback never adds the field to the
    // response object. A 304 keeps it, and a nonzero 204 promise is refused at
    // HEADERS (both measured against a raw peer on node v26.15.0).
    if (this.sentStatus === 204) {
      delete o['content-length'];
    }
    this._respFields = undefined;
    this._respSensitive = undefined;
    this._responseObject = o;
    return o;
  }

  get trailers() {
    if (this._trailersObject !== undefined) {
      return this._trailersObject;
    }
    const fields = this._trailerFields;
    if (fields === undefined) {
      return null;
    }
    const o = this.session._toObject(fields, this._trailerFcount, this._trailerSensitive);
    this._trailerFields = undefined;
    this._trailerSensitive = undefined;
    this._trailersObject = o;
    return o;
  }

  write(chunk, encoding, cb) {
    if (typeof encoding === 'function') {
      cb = encoding; encoding = undefined;
    }
    if (this._endQueued || this._endSent || this._destroyFlag) {
      // write after end answers ERR_STREAM_WRITE_AFTER_END through the callback and
      // errorOrDestroy -- destroys a LIVE stream, no-op on one already destroyed
      // (internal/streams/writable.js); after destroy the callback carries
      // ERR_STREAM_DESTROYED and nothing is emitted.
      const afterEnd = this._endQueued || this._endSent;
      const err = afterEnd
        ? errorOf('ERR_STREAM_WRITE_AFTER_END', 'write after end')
        : errorOf('ERR_STREAM_DESTROYED', 'Cannot call write after a stream was destroyed');
      if (cb !== undefined) {
        this._tick(cb, err);
      }
      if (afterEnd && !this._destroyFlag) {
        this.destroy(err);
      }
      return false;
    }
    const buf = writableChunk(chunk, encoding || this._defaultEnc);
    if (this._wq === null) {
      this._wq = [];
    }
    this._wq.push(buf);
    this._wq.push(cb);
    this._driveW();
    // Writable answers false only when buffered length reaches the high-water mark,
    // not whenever anything is parked: 4000 six-byte writes stay under 65536 and are
    // all accepted on node.
    const queued = this.writableLength +
      (this._pending === null ? 0 : this._pending.length - this._pendingOff);
    if (queued >= WRITABLE_HWM) {
      this._needDrain = true;
      return false;
    }
    return true;
  }

  end(chunk, encoding, cb) {
    if (typeof chunk === 'function') {
      cb = chunk; chunk = null;
    } else if (typeof encoding === 'function') {
      cb = encoding; encoding = null;
    }
    if (this._destroyFlag) {
      // node: end() after destroy() answers the callback with ERR_STREAM_DESTROYED
      // (internal/streams/writable.js) and changes nothing on the wire.
      if (cb !== undefined) {
        this._tick(cb, errorOf('ERR_STREAM_DESTROYED',
          'Cannot call end after a stream was destroyed'));
      }
      return this;
    }
    if (this._endQueued) {
      // node: end() on an ended writable is a no-op that still answers the
      // callback (internal/streams/writable.js end() -> writableEnded checks).
      if (cb !== undefined) {
        this._tick(cb);
      }
      return this;
    }
    // node's Writable.end flips ending here, before anything is sent -- even when
    // the body is still parked on window credit. 'aborted' reads it.
    this._endQueued = true;
    if (chunk != null) {
      const buf = writableChunk(chunk, encoding || this._defaultEnc);
      if (this._wq === null) {
        this._wq = [];
      }
      this._wq.push(buf);
      this._wq.push(undefined);
    }
    this._endCb = cb === undefined ? EMPTY_CB : cb;
    this._driveW();
    return this;
  }

  // nghttp2 discards a body queued when closeStream leaves the writable unfinished:
  // close(0) on a 1 MB body behind a 16384-octet window, captured frame by frame --
  // no DATA or END_STREAM follows, deferred reset never reaches the wire, the 'finish'
  // it waits for never arrives. Settle parked callbacks here: app is not left waiting
  // for bytes that will not go out.
  _dropQueuedBody() {
    this._pending = null;
    this._pendingOff = 0;
    this._wq = null;
    this._endSent = true;
    if (this._writeCb !== null) {
      this._writeCb = null;
      this._writeCbNT();
    }
    const final = this._finalCb;
    this._finalCb = null;
    if (final !== null) {
      final();
    }
    const end = this._endCb;
    this._endCb = undefined;
    if (end !== undefined) {
      end();
    }
  }

  // One function object for every in-flight write: the app callback travels in
  // `_writeCbArg`, not a fresh closure per chunk (named-NT pattern of
  // lib/Http2Stream.js, EMPTY_CB above). #93 in OPTIMIZATION.md.
  _writeCbNT() {
    const cb = this._writeCbArg;
    this._writeCbArg = undefined;
    if (cb !== undefined) {
      cb();
    }
    this._driveW();
    if ((this._wq === null || this._wq.length === 0) && this._pending === null &&
        this._needDrain) {
      this._needDrain = false;
      this._tick(() => {
        if (!this._destroyFlag) {
          this.emit('drain');
        }
      });
    }
  }

  _driveW() {
    if (this._pending !== null) {
      return;
    }
    if (this._driveWActive) {
      // The write callback re-enters from inside _pump. Mark the turn and let the
      // active loop frame the next chunk instead of growing the stack.
      this._driveAgain = true;
      return;
    }
    this._driveWActive = true;
    try {
      do {
        this._driveAgain = false;
        if (this._wq !== null && this._wq.length > 0) {
          const buf = this._wq.shift();
          const cb = this._wq.shift();
          this._pending = buf;
          this._pendingOff = 0;
          this._writeCbArg = cb;
          this._writeCb = this._writeCbNT;
          this.session._pump(this);
          continue;
        }
        if (this._endQueued && this._finalCb === null && !this._endSent) {
          this._finalCb = this._endCb;
          this._endCb = undefined;
          this.session._pump(this);
        }
      } while (this._driveAgain && this._pending === null);
    } finally {
      this._driveWActive = false;
      this._driveAgain = false;
    }
  }

  _writableDone() {
    this._endSent = true;
    const cb = this._finalCb;
    if (cb !== null) {
      this._finalCb = null; cb();
    }
    // 'finish' fires only for an end() accepted on a live writable. Teardown routes
    // end a destroyed stream: app destroy with closeStream in the destroy chain gives
    // 'close', no 'finish' (client-destroy-code.test.js 'an open request body'); an
    // inbound reset closes the writable before destroy(), 'finish' fires for every
    // reset code (client-rst.test.js). The flag differs here -- framing is synchronous
    // in _closeStream -- so the decision is made here, not in the tick.
    if (!this._finishScheduled && !this._destroyFlag) {
      this._finishScheduled = true;
      this._tick(() => {
        this._writableState.finished = true;
        this.emit('finish');
        this._maybeAutoClose();
      });
    }
  }

  setEncoding(encoding) {
    this._setEncoding(encoding, encoding);
    return this;
  }

  _deliverData(buf) {
    this._remoteEnded = false;
    // Session can hand over empty DATA (_onDataFrame delivers buf.subarray(p, p + l)
    // even at l === 0); node's push() is a no-op for an empty buffer, so no 'data'
    // reaches the app -- the hand-written half drops it explicitly.
    if (this._destroyFlag || buf.length === 0) {
      return;
    }
    this._clReceived += buf.length;
    // With a slab installed, a queued or emitted chunk would be overwritten by the
    // next read. Opted-out streams take an owned copy: allocUnsafeSlow, not allocUnsafe
    // (pooled backing store could be recycled while the app holds the chunk). At the
    // default (no slab) nothing is copied; node's stable buffers are handed on.
    if (this.session._ephemeralBuffers !== null && this.borrowBuffers === false) {
      const owned = Buffer.allocUnsafeSlow(buf.length);
      buf.copy(owned);
      buf = owned;
    }
    if (this._flowing === true) {
      const d = this._decoder;
      if (d !== null) {
        const s = d.write(buf);
        if (s.length !== 0) {
          this._dataRead = true;
          this.emit('data', s);
        }
        return;
      }
      this._dataRead = true;
      this.emit('data', buf);
      return;
    }
    if (this._rbuf === null) {
      this._rbuf = [];
    }
    this._rbuf.push(buf);
    this.emit('readable');
  }

  read(n) {
    if (n === undefined) {
      n = NaN;
    } else if (!Number.isInteger(n)) {
      n = Number.parseInt(n, 10);
    }
    if (this._destroyFlag) {
      return null;
    }
    const rbuf = this._rbuf;
    let ret = null;
    if (rbuf !== null && rbuf.length > 0 && (Number.isNaN(n) || n > 0)) {
      const first = rbuf.shift();
      if (typeof first === 'string') {
        // the decoder tail _scheduleEnd queued: already decoded, never merged
        ret = first;
      } else if (Number.isNaN(n)) {
        // node's no-argument read() drains the whole queue as one chunk:
        // howMuchToRead(undefined) answers state.length and fromList concats
        if (rbuf.length === 0) {
          ret = first;
        } else {
          const parts = [first];
          while (rbuf.length > 0) {
            parts.push(rbuf.shift());
          }
          ret = parts.length === 1 ? first : Buffer.concat(parts);
        }
      } else if (first.length > n) {
        // Whole-first-chunk slice: a view of the buffer the session read off the
        // socket, never a copy (AGENTS.md 5: an issued buffer stays valid under app).
        rbuf.unshift(first.subarray(n));
        ret = first.subarray(0, n);
      } else if (first.length === n || rbuf.length === 0 ||
                 typeof rbuf[0] === 'string') {
        ret = first;
      } else {
        // node's fromList gathers n octets across queue entries
        const parts = [first];
        let got = first.length;
        while (got < n && rbuf.length > 0 && typeof rbuf[0] !== 'string') {
          const next = rbuf.shift();
          if (got + next.length <= n) {
            parts.push(next);
            got += next.length;
          } else {
            parts.push(next.subarray(0, n - got));
            rbuf.unshift(next.subarray(n - got));
            got = n;
          }
        }
        ret = parts.length === 1 ? first : Buffer.concat(parts);
      }
      const d = this._decoder;
      if (d !== null && typeof ret !== 'string') {
        // decoder tail from _scheduleEnd arrives as a string -- the only string in
        // the queue -- and must not be decoded again
        ret = d.write(ret);
        // Partial multibyte char at queue head: node's fromList keeps pulling until
        // it has a string, so this read() cannot answer '' -- the queue drains through
        // the decoder (decode after the gather, as fromList decodes the concat).
        while (ret.length === 0 && rbuf.length > 0) {
          ret = d.write(rbuf.shift());
        }
        if (ret.length === 0) {
          ret = null;
        }
      }
      if (ret !== null) {
        this._dataRead = true;
        this.emit('data', ret);
      }
    }
    if ((this._rbuf === null || this._rbuf.length === 0) && this._rEof === true) {
      // the tail of node's read(): the queue drained at a known EOF -- end-of-stream
      this._scheduleEnd();
    }
    return ret;
  }

  _scheduleEnd(force) {
    if (this._endEmitted || (this._destroyFlag && force !== true)) {
      return;
    }
    // Decoder tail node's onEofChunk delivers before 'end': octets a partial multibyte
    // char held become the replacement character (measured: StringDecoder.end() at
    // mid-char EOF answers '\uFFFD'). node queues the tail -- pull-mode reads it as a
    // chunk, 'end' waits behind it; a flowing consumer gets one more 'data'.
    if (this._decoder !== null) {
      const tail = this._decoder.end();
      if (tail.length !== 0) {
        if (this._flowing === true) {
          this._dataRead = true;
          this.emit('data', tail);
        } else {
          if (this._rbuf === null) {
            this._rbuf = [];
          }
          // already decoded: read() must not run it through the decoder again
          this._rbuf.push(tail);
          // onEofChunk push lands the tail in the queue; 'readable' fires on the NEXT
          // tick (readable.js emitReadable, kEmittedReadable coalescing). Wake must not
          // be synchronous: this path queues inside read(), before the consumer's
          // waiter (iterator's promise executor) registered, so a sync emit is lost.
          if (this._readableScheduled !== true) {
            this._readableScheduled = true;
            this._tick(() => {
              this._readableScheduled = false;
              if (this._destroyFlag || this._flowing === true ||
                  this.listenerCount('readable') === 0) {
                return;
              }
              if (this._rbuf === null || this._rbuf.length === 0) {
                return;
              }
              this.emit('readable');
            });
          }
          return;
        }
      }
    }
    this._endEmitted = true;
    this._tick(() => {
      // endReadableNT emits 'end' only while the readable half never errored
      // (internal/streams/readable.js:2145, kErrored in the state mask): destroy(err)
      // between schedule and tick suppresses the queued 'end'. Without the delivery
      // check an iterator's settle(null) outruns the destroy's 'error' pair and a
      // mid-teardown helper answers a clean done (some/every on node v26.12.1: every()
      // rejects ABORT_ERR).
      if (this._errored !== undefined || this._endDelivered === true) {
        return;
      }
      this._endDelivered = true;
      this.emit('end');
      this._maybeAutoClose();
    });
  }

  // Wire END_STREAM arrives inside node's socket read (onStreamClose calls
  // stream.read(0)), so RST_STREAM in the same batch is reported after 'end'. h2lean
  // queues 'end' on a tick; flush it when the reset arrives, or 'aborted' inverts the
  // pair. The scheduled tick then sees _endDelivered and delivers nothing twice.
  _flushWireEnd() {
    if (this._endEmitted === true && this._endDelivered !== true) {
      this._endDelivered = true;
      this.emit('end');
      this._maybeAutoClose();
    }
  }

  // node's nghttp2 checks a received response's content-length promise when END_STREAM
  // lands: a short body is a per-stream PROTOCOL_ERROR -- RST_STREAM on the wire, no
  // 'end', ERR_HTTP2_STREAM_ERROR on the stream, session stays up. Measured on node
  // v26.15.0 against a raw peer and against a node server. The sending half is not
  // checked on either role (a server may end a body short of its promise), so this only
  // runs on the receive path.
  _shortBody(promised) {
    if (promised < 0 || this._clReceived >= promised) {
      return false;
    }
    this.session.rstStream(this.id, PROTOCOL_ERROR);
    this._onRst(PROTOCOL_ERROR);
    return true;
  }

  _wireEnd() {
    if (!this._shortBody(this._clPromised)) {
      this._endRead();
    }
  }

  _endRead() {
    if (this._remoteEnded) {
      return;
    }
    this._remoteEnded = true;
    this._rEof = true;
    if (this._rbuf !== null && this._rbuf.length > 0) {
      // buffered octets a paused consumer has not pulled yet: 'end' waits for the
      // drain, the way node's push(null) parks the EOF behind the buffer.
      return;
    }
    // Empty queue at known EOF: node kicks the readable half -- onStreamClose calls
    // stream.read(0) on the client branch (internal/http2/core.js:641) -- so an
    // unconsumed response reaches 'end' (and auto-destroy's 'close' with writable
    // finished). A request never resumed -- upstream capture-rejection, empty 500 body
    // -- never closed without it (measured on live node).
    this._scheduleEnd();
  }

  push(chunk, encoding) {
    if (chunk === null) {
      // push(null) is EOF into the readable queue: silent when EOF is already known
      // (node's onEofChunk early return), parked behind the buffer like the wire's
      // END_STREAM (_endRead).
      if (this._rEof !== true && this._endEmitted !== true) {
        this._rEof = true;
        if (this._rbuf === null || this._rbuf.length === 0) {
          this._scheduleEnd();
        }
      }
      return false;
    }
    if (chunk === undefined) {
      // node's byte-mode chain lets undefined fall past the type error into the
      // empty-chunk branch: no queueing, no event.
      return true;
    }
    let buf = chunk;
    if (typeof buf === 'string') {
      buf = Buffer.from(buf, encoding || 'utf8'); // the readable side keeps its own 'utf8'
    } else if (buf instanceof Buffer) {
      // keep
    } else if (ArrayBuffer.isView(buf)) {
      buf = Buffer.from(buf.buffer, buf.byteOffset, buf.byteLength);
    } else {
      this.destroy(errorOf('ERR_INVALID_ARG_TYPE',
        'The "chunk" argument must be of type string or an instance of Buffer, ' +
        'ArrayBufferView, or DataView'));
      return false;
    }
    if (buf.length === 0) {
      return true;
    }
    if (this._rEof === true || this._endDelivered === true) {
      const err = errorOf('ERR_STREAM_PUSH_AFTER_EOF', 'push() after EOF');
      if (!this._destroyFlag) {
        // errorOrDestroy destroys via autoDestroy: 'error' then 'close' on the next
        // ticks, the same route write-after-end takes in write() above.
        this.destroy(err);
      }
      return false;
    }
    if (this._destroyFlag || this._readableState.errorEmitted === true) {
      return false; // node: kDestroyed|kErrored is the silent false
    }
    if (this._flowing === true) {
      const d = this._decoder;
      if (d !== null) {
        const s = d.write(buf);
        if (s.length !== 0) {
          this._dataRead = true;
          this.emit('data', s);
        }
        return true;
      }
      this._dataRead = true;
      this.emit('data', buf);
      return true;
    }
    if (this._rbuf === null) {
      this._rbuf = [];
    }
    this._rbuf.push(buf);
    this.emit('readable');
    return true;
  }

  pause() {
    this._flowing = false;
    return this;
  }

  resume() {
    if (this._flowing !== true) {
      this._flowing = true;
      const rbuf = this._rbuf;
      if (rbuf !== null && rbuf.length > 0) {
        // resume() flips flowing synchronously; delivery runs on the kResumeScheduled
        // next tick (readable.js).
        this._tick(() => {
          if (this._flowing === true && !this._destroyFlag) {
            this._flushBuffered();
          }
        });
      }
    }
    return this;
  }

  isPaused() {
    return this._flowing === false;
  }

  _flushBuffered() {
    const rbuf = this._rbuf;
    const d = this._decoder;
    while (this._flowing === true && !this._destroyFlag && rbuf !== null &&
           rbuf.length > 0) {
      let s = rbuf.shift();
      if (d !== null && typeof s !== 'string') {
        s = d.write(s);
        if (s.length === 0) {
          continue;
        }
      }
      this._dataRead = true;
      this.emit('data', s);
    }
    if (this._flowing === true && !this._destroyFlag &&
        (this._rbuf === null || this._rbuf.length === 0) && this._rEof === true) {
      this._scheduleEnd();
    }
  }

  on(name, fn) {
    if (name === 'data' && this._flowing !== true && !this._destroyFlag) {
      this._flowing = true;
      const rbuf = this._rbuf;
      if (rbuf !== null && rbuf.length > 0) {
        this._tick(() => {
          if (this._flowing === true && !this._destroyFlag) {
            this._flushBuffered();
          }
        });
      }
    }
    return super.on(name, fn);
  }

  _maybeAutoClose() {
    if (this._destroyFlag || this._endEmitted !== true || this._endSent !== true) {
      return;
    }
    this.destroy();
  }

  _closeStream(code, errored) {
    this._closed = true;
    this.rstCode = code;
    if (!this.writableEnded) {
      if (!this.aborted) {
        this.aborted = true;
        this.emit('aborted');
      }
      // closeStream calls end() in both routes; the machinery decides if it takes
      // effect: clean destroy accepts it -- writableEnded true afterwards
      // (client-destroy-code.test.js 'an open request body') -- errored destroy refuses
      // it like end() on an errored stream answering ERR_STREAM_DESTROYED without
      // setting ending, writableEnded false ('an open request body and an error').
      // 'aborted' fires in both.
      if (errored !== true) {
        this._endQueued = true;
        // closeStream ends the writable with no app callback: the machinery's
        // end(undefined) parks a nop settled by _writableDone -- park the same EMPTY_CB
        // here, or _driveW promotes undefined into _finalCb and the pump crashes.
        this._endCb = EMPTY_CB;
        this._driveW();
      }
    }
  }

  _onRst(code) {
    this._reset = true;
    this._closeStream(code);
    // NO_ERROR is a clean end, not a reset that discards: node pushes null, destroys
    // on 'end' ("Preserve buffered reads after a clean reset"), so 'end' fires once the
    // body is consumed. An unconsumed body keeps the stream open on node too -- no
    // 'close' until a read (measured) -- parity, not an invented leak.
    if (code === NO_ERROR && this.readable) {
      this._endRead();
      this.once('end', () => this.destroy());
      return;
    }
    this.destroy();
  }

  destroy(err) {
    if (this._destroyFlag) {
      // streams.destroy() silently drops an error handed to an already-destroyed
      // stream (internal/streams/destroy.js)
      return;
    }
    this._destroyFlag = true;
    // destroy() runs _destroy inline (internal/streams/destroy.js:49): destroyed flag,
    // RST and forced EOF settle before the next await. Deferring the body made a
    // microtask-resumed return() read rstCode before teardown reached the wire, a
    // shape node does not have.
    this._destroyBody(err);
  }

  _destroyBody(err) {
    const session = this.session;
    const sessionCode = session.goawayCode || session._destroyCode;
    let code = this._closed ? this.rstCode : sessionCode;
    if (err != null) {
      if (sessionCode) {
        code = sessionCode;
      } else if (err instanceof AbortError) {
        code = CANCEL;
      } else {
        code = INTERNAL_ERROR;
      }
    }
    // Error the teardown carries: caller's own or synthesized from the code. Derived
    // ahead of closeStream on purpose: the machinery decides there whether end() takes
    // effect, so closeStream needs the verdict, not just the code.
    const verdict = err != null ? err
      : (code !== NO_ERROR && code !== CANCEL ? streamErrorOf(code) : null);
    if (!this._closed) {
      this._closeStream(code, verdict != null);
      // A stream the session never opened has no id on the wire: rstStream finds nothing
      // and submits nothing, which is node's kNoRstStream for a pending stream.
      session.rstStream(this.id, code);
    }
    // _destroy pushes null unconditionally, after closeStream, before the handle goes;
    // 'end' is delivered only when the stream did not error (errored destroy errors the
    // readable half, endReadableNT suppresses 'end'). Rule (client-rst.test.js,
    // client-fatal.test.js): NO_ERROR and CANCEL reach 'end', an error code does not --
    // "Preserve buffered reads after a clean reset"; CANCEL reset and destroy() with body
    // consumed report 'end' (measured v26.12.1),
    // fatal-frame teardown and destroy(err) end with the error/close pair only. 'end'
    // precedes 'close' (push(null) inside _destroy, endReadable ahead of the destroy
    // chain), so forced EOF is emitted in the same tick. node's unread DATA lives in
    // nghttp2's handle buffer, invisible to the JS readable until _read() pulls it
    // (core.js:2417 didRead): nobody-read means EMPTY JS buffer at push(null), 'end'
    // fires (measured: close(0) at the response tick reports aborted, finish, end,
    // close); only read-then-paused, with delivered bytes parked, keeps 'end' waiting
    // for a consumer that never comes. _dataRead is didRead. Extension bound to NO_ERROR
    // alone: node reaches onStreamClose's push(null) only through the NO_ERROR
    // else-branch (core.js:615-631); every other code, including CANCEL, destroys
    // directly and push(null) is a no-op -- close(8) on an unread body stops at
    // aborted+finish; never-read inbound CANCEL stays open (measured both stacks:
    // finish only, no close).
    if (verdict == null && this._rEof !== true && this._endEmitted !== true &&
        (this._flowing === true || (code === NO_ERROR &&
         (this._dataRead !== true || this._rbuf === null || this._rbuf.length === 0)))) {
      this._rEof = true;
      this._endEmitted = true;
      let tail = null;
      if (this._decoder !== null) {
        tail = this._decoder.end();
        if (tail.length !== 0) {
          this._dataRead = true;
        }
      }
      this._endDelivered = true;
      // Delivery rides _tick to land behind the 'finish' the teardown's writable end
      // scheduled: node's inbound-reset transcript is aborted, finish, then the
      // readable verdict (client-rst.test.js); a synchronous 'end' would invert the
      // pair now that destroy() runs its body inline.
      this._tick(() => {
        if (tail !== null && tail.length !== 0) {
          this.emit('data', tail);
        }
        this.emit('end');
      });
    }
    // Error/close pair is one nextTick behind the teardown body, as on node: onDestroy
    // schedules emitErrorCloseNT/emitCloseNT (internal/streams/destroy.js _destroy), so
    // destroy(err) arrives 'error' then 'close' on next ticks while flag and wire rst
    // are synchronous. Stays one tick: a test settling on the flag reads before the
    // events, as on node. Delivery rides the session's tick route, so a batched
    // session batches this close too. Session close bookkeeping runs here, before app
    // listeners, the order its old 'close' subscription had (#83 in OPTIMIZATION.md).
    if (verdict != null) {
      this._errored = verdict;
      this._readableState.errorEmitted = true;
      this._writableState.errorEmitted = true;
      this._tick(() => {
        this.emit('error', verdict);
        session._trackClose(this);
        this.emit('close');
      });
    } else {
      this._tick(() => {
        session._trackClose(this);
        this.emit('close');
      });
    }
  }

  close(code = NO_ERROR, callback) {
    validateRstCode(code, callback);
    if (this.closed) {
      return;
    }
    if (callback !== undefined) {
      this.once('close', callback);
    }
    const ending = this._endQueued === true;
    // A body written this turn is parked until flush, putting every HEADERS of a
    // burst ahead of every DATA (node's order). close(NO_ERROR) after end() still owes
    // it (upstream buffersize port reads all 600 octets before its two streams close):
    // release before the close drops the queue.
    if (this._bodyDeferred) {
      this.session._releaseBody(this);
    }
    this._closeStream(code);
    // submitRstStream (core.js:512) checks kHandle: a destroy() from the 'aborted'
    // event closeStream just emitted removes the handle before finishCloseStream, so
    // no RST_STREAM goes out. _destroyFlag is h2lean's handle-gone reading.
    if (this._destroyFlag) {
      return;
    }
    // finishCloseStream (core.js:2113) pushes EOF first, queues reset on 'ready' while
    // the handle is unassigned: HEADERS go out at connect, then RST_STREAM, app sees
    // 'end' before the error. Keep the stream in the connect queue, not destroyed here
    // -- a pending stream has no id to reset yet.
    if (!this._opened) {
      this._pendingCloseCode = code;
      this.push(null);
      return;
    }
    if (ending && this.writableFinished !== true && code === NO_ERROR) {
      this._dropQueuedBody();
      this.once('finish', () => {
        // A destroy() on this turn (or before this tick) is node's handle gone:
        // submitRstStream's guard then finds nothing to reset.
        if (!this._destroyFlag) {
          this.session.rstStream(this.id, code);
        }
        this._tick(() => this.destroy());
      });
      return;
    }
    this.session.rstStream(this.id, code);
    this._tick(() => this.destroy());
  }

  sendTrailers(trailers) {
    if (this._destroyFlag) {
      const err = new Error('The stream has been destroyed');
      err.code = 'ERR_HTTP2_INVALID_STREAM';
      throw err;
    }
    if (this.sentTrailers) {
      const err = new Error('Trailing headers have already been sent');
      err.code = 'ERR_HTTP2_TRAILERS_ALREADY_SENT';
      throw err;
    }
    if (!this._trailersReady) {
      const err = new Error(
        'Trailing headers cannot be sent until after the wantTrailers event is emitted');
      err.code = 'ERR_HTTP2_TRAILERS_NOT_READY';
      throw err;
    }
    // node drops the permission flag before touching the wire: a second sendTrailers()
    // hits ALREADY_SENT. Session builds the bytes and puts HEADERS+END_STREAM on the
    // wire for this stream id.
    this._waitForTrailers = false;
    this._trailersReady = false;
    this.session._sendTrailers(this, trailers);
    // node records a null-prototype copy, not the caller's map
    // (`headers = ObjectAssign({ __proto__: null }, headers)`;
    // `this[kSentTrailers] = headers`, internal/http2/core.js sendTrailers), once the
    // block is built -- a map the encoder refuses leaves sentTrailers unset on both.
    this.sentTrailers = Object.assign({ __proto__: null }, trailers);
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
    if (src._endDelivered === true) {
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
      // node's compose SKIPS non-streams in its loop ("TODO: add checks for non
      // streams" branch); the refusal comes from pipeline's `body` validation --
      // measured code ERR_INVALID_ARG_TYPE, not ERR_INVALID_ARG_VALUE.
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

    // node's pipeline([head, tail], onfinished): chain is this pipe; chain errors
    // reach onfinished as the pipeline callback takes them (the pipe's dest-side
    // teardown is already node's behaviour).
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
        err = new AbortError();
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

  priority() {
    if (this._destroyFlag) {
      throw errorOf('ERR_HTTP2_INVALID_STREAM', 'The stream has been destroyed');
    }
    // node's prototype method has no return statement; measured v26.12.1.
  }

  get destroyed() {
    return this._destroyFlag;
  }

  get closed() {
    return this._closed;
  }

  get pending() {
    return !this._opened;
  }

  get sentInfoHeaders() {
    return undefined;
  }

  get state() {
    if (this._destroyFlag || this._opened !== true) {
      return {};
    }
    return {
      state: this._endQueued ? ST_HALF_CLOSED_LOCAL : ST_OPEN,
      weight: 16,
      sumDependencyWeight: 0,
      localClose: this._endQueued ? 1 : 0,
      remoteClose: 0,
      localWindowSize: this.session.localSettings.initialWindowSize - this._recvUsed
    };
  }

  get headRequest() {
    return false;
  }

  get readable() {
    return this._destroyFlag !== true && this._readableState.errorEmitted !== true &&
      this._endDelivered !== true;
  }

  get readableEnded() {
    return this._endDelivered === true;
  }

  get readableAborted() {
    return (this._destroyFlag || this._errored !== undefined) &&
      this._endDelivered !== true;
  }

  get readableEncoding() {
    return this._encoding;
  }

  get readableLength() {
    const rbuf = this._rbuf;
    if (rbuf === null) {
      return 0;
    }
    let n = 0;
    for (let i = 0; i < rbuf.length; i++) {
      n += rbuf[i].length;
    }
    return n;
  }

  get readableBuffer() {
    return this._rbuf === null ? [] : this._rbuf.slice();
  }

  get writable() {
    return this._destroyFlag !== true && this._endQueued !== true &&
      this._errored === undefined;
  }

  get writableEnded() {
    return this._endQueued;
  }

  get writableLength() {
    const wq = this._wq;
    if (wq === null) {
      return 0;
    }
    let n = 0;
    for (let i = 0; i < wq.length; i += 2) {
      n += wq[i].length;
    }
    return n;
  }

  get writableBuffer() {
    if (this._wq === null) {
      return [];
    }
    const out = new Array(this._wq.length / 2);
    for (let i = 0; i < out.length; i++) {
      out[i] = this._wq[i * 2];
    }
    return out;
  }

  // bufferSize is writeQueueSize + writableLength (core.js:2215): the _pending
  // chunk is in our write queue, not already-written, so leaving it out undercounted
  // by one chunk (test/upstream/buffersize.test.js). _pendingOff is how much the
  // session framed.
  get bufferSize() {
    const pending = this._pending;
    return this.writableLength +
      (pending === null ? 0 : pending.length - this._pendingOff);
  }

  get writableNeedDrain() {
    return this._needDrain === true && this._destroyFlag !== true &&
      this._endQueued !== true;
  }

  get writableFinished() {
    return this._writableState.finished;
  }

  get errored() {
    return this._errored === undefined ? null : this._errored;
  }

  _onHeaders(status, fields, fcount, sensitive, end, flags) {
    if (status !== undefined && status >= 100 && status < 200 && !this.responseEmitted) {
      // nghttp2 refuses content-length on an informational block before node emits any
      // 'headers'/'continue' event: per-stream PROTOCOL_ERROR, session stays up (measured
      // against a raw peer, including a 100 with a matching final response).
      if (responseContentLength(fields, fcount) >= 0) {
        this.session.rstStream(this.id, PROTOCOL_ERROR);
        this._onRst(PROTOCOL_ERROR);
        return;
      }
      // A non-final 1xx expects a final response: nghttp2_http.c marks that state, and any
      // DATA before it is NGHTTP2_ERR_PROTO -- a session fatal on node (measured v26.15.0).
      this._bodyForbidden = true;
      // 1xx informational: node still emits 'headers' with :status, but its bare
      // 'continue' comes from a listener registered on 'headers' in the
      // ClientHttp2Stream constructor before any application listener
      // (core.js:3383,3387-3390). Emit it first so the user-visible order matches.
      const headers = this.session._toObject(fields, fcount, sensitive);
      // node's inbound emit carries frame flags as second argument and the flat
      // decoded field list as third (`emit(stream, event, obj, flags, headers)`,
      // internal/http2/core.js); the upstream sent-headers test asserts the flags
      // are a number, and the raw field list is in wire order.
      if (status === 100) {
        this.emit('continue');
      }
      this.emit('headers', headers, flags, fields);
    } else if (!this.responseEmitted) {
      // A HEAD response has no body to measure against the promise; the getter caches one
      // view per stream, so the check adds no per-response object.
      const head = !this._pushed && this.sentHeaders[':method'] === 'HEAD';
      const promised = responseContentLength(fields, fcount, status, head);
      // nghttp2_http.c rejects a content-length other than 0 on 204 as NGHTTP2_ERR_HTTP_HEADER:
      // node refuses the block before 'response', per-stream PROTOCOL_ERROR (measured v26.15.0).
      if (status === 204 && promised > 0) {
        this.session.rstStream(this.id, PROTOCOL_ERROR);
        this._onRst(PROTOCOL_ERROR);
        return;
      }
      // HEADERS that promise a body but end the message on the spot: nghttp2 refuses it
      // before node emits 'response' (measured against a raw peer), so the app sees only
      // error and close for that shape.
      if (end && this._shortBody(promised)) {
        return;
      }
      this.responseEmitted = true;
      this.sentStatus = status;
      this._clPromised = promised;
      this._bodyForbidden = status === 304 || status === 204;
      this._respFields = fields;
      this._respFcount = fcount;
      this._respSensitive = sensitive;
      // node passes raw HEADERS flags second, decoded flat field list third
      // (core.js: emit(stream, event, obj, flags, headers)): pseudo-headers, duplicates,
      // wire order, one array per response owned by the app. Session's field list is
      // that copy (own slice on decode, copy of the shared shape cache entry on a hit),
      // so it hands over directly.
      const event = this._pushed ? 'push' : 'response';
      if (this.listenerCount(event) > 0) {
        this.emit(event, this.responseHeaders, flags, fields);
      }
    } else {
      // A second final-status block after the response is the trailer block.
      this._trailerFields = fields;
      this._trailerFcount = fcount;
      this._trailerSensitive = sensitive;
      if (this.listenerCount('trailers') > 0) {
        this.emit('trailers', this.trailers);
      }
    }
    if (end) {
      this._wireEnd();
    }
  }

  _abortError() {
    return new AbortError();
  }

  _createIterator(options) {
    return createStreamIterator(this, options);
  }
}

// node wraps the method in util.deprecate: warning fires once per process with this
// exact message -- typo included, byte-identical to internal/http2/core.js:2620
// (DEP0194).
Http2ClientStream.prototype.priority = deprecate(
  Http2ClientStream.prototype.priority,
  'http2Stream.priority is longer supported after priority signalling was deprecated in RFC 9113',
  'DEP0194');

module.exports = { Http2ClientStream, AbortError };

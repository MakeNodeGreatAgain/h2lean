// EE VARIANT OF ClientHttp2Stream -- A MEASUREMENT VEHICLE, NOT A CANDIDATE.
// This file is the source of bench/client/duplex-ee-variant.patch: a wholesale
// replacement of lib/client/Http2ClientStream.js inside the patched copy under
// out/duplex-ee-variant/ (built and driven by bench/client/duplex-ee-ab.js).
//
// The question it exists to answer (OPTIMIZATION.md item 42's reopened hole):
// item 41 measured the Duplex *machinery* end-to-end on the server (+1.19 us/req
// at 0 B, x1.54) and item 42 measured only the client's *delivery path*, never
// the base class and never a 0 B case -- so the client-side share of the same
// construction cost was asserted, not measured. This variant removes the base
// class the same way the server variant added one: `extends Duplex` becomes
// `extends Stream` (the server's option-A shape, lib/Http2Stream.js) and every
// Duplex behaviour is re-implemented by hand.
//
// The session contract is untouched: every field lib/client/Http2ClientSession.js reads or
// writes (`_pending`, `_pendingOff`, `_writeCb`, `_finalCb`, `_headersSent`,
// `_endSent`, `_reset`, `_closed`, `rstCode`, `aborted`, `endAfterHeaders`,
// `_waitForTrailers`, `_writableState.finished`, `_readableState.errorEmitted`,
// ...) and every method it calls (`_onHeaders`, `_onData`, `_endRead`, `_onRst`,
// `_closeStream`, `_writableDone`, `destroy`, `end`, `sendTrailers`) keeps its
// name and its semantics. Flow-control credit is session-side (`_recvUsed`
// accumulated on arrival, released by the session's debt pass), so replacing
// `push()` changes no wire byte.
//
// Documented simplifications, with bias directions:
//  * `read()` returns the whole first chunk and splits it by slicing; no
//    cross-chunk byte merge, no 'readable' watermark arithmetic. A pull-mode
//    consumer can see chunk boundaries node would have merged (against the
//    variant); the decoder merge for a split multibyte char IS reproduced
//    (setEncoding, measured against node's push/read rules).
//  * No `[Symbol.asyncIterator]`, no map/filter/reduce pipeline helpers. Item
//    42 prices for-await at +13-22 us against the Duplex -- this vehicle
//    carries none of that cost, so a measured 0 B win is a floor for a real
//    candidate, not its price.
//  * `pipe()` is the legacy `Stream.prototype.pipe` over pause/resume; no
//    Readable-style 'pipe'/'unpipe' events and no multi-destination tracking.
//  * `cork()`/`uncork()` are counting stubs like the server's; the cross-tick
//    deferral stays a known divergence (pinned server-side by
//    test/cork-parity.test.js).
//  * destroy() defers the teardown one tick by hand; 'error' then 'close' fire
//    from that tick instead of the machinery's destroy chain. The forced EOF on
//    a flowing consumer is delivered in that same tick, before 'close', the
//    order the machinery produces (push(null) inside _destroy, endReadable
//    ahead of the destroy chain).
//  * Writable backpressure is the queue length, not node's highWaterMark
//    arithmetic: write() returns false while a chunk is parked or queued and
//    'drain' fires once when the queue empties.
//  * once('data') does not flip flowing -- the same gap the server's on()
//    override carries.
// Regenerate the patch after ANY edit to lib/client/Http2ClientStream.js or this file,
// then verify it still applies (the mutate-guards rule):
//   git diff --no-index lib/client/Http2ClientStream.js bench/client/duplex-ee-client-stream.js
//   # fix the two header paths to a/lib/client/Http2ClientStream.js b/lib/client/Http2ClientStream.js
//   # and save as bench/client/duplex-ee-variant.patch
'use strict';

const { Stream } = require('node:stream');
const { StringDecoder } = require('node:string_decoder');
const { NO_ERROR, CANCEL, INTERNAL_ERROR } = require('./frames');
const { requestView } = require('./headers');
const { errorOf, streamErrorOf } = require('./stream');

// node's request() destroys an aborted stream with an instance of the internal
// AbortError class (core.js:1920 `stream.destroy(new AbortError(undefined, { cause:
// signal.reason }))`), and _destroy tests `err instanceof AbortError` (core.js:2516) --
// not err.name. The distinction is observable: measured on a live node client against a
// raw peer, the signal path frames RST_STREAM(8) and reports rstCode 8, while a plain
// Error an application merely *names* 'AbortError' frames RST_STREAM(2) and reports
// rstCode 2. A class is what keeps the two apart here; the message, name, code and the
// cause-only-when-defined rule are internal/errors AbortError's.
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

// The parked end() callback when the application passed none: the session's pump
// branches on `_finalCb !== null` and _writableDone calls it, so the slot needs a
// callable even when there is nothing to answer. One shared closure, never per-stream.
const EMPTY_CB = () => {};

// `sentHeaders`/`sentTrailers` and the state flags node exposes through symbols
// are kept as plain fields here; they are not part of the documented client
// surface an application is expected to touch. The inbound response/trailer
// objects node does not keep on the stream at all (they pass through the events
// only, core.js emitStreamEvent) are prototype getters over the unbuilt field
// list: the object comes into being at the first read, which is what keeps a
// body-only client free of per-response allocations (OPTIMIZATION.md item 48).
class ClientHttp2Stream extends Stream {
  constructor(session, id, _opts) {
    super();
    this.id = id;
    this.session = session;
    // The session's one tick route -- node's queue or the batched pump of
    // lib/fast-tick.js; see stream.js.
    this._tick = session._tick;
    // Per-stream flow-control state; the connection window lives on the session.
    // Both start at the peer's advertised initial window (65535 until its SETTINGS
    // land) exactly as the server side does. The value written here is the
    // default one: the session overwrites it with the peer's number when the
    // stream is actually opened (RFC 9113 6.9.2), which may be later than this
    // construction.
    this._sendWin = session.remoteSettings.initialWindowSize;
    this._recvUsed = 0;
    // Whether this stream is already in the session's _debt list, i.e. whether the
    // next credit pass has to visit it. Declared here so every stream shares one
    // V8 object shape; only lib/client/Http2ClientSession.js reads or writes it.
    this._debtMarked = false;
    // Bytes the application has written but that flow control has not yet let us
    // frame; kept by reference so a stalled upload costs no copy.
    this._pending = null;
    this._pendingOff = 0;
    this._writeCb = null;
    this._finalCb = null;
    // The hand-written writable half's queue: chunks waiting behind the one parked
    // in `_pending`, plus the end() bookkeeping node keeps in _writableState.
    this._wq = null;
    this._endQueued = false; // node's _writableState.ending; `aborted` reads it
    this._endCb = undefined;
    this._needDrain = false;
    this._finishScheduled = false;
    // The two stubs the session pokes: `_writableState.finished` settled
    // synchronously on the push path (client-session.js, node settles it at the
    // 'stream' event) and `errorEmitted` read by the captureRejection routing.
    // Two small objects instead of the machinery's two large ones -- that share
    // of the remaining cost is what this variant still carries.
    this._writableState = { finished: false, errorEmitted: false };
    this._readableState = { errorEmitted: false };
    // Whether the request HEADERS frame has been committed to the outbound queue.
    // _pump() returns early until this is true, so a write() that lands before the
    // 'connect' event (or before the queued request is framed) cannot put DATA on
    // the wire ahead of its stream's HEADERS -- nghttp2 reads that as INTERNAL_ERROR.
    this._headersSent = false;
    // Whether the request message is over. `endAfterHeaders` is the GET case:
    // HEADERS already carried END_STREAM, so the parked `_finalCb` must not
    // produce an empty DATA.
    this._endSent = false;
    this.endAfterHeaders = false;
    // The readable half has seen END_STREAM (server finished the response body).
    this._remoteEnded = false;
    // The hand-written readable half: flowing emits synchronously, paused buffers.
    this._flowing = false;
    this._rbuf = null;
    // setEncoding() state: null (octets) or the StringDecoder the chunks run
    // through at delivery. Constructing it is the validation -- an unknown name
    // throws ERR_UNKNOWN_ENCODING with StringDecoder's message, the same error
    // node's readable.setEncoding surfaces (measured on live node).
    this._decoder = null;
    // EOF known to the readable half
    this._rEof = false;
    this._endEmitted = false;
    // node's STREAM_FLAGS_ABORTED, exposed through the `aborted` getter
    // (internal/http2/core.js:2289). Set once, by the reset that found the writable
    // half still open; closeStream guards the event on it.
    this.aborted = false;
    // The peer reset this stream. nghttp2 refuses DATA and HEADERS on a closed
    // stream, so _pump must settle the writable half without framing.
    this._reset = false;
    // node keeps rstCode in the stream's C-side state, initialised with
    // NGHTTP2_NO_ERROR (internal/http2/core.js:2152), so a stream that closed
    // without a reset reports 0 -- the upstream max-reserved-streams test reads
    // exactly that off the parent request. closeStream overwrites it with the code
    // the stream closes with, whether that came from the peer, from a refusal or
    // from the destroy derivation below.
    this.rstCode = 0;
    // node's STREAM_FLAGS_CLOSED (core.js:2074, set by closeStream). It is what lets
    // _destroy tell "the wire life already ended with a code" from "this destroy is the
    // first thing to end it": the former keeps rstCode, the latter derives a code from
    // the error and the session (core.js:2512).
    this._closed = false;
    this.headersSent = false; // node flips this once HEADERS are sent
    // What request() was given, for the sentHeaders getter below. node keeps the caller's
    // map as kRawHeaders and folds it on the first read (internal/http2/core.js:2225).
    this._sentSrc = undefined;
    this._sentView = undefined;
    this.sentStatus = null;
    this.responseEmitted = false;
    // Set by the session for a stream created from PUSH_PROMISE: the first final
    // response block emits 'push' instead of 'response' (node's event model,
    // measured v26.12.1).
    this._pushed = false;
    this.additionalHeaders = [];
    // The response and trailer objects are built at the first read, not when
    // the block arrives -- the getters below. The slots start undefined so the
    // object shape is stable from construction.
    this._respFields = undefined;
    this._respFcount = 0;
    this._respSensitive = undefined;
    this._responseObject = undefined;
    this._trailerFields = undefined;
    this._trailerFcount = 0;
    this._trailerSensitive = undefined;
    this._trailersObject = undefined;
    // Set by session.request() when the application passed waitForTrailers: the last
    // DATA on the wire does not carry END_STREAM; instead 'wantTrailers' fires and
    // the app is expected to call sendTrailers() (or close()) to finish the message.
    // Matches node's STREAM_FLAGS_HAS_TRAILERS on a client stream.
    this._waitForTrailers = false;
    // node's `state.trailersReady`, and the same rule as on the server: the permission
    // to call sendTrailers() comes from the 'wantTrailers' callback, not from the
    // option. sendTrailers() is defined on the shared Http2Stream base in node
    // (internal/http2/core.js), so a client stream answers with the same three errors.
    this._trailersReady = false;
    // undefined until a trailer block is sent, the way node's kSentTrailers reads before
    // sendTrailers() (measured on a live node client); the server stream's field is the same.
    this.sentTrailers = undefined;
    // The hand-written halves' own destroy bookkeeping. allowHalfOpen stays
    // observable: ending the request body never closes the response half, and the
    // vehicle's auto-close (node's autoDestroy) waits for both halves like the
    // machinery's does.
    this.allowHalfOpen = true;
    this._destroyFlag = false;
    this._defaultEnc = 'utf8';
    this._corked = 0;
  }

  // node's client sentHeaders is the request map with the pseudo-headers request() resolved
  // -- ':method' GET, ':authority' from the connect authority, ':scheme' from the transport,
  // ':path' '/' -- folded out of what the application passed (prepareRequestHeadersObject /
  // ...Array, internal/http2/util.js:717/:627, read through the getter at core.js:2225).
  // Resolved against the session as it stood when the request was made, and built on the
  // first read so a request nobody inspects pays no copy.
  get sentHeaders() {
    // A stream created from PUSH_PROMISE has neither kSentHeaders nor kRawHeaders,
    // so node's getter answers undefined (core.js:2226; measured on a live node client).
    // A request() with no headers argument is not that case: node prepares `{}` and
    // resolves the four pseudo-headers out of it (core.js:1871-1878).
    if (this._pushed) {
      return undefined;
    }
    if (this._sentView === undefined) {
      this._sentView = requestView(this._sentSrc, this.session._scheme, this.session._authority);
    }
    return this._sentView;
  }

  // node's client keeps no response object on the stream at all -- core.js
  // emitStreamEvent passes the objects through the events only -- so these two
  // are prototype getters over the raw field list: the object comes into being
  // at the first read (an event argument when a listener exists, or the getter),
  // and one build serves every later read. A body-only client pays no
  // per-response object (OPTIMIZATION.md item 48).
  get responseHeaders() {
    if (this._responseObject !== undefined) {
      return this._responseObject;
    }
    const fields = this._respFields;
    if (fields === undefined) {
      return undefined;
    }
    const o = this.session._toObject(fields, this._respFcount, this._respSensitive);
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

  // ---- writable side -----------------------------------------------------------
  // node's Writable.write, reduced to the shapes the client surface uses: the
  // chunk is queued, _driveW parks it in the session's `_pending` slot and the
  // session's pump frames it when the windows allow; the callback answers when
  // the octets left (the moment the machinery's _write cb answered before).
  // Backpressure is the queue itself: false while anything is parked or queued,
  // 'drain' once when it empties -- node's highWaterMark arithmetic is not
  // reproduced (documented above).
  write(chunk, encoding, cb) {
    if (typeof encoding === 'function') {
      cb = encoding; encoding = undefined;
    }
    if (this._endQueued || this._endSent || this._destroyFlag) {
      // node: write after end answers ERR_STREAM_WRITE_AFTER_END through the
      // callback and errorOrDestroy -- which destroys a LIVE stream and is a
      // no-op on one already destroyed (internal/streams/writable.js); after
      // destroy the callback carries ERR_STREAM_DESTROYED and nothing is emitted.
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
    const buf = typeof chunk === 'string'
      ? Buffer.from(chunk, encoding || this._defaultEnc) : chunk;
    if (this._wq === null) {
      this._wq = [];
    }
    this._wq.push([buf, cb]);
    this._driveW();
    if (this._pending !== null || this._wq.length > 0) {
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
      const buf = typeof chunk === 'string'
        ? Buffer.from(chunk, encoding || this._defaultEnc) : chunk;
      if (this._wq === null) {
        this._wq = [];
      }
      this._wq.push([buf, undefined]);
    }
    this._endCb = cb === undefined ? EMPTY_CB : cb;
    this._driveW();
    return this;
  }

  // The pump contract (lib/client/Http2ClientSession.js _pump): exactly one chunk parked in
  // `_pending` with its `_writeCb`, settled by the session when the windows let it
  // frame; `_finalCb` parked for the END_STREAM behind the body. The hand-written
  // half keeps that shape and adds the serialization the Writable machinery used to
  // do: one chunk in flight, the rest of the queue waiting, end() parking `_finalCb`
  // behind them. When the pump settles a chunk it calls the wrapper, which answers
  // the application's callback and drives the next queue entry -- re-entrant with
  // the pump's own loop, which re-checks `_pending` after the call and so never
  // frames a chunk twice.
  _driveW() {
    if (this._pending !== null) {
      return;
    }
    if (this._wq !== null && this._wq.length > 0) {
      const [buf, cb] = this._wq.shift();
      this._pending = buf;
      this._pendingOff = 0;
      this._writeCb = () => {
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
      };
      this.session._pump(this);
      return;
    }
    if (this._endQueued && this._finalCb === null && !this._endSent) {
      this._finalCb = this._endCb;
      this._endCb = undefined;
      this.session._pump(this);
    }
  }

  // Called by the session once the writable half has been fully framed and
  // END_STREAM put on the wire. 'finish' fires one tick later, in node's order:
  // writableFinished true, then the event (the machinery's prefinish/finish pair
  // collapsed into one tick -- a documented simplification).
  _writableDone() {
    this._endSent = true;
    const cb = this._finalCb;
    if (cb !== null) {
      this._finalCb = null; cb();
    }
    // node fires 'finish' only for an end() accepted on a live writable. The
    // teardown routes end a destroyed stream: an application destroy whose
    // closeStream runs inside the destroy chain reports 'close' and no 'finish'
    // (client-destroy-code.test.js 'an open request body'), while an inbound
    // reset closes the writable before destroy() is called and 'finish' fires
    // for every reset code (client-rst.test.js). The two routes still differ by
    // the flag at this point -- the framing is synchronous inside _closeStream
    // -- so the decision is made here, not in the tick.
    if (!this._finishScheduled && !this._destroyFlag) {
      this._finishScheduled = true;
      this._tick(() => {
        this._writableState.finished = true;
        this.emit('finish');
        this._maybeAutoClose();
      });
    }
  }

  // Writable-side corking, as a counting stub -- the server's shape (lib/Http2Stream.js
  // cork()): node's Writable.cork buffers write()/end() and defers the DATA to the
  // wire until corked reaches 0; the vehicle sends straight through. Only the count
  // is observable here.
  cork() {
    this._corked++;
  }

  uncork() {
    if (this._corked > 0) {
      this._corked--;
    }
  }

  setDefaultEncoding(encoding) {
    this._defaultEnc = encoding;
    return this;
  }

  // node's readable.setEncoding: the decoder runs at delivery, so chunks buffered
  // before the call decode like chunks after it (node decodes at push() time and
  // re-decodes on encoding change; the observable contract -- every 'data' and
  // every read() past the call yields decoded strings -- is the same shape here,
  // decoded at the delivery site instead). The delivery sites are the flowing
  // emit in _onData, read(), _flushBuffered and the decoder.end() tail in
  // _scheduleEnd; a decoder holding a partial multibyte char returns '' and
  // nothing is delivered for it (measured: node pushes one 'data' for a char
  // split across two chunks, never an empty string).
  setEncoding(encoding) {
    this._decoder = new StringDecoder(encoding);
    return this;
  }

  // ---- readable half -----------------------------------------------------------
  // Flowing mode is the synchronous emit('data') the server's _recvData uses -- the
  // fast path item 42 gated, with no readableState and no nextTick flow loop. Paused
  // mode buffers and serves read(); 'end' is scheduled one tick after the queue
  // drains at a known EOF, the one nextTick the vehicle pays (node's endReadable).
  // The 'end'-waits-for-the-drain rule and the node-kick (an unconsumed response
  // still reaches 'end') both carry over from the current _endRead.
  _onData(buf) {
    this._remoteEnded = false;
    // The session can hand over an empty DATA payload (_onDataFrame delivers
    // buf.subarray(p, p + l) even when l === 0); node's push() is a no-op for an
    // empty buffer, so no 'data' reaches the application -- the hand-written half
    // has to drop it explicitly.
    if (this._destroyFlag || buf.length === 0) {
      return;
    }
    if (this._flowing === true) {
      const d = this._decoder;
      if (d !== null) {
        const s = d.write(buf);
        if (s.length !== 0) {
          this.emit('data', s);
        }
        return;
      }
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
      // the whole-first-chunk fast path: no argument (NaN) returns the first chunk
      // whole, an ask that fits inside it splits by slicing (a view, never a copy --
      // the AGENTS.md 5 rule that a chunk the application holds is never recycled).
      // Cross-chunk merging is not reproduced (documented above).
      ret = rbuf.shift();
      if (n > 0 && n < ret.length && typeof ret !== 'string') {
        rbuf.unshift(ret.subarray(n));
        ret = ret.subarray(0, n);
      }
      const d = this._decoder;
      if (d !== null) {
        ret = d.write(ret);
        // a partial multibyte char at the queue head: node's fromList keeps
        // pulling until it has a string, so this read() cannot answer '' --
        // the queue drains through the decoder (a byte merge is not
        // reproduced; the decoder merge is).
        while (ret.length === 0 && rbuf.length > 0) {
          ret = d.write(rbuf.shift());
        }
        if (ret.length === 0) {
          ret = null;
        }
      }
      if (ret !== null) {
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
    this._endEmitted = true;
    this._tick(() => {
      // The decoder tail node's onEofChunk delivers before 'end': the octets a
      // partial multibyte char held come out as the replacement character
      // (measured: StringDecoder.end() at a mid-char EOF answers '\uFFFD').
      if (this._decoder !== null) {
        const tail = this._decoder.end();
        if (tail.length !== 0 && this._flowing === true) {
          this.emit('data', tail);
        }
      }
      this.emit('end');
      this._maybeAutoClose();
    });
  }

  // The session decoded END_STREAM for this stream (or a destroy forces the EOF).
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
    // Empty queue at a known EOF: node kicks the readable half here -- its
    // onStreamClose calls stream.read(0) on the client branch
    // (internal/http2/core.js:641), so an unconsumed response still reaches 'end'
    // (and, with the writable finished, auto-destroy's 'close'): a request the
    // application never resumed -- the upstream capture-rejection shape, an empty
    // 500 body -- never closed without it (measured on live node).
    this._scheduleEnd();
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
        // node's resume() flips the flowing bit synchronously but the delivery
        // itself runs on the kResumeScheduled next tick (readable.js).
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
    return this._flowing !== true;
  }

  _flushBuffered() {
    const rbuf = this._rbuf;
    const d = this._decoder;
    while (this._flowing === true && !this._destroyFlag && rbuf !== null &&
           rbuf.length > 0) {
      let s = rbuf.shift();
      if (d !== null) {
        s = d.write(s);
        if (s.length === 0) {
          continue;
        }
      }
      this.emit('data', s);
    }
    if (this._flowing === true && !this._destroyFlag &&
        (this._rbuf === null || this._rbuf.length === 0) && this._rEof === true) {
      this._scheduleEnd();
    }
  }

  // node: attaching 'data' flips the stream flowing and flushes whatever buffered
  // on the resume tick (readable.js data-listener resume). once('data') misses
  // this -- the same gap the server's on() override carries.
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

  // node's autoDestroy: the stream closes itself when both halves are done. The
  // vehicle gates on the two flags the machinery would have read -- the readable
  // side's scheduled 'end' and the writable side's END_STREAM on the wire. A GET
  // whose request writable the application never ended never auto-closes (node's
  // machinery does not close it either; the session dropped the id already).
  _maybeAutoClose() {
    if (this._destroyFlag || this._endEmitted !== true || this._endSent !== true) {
      return;
    }
    this.destroy();
  }

  // node's closeStream (core.js:2071) minus the RST submission, which each caller
  // decides for itself: _destroy forces one, the session's outbound refusal submits the
  // refusal's own code, and an inbound reset submits none (kNoRstStream). What is shared
  // is the record and the writable half -- 'aborted' turns on whether end() was *called*,
  // not whether the octets went out, so a request body still open is 'aborted' and then
  // ended, and the stream reports 'finish' and writableEnded like node's (measured on
  // v26.12.1 for codes 0, 1 and 8 against a raw peer, with and without END_STREAM).
  // The ending flip is done directly instead of through public end(): _destroy's
  // closeStream runs after destroy() already flagged the stream, and node's
  // closeStream ends the writable during teardown without the application-facing
  // destroyed guard.
  _closeStream(code, errored) {
    this._closed = true;
    this.rstCode = code;
    if (!this.writableEnded) {
      if (!this.aborted) {
        this.aborted = true;
        this.emit('aborted');
      }
      // node's closeStream calls end() in both routes, but whether it takes
      // effect is the machinery's decision: a clean destroy accepts it --
      // writableEnded true afterwards (client-destroy-code.test.js 'an open
      // request body') -- while an errored destroy refuses it the way
      // end() on an errored stream answers ERR_STREAM_DESTROYED without setting
      // ending, and writableEnded stays false ('an open request body and an
      // error'). 'aborted' fires in both.
      if (errored !== true) {
        this._endQueued = true;
        // node's closeStream ends the writable with no application callback:
        // the machinery's end(undefined) parks a nop, and _writableDone settles
        // it -- park the same EMPTY_CB here, or _driveW promotes undefined into
        // _finalCb and the pump crashes.
        this._endCb = EMPTY_CB;
        this._driveW();
      }
    }
  }

  // The peer reset this stream. node runs two steps in this order -- closeStream, then
  // the readable decision in onStreamClose (internal/http2/core.js:607) -- and both are
  // observable: the writable half is closed first, and a clean reset waits for the
  // buffered body instead of discarding it. onStreamClose then calls `stream.destroy()`
  // with NO error (core.js:624): the error the application sees is the one _destroy
  // synthesizes from rstCode, which is why the code has to be recorded before it.
  _onRst(code) {
    this._reset = true;
    this._closeStream(code);
    // NO_ERROR is a clean end, not a reset that discards: node pushes null and destroys
    // on 'end' ("Preserve buffered reads after a clean reset"), so 'end' fires once the
    // body is consumed. A body nobody consumes keeps the stream open on node too --
    // measured, no 'close' until a read -- so the wait is parity, not a leak we invent.
    if (code === NO_ERROR && this.readable) {
      this._endRead();
      this.once('end', () => this.destroy());
      return;
    }
    this.destroy();
  }

  // Destroying the stream is how the application abandons a request
  // (`stream.destroy()`, or `close()`). node derives the code here
  // (core.js:2503-2522) rather than fixing it: a stream whose wire life already
  // ended keeps the code it closed with, otherwise the session's goaway/destroy
  // code is the starting point, and an error overrides it -- the session's code
  // first, then CANCEL for node's own AbortError, then INTERNAL_ERROR. Measured on
  // a live node client against a raw peer: destroy() frames RST_STREAM(0) and
  // reports rstCode 0, destroy(new Error()) frames RST_STREAM(2) and reports
  // rstCode 2, and an aborted options.signal frames RST_STREAM(8) and reports
  // rstCode 8. The old unconditional rstStream(id) framed CANCEL for all three
  // and left rstCode at 0. The teardown runs one tick after the call (node's
  // destroy chain defers _destroy the same way); 'error' then 'close' fire from
  // that tick, one tick earlier than the machinery's emitErrorNT pair.
  destroy(err) {
    if (this._destroyFlag) {
      // streams.destroy() silently drops an error handed to an already-destroyed
      // stream (internal/streams/destroy.js)
      return;
    }
    this._destroyFlag = true;
    this._tick(() => {
      this._destroyBody(err);
    });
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
    // The error the teardown carries, whether the caller's own or the one
    // synthesized from the code. Derived ahead of closeStream on purpose: the
    // machinery decides at closeStream time whether end() takes effect, so
    // closeStream needs the verdict, not just the code.
    const verdict = err != null ? err
      : (code !== NO_ERROR && code !== CANCEL ? streamErrorOf(code) : null);
    if (!this._closed) {
      this._closeStream(code, verdict != null);
      // A stream the session never opened has no id on the wire: rstStream finds nothing
      // and submits nothing, which is node's kNoRstStream for a pending stream.
      session.rstStream(this.id, code);
    }
    // node's _destroy pushes null unconditionally, after closeStream and before the
    // handle goes -- but its readable machinery only delivers that EOF as 'end' when
    // the stream did not error: an errored destroy errors the readable half and
    // endReadableNT suppresses 'end' for it. The transcript rule (client-rst.test.js,
    // client-fatal.test.js): NO_ERROR and CANCEL reach 'end', an error code does not --
    // so a CANCEL reset -- and an application destroy() with the body already consumed
    // -- reports 'end' (measured on v26.12.1), while the fatal-frame teardown and an
    // application destroy(err) end with the error/close pair only. The machinery
    // delivers its 'end' before 'close' (push(null) inside _destroy, endReadable
    // ahead of the destroy chain), so the vehicle emits in the same tick instead of
    // scheduling it behind.
    if (verdict == null && this._rEof !== true && this._endEmitted !== true &&
        this._flowing === true) {
      this._rEof = true;
      this._endEmitted = true;
      if (this._decoder !== null) {
        const tail = this._decoder.end();
        if (tail.length !== 0) {
          this.emit('data', tail);
        }
      }
      this.emit('end');
    }
    if (verdict != null) {
      this._readableState.errorEmitted = true;
      this._writableState.errorEmitted = true;
      this.emit('error', verdict);
    }
    this.emit('close');
  }

  // node's Http2Stream.sendTrailers(headers) -- the same base method the server stream
  // exposes, so the same three guards in the same order, all synchronous throws:
  // destroyed -> ERR_HTTP2_INVALID_STREAM, already sent -> ERR_HTTP2_TRAILERS_ALREADY_SENT,
  // and 'wantTrailers' not yet emitted -> ERR_HTTP2_TRAILERS_NOT_READY.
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
    // node drops the permission flag before touching the wire so a second
    // sendTrailers() hits the ALREADY_SENT guard. The bytes are built inside the
    // session, which also puts HEADERS+END_STREAM on the wire for this stream id.
    this._waitForTrailers = false;
    this._trailersReady = false;
    this.session._sendTrailers(this, trailers);
    // node records a null-prototype copy, not the caller's map
    // (`headers = ObjectAssign({ __proto__: null }, headers)` then
    // `this[kSentTrailers] = headers`, internal/http2/core.js sendTrailers), and only
    // once the block has been built -- a trailer map the encoder refuses leaves
    // sentTrailers unset on both stacks.
    this.sentTrailers = Object.assign({ __proto__: null }, trailers);
  }

  // ---- the state node exposes through its machinery ----------------------------
  get destroyed() {
    return this._destroyFlag;
  }

  get writableEnded() {
    return this._endQueued;
  }

  get writableFinished() {
    return this._writableState.finished;
  }

  get writableCorked() {
    return this._corked;
  }

  get writableHighWaterMark() {
    return 16384;
  }

  get readable() {
    return this._destroyFlag !== true && this._rEof !== true;
  }

  get readableEnded() {
    return this._endEmitted;
  }

  get readableHighWaterMark() {
    return 65536;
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

  // The session decoded a response (or informational / trailer) block for us.
  // The field list arrives unbuilt: the null-prototype object with `:status`
  // coerced to a number and `set-cookie` as an array is what the session's
  // _toObject builds, and it is built here at the first read -- an event
  // argument when a listener exists, or the responseHeaders/trailers getter.
  // A body-only client (no 'response' subscription, no getter read) pays no
  // per-response object at all; the paired marginal is OPTIMIZATION.md item 48.
  _onHeaders(status, fields, fcount, sensitive, end, flags) {
    if (status !== undefined && status >= 100 && status < 200 && !this.responseEmitted) {
      // 1xx informational (including the 100 Continue that node surfaces as
      // 'continue'): built eagerly -- the blocks are rare and the one object
      // feeds the two events and the additionalHeaders field. The 100-Continue
      // translation node does is a 'headers' whose :status is 100.
      const headers = this.session._toObject(fields, fcount, sensitive);
      this.additionalHeaders.push(headers);
      // node's inbound emit carries the frame flags as the second argument
      // (`emit(stream, event, obj, flags, headers)`, internal/http2/core.js), which is
      // what the upstream sent-headers test asserts is a number.
      this.emit('headers', headers, flags);
      if (status === 100) {
        this.emit('continue', headers);
      }
    } else if (!this.responseEmitted) {
      this.responseEmitted = true;
      this.sentStatus = status;
      this._respFields = fields;
      this._respFcount = fcount;
      this._respSensitive = sensitive;
      // node passes the raw HEADERS frame flags as the second argument and a
      // rawHeaders array as the third (core.js: emit(stream, event, obj, flags,
      // headers)); the rawHeaders array is deliberately not built -- one flat
      // array per response is a cost no h2lean consumer has asked for.
      const event = this._pushed ? 'push' : 'response';
      if (this.listenerCount(event) > 0) {
        this.emit(event, this.responseHeaders, flags);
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
      this._endRead();
    }
  }
}

module.exports = { ClientHttp2Stream, AbortError };

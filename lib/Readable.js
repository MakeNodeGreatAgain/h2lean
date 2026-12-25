// Readable techniques: the LONG-LIVED mixin beneath the readable half of both h2lean stream
// roles. This is permanent architecture, not a transitional shim: the session-side delivery
// gate and the role credit hook need session knowledge the node core does not have.
//
// Shape: methods only, copied onto Http2Stream.prototype by one Object.assign at module load.
// There is deliberately NO intermediate class in the prototype chain: Http2Stream extends
// native Readable directly. A measured intermediate class cost +0.0228 us/op on construction
// (x1.485; the extra constructor frame, half of it with the two reserved fields removed) --
// bench/micro/readable-layer-cost.js, same session, paired. The mixin keeps the techniques
// one-file owned while costing nothing per stream: an inherited prototype method is
// identical whether the class body declared it or Object.assign copied it.
//
// Deliberate differences from node's Readable, all loud rather than silent:
//   * _emitData is the session's delivery gate. Native Readable's addChunk (v26
//     internal/streams/readable.js:594) emits 'data' directly when flowing+sync+dataListening
//     and the buffer is empty; the gate mirrors that contour so a synchronous burst of DATA
//     frames skips the buffer, the maybeReadMore pump and the per-chunk nextTick. The fast
//     path parks the chunk in state.fastChunk first (readable.js:416-422, 701-704) so a
//     nested read() inside the 'data' handler still sees it, exactly as node does.
//   * Error contour: node isolates each app callback at the C++ MakeCallback boundary, so a
//     throw from a 'data' handler surfaces as uncaughtException while the delivery loop keeps
//     going (measured v26.15.0, one raw-socket segment, fresh process per case). A JS-layer
//     emit has no such boundary, so the gate catches, queues the error and schedules a REAL
//     rethrow on process.nextTick (never the batched pumps). The batch continues; 'end'/'close'
//     still fire; no GOAWAY, no stream 'error'. Multiple throws queue in order.
//   * Credit hook: native buffering is authoritative, so stream credit returns when the
//     application actually removes bytes, not when they arrive. The release point is the 'data'
//     emit: both roles' emit overrides (lib/server/Http2ServerStream.js,
//     lib/client/Http2ClientStream.js) release there, one frame the override already pays.
//   * Http2Stream's super() passes { autoDestroy: false, emitClose: false }: h2lean owns the
//     'close' emitter in lib/Http2Stream.js, so native autoDestroy and emitClose stay off
//     (ReadableState honours both keys, measured off v26.15.0 bundled readable.js).
//     allowHalfOpen is NOT a Readable option: each role sets the observable own property.
//   * technique state is instance fields, not mixin members: Http2Stream's constructor
//     reserves the _tick slot (session's tick route, never a global patch) and the gate
//     reset flag, keeping every stream on one hidden class.
'use strict';

const { Readable } = require('node:stream');

// App-callback throws are rethrown on a plain process.nextTick, never through lib/fast-tick.js
// or lib/fast-immediate.js: the batched pumps would swallow the throw into their drain loop and
// change the uncaughtException contour. One module-level queue, drained in order; a fresh
// process.nextTick per error so each surfaces as its own uncaughtException (node's contour).
let appErrors = null;

function throwAppError(err) {
  throw err;
}

function queueAppError(err) {
  if (appErrors === null) {
    appErrors = [err];
    process.nextTick(drainAppErrors);
  } else {
    appErrors.push(err);
  }
}

function drainAppErrors() {
  const errs = appErrors;
  appErrors = null;
  for (let i = 0; i < errs.length; i++) {
    process.nextTick(throwAppError, errs[i]);
  }
}

// The same isolation at the 'stream'/'request' app-callback dispatch boundary: a handler throw
// becomes an uncaughtException, the frame batch and session survive, later handlers still run.
// Exported so the server session can wrap its dispatch without a second queue.
function isolateAppCallback(fn) {
  try {
    fn();
  } catch (err) {
    queueAppError(err);
  }
}

// Arity-shaped variants of the same boundary for the per-request hot sites: a closure
// capturing the call's locals allocates a context + a JSFunction per call, so a boundary that
// runs per request takes the shaped helper (OPTIMIZATION.md item 103); the contour
// (try/catch -> queueAppError) is identical. Colder sites keep isolateAppCallback.
function isolateEmit2(emitter, name, a, b) {
  try {
    emitter.emit(name, a, b);
  } catch (err) {
    queueAppError(err);
  }
}

function isolateEmit4(emitter, name, a, b, c, d) {
  try {
    emitter.emit(name, a, b, c, d);
  } catch (err) {
    queueAppError(err);
  }
}

function isolateCall1(receiver, fn, a) {
  try {
    fn.call(receiver, a);
  } catch (err) {
    queueAppError(err);
  }
}

const techniques = {
  // The wire produces DATA on its own clock; nothing is parked for a native _read() to pull.
  // Native push() from _emitData fills the buffer and clears kReading, so the default no-op is
  // the whole pull side (the stage-A stub stays: native machinery never throws
  // ERR_METHOD_NOT_IMPLEMENTED through the server guard).
  _read() {},

  // Session delivery gate. See the header for the contour and the error isolation.
  _emitData(chunk) {
    // Charge the wire octets before hand-off. The server's own emit override (the 'data'
    // consumption point) discharges the charge when the application actually takes the bytes,
    // whether the gate emits directly or native addChunk/read() emits from the buffer.
    this._onBytesParked(chunk.length);
    const st = this._readableState;
    // The gate mirrors addChunk's own fast path (v26 readable.js:595): flowing + a 'data'
    // listener + an empty buffer. No `reading`/`sync` guard on top of that: both bits sit on
    // states a delivery can legally pass through -- a fresh stream is BORN with kSync set
    // (ReadableState ctor: `kEmitClose | kAutoDestroy | kConstructed | kSync`) and only the
    // first native read() clears it, while after the first flow()-primed read(0) a no-op
    // _read() leaves kReading SET for good (push() clears it, read() does not). Gating on
    // either bit misses one regime every time and drops the chunk into the push() ladder the
    // gate exists to skip -- with a per-chunk maybeReadMore tick and, on the flow-control
    // probe (window 18), a consumed-late grant that moves the fatal one frame early. Session
    // delivery never runs inside a _read() execution (the hook is a no-op and the socket
    // onread cannot re-enter JS), so addChunk's kSync concern does not arise here.
    if (this.readableFlowing === true &&
        st.length === 0 &&
        st.decoder == null &&
        st.buffer.length === 0 &&
        st.fastChunk == null &&
        this._gateBlocked === false) {
      st.reading = false;
      const listening = this.listenerCount('data') > 0;
      if (!listening) {
        // The resume()-drain regime: flowing, but nobody listens for 'data' (a READBODY sink,
        // an unread upload). Native's contour for the same delivery is push() -> buffer ->
        // maybeReadMore/emitReadable ticks -> flow() -> read() -> fromList -> emit('data')
        // with no receiver: the chunk is dropped and kDataEmitted is set (readableDidRead).
        // None of that is observable -- same bits, same drop, zero output -- so this path
        // answers the delivery directly and releases the credit it just charged. Without it
        // every upload chunk pays the whole ladder (measured: the 32 KB upload case, ~0.4
        // us/req of the native-Readable step). st.ended is checked at the session: a frame
        // past END_STREAM never reaches this method.
        st.dataEmitted = true;
        this._dataRead = true;
        this._onBytesConsumed(chunk.length);
        return;
      }
      // addChunk's exact contour: set the data bit and emit. The chunk is NOT parked: node's
      // fast path leaves no state behind (measured v26.15.0 -- a nested read() inside the
      // handler answers null, flowSync nulls fastChunk before its emit too), so any later
      // internal read(0) (teardown's _forceReadableEnd, the EOF replay) must not find the
      // delivered chunk and re-queue it.
      st.dataEmitted = true;
      this._dataRead = true;
      try {
        this.emit('data', chunk);
      } catch (err) {
        queueAppError(err);
      }
      return;
    }
    this._gateBlocked = false;
    try {
      this.push(chunk);
    } catch (err) {
      // addChunk emits 'data' synchronously in flowing mode; a throw there has no JS boundary.
      queueAppError(err);
    }
  },

  // read() with no arguments: v26's howMuchToRead (internal/streams/readable.js:678-693)
  // returns one buffered chunk when there is no decoder; v22/24 lack that fast path and
  // concatenate every buffered chunk. A burst of DATA frames delivered in one session batch
  // therefore reaches a mixed readable+data consumer as one chunk on v22/24. Pin n to the
  // first chunk's length so the boundaries match node on every version. This delegates to
  // native read(); it is not a hand-rolled pull surface.
  read(n) {
    const st = this._readableState;
    if (n === undefined && st.decoder == null && st.objectMode !== true && st.length > 0) {
      const first = st.fastChunk != null ? st.fastChunk : st.buffer[st.bufferIndex];
      if (first !== undefined) {
        n = first.length;
      }
    }
    return Readable.prototype.read.call(this, n);
  },

  // Consumption-mode changes invalidate the conservative gate bit. Native still runs; the
  // overrides only re-arm or block the fast path.
  pause() {
    this._gateBlocked = true;
    return Readable.prototype.pause.call(this);
  },

  resume() {
    this._gateBlocked = false;
    // A reader arriving releases the credit for every byte parked in native's buffer. The old
    // pull surface did this in _startConsuming(); native flow() drains one chunk per turn when a
    // compat 'data' handler re-pauses, so without this hook a half-window grant never accumulates.
    this._onResume();
    return Readable.prototype.resume.call(this);
  },

  setEncoding(enc) {
    this._gateBlocked = true;
    return Readable.prototype.setEncoding.call(this, enc);
  },

  unshift(chunk, encoding) {
    this._gateBlocked = true;
    return Readable.prototype.unshift.call(this, chunk, encoding);
  },

  // Role credit hooks. Both roles override them to charge/reward session._unreadBytes;
  // _onBytesConsumed also drives flow-control credit in each role's session.
  _onBytesParked(_n) {},
  _onBytesConsumed(_n) {},
  _onResume() {}
};

module.exports = { techniques, isolateAppCallback, queueAppError, isolateEmit2, isolateEmit4, isolateCall1 };

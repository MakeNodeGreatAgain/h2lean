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
//   * Credit hook: native buffering is authoritative, so credit returns when the application
//     actually removes bytes (the read() override below), not when they arrive. Server releases
//     flow-control credit there; client keeps its arrival-based contract (DIVERGENCES #48).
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

const techniques = {
  // The wire produces DATA on its own clock; nothing is parked for a native _read() to pull.
  // Native push() from _emitData fills the buffer and clears kReading, so the default no-op is
  // the whole pull side (the stage-A stub stays: native machinery never throws
  // ERR_METHOD_NOT_IMPLEMENTED through the server guard).
  _read() {},

  // Session delivery gate. See the header for the contour and the error isolation.
  _emitData(chunk) {
    // Charge the wire octets before hand-off. The 'data' emit interceptor below discharges the
    // charge when the application actually takes the bytes, whether the gate emits directly or
    // native addChunk/read() emits from the buffer.
    this._onBytesParked(chunk.length);
    const st = this._readableState;
    if (this.readableFlowing === true &&
        this.listenerCount('data') > 0 &&
        st.length === 0 &&
        st.decoder == null &&
        !st.reading &&
        st.buffer.length === 0 &&
        st.fastChunk == null &&
        this._gateBlocked === false) {
      // Mirror addChunk's fast path: set the data bit and park the chunk so a nested read()
      // inside the handler materialises it (readable.js:701-704, 840-843).
      st.dataEmitted = true;
      st.fastChunk = chunk;
      st.length = chunk.length;
      this._dataRead = true;
      try {
        this.emit('data', chunk);
      } catch (err) {
        queueAppError(err);
      } finally {
        if (st.fastChunk === chunk) {
          // The handler did not materialise the chunk via read(); clear the fast path exactly
          // as the return path does.
          st.fastChunk = null;
          st.length = 0;
        }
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

  // Every 'data' delivery is the consumption point: native read() emits it in pull mode and
  // flowing mode, addChunk emits it directly on a gate miss, and the gate emits it on a hit.
  // Releasing credit here covers all three without a second accounting path. A decoded string
  // is charged by its wire byte length, not its character count (state.length counts characters).
  emit(name, arg) {
    // With compat consuming, the bytes only move from this stream's buffer into the compat
    // request's buffer here; node releases credit when they leave the *request* buffer
    // (onStreamData's push or Http2ServerRequest.read() -> kConsumeInbound), not when they
    // enter it. onRequestData/read() call _onBytesConsumed at that later point instead.
    // A stream read directly (no compat request consuming) still releases here.
    if (name === 'data' && (Buffer.isBuffer(arg) || typeof arg === 'string') &&
        !(this._request !== undefined && this._request._didRead)) {
      this._onBytesConsumed(Buffer.isBuffer(arg) ? arg.length : Buffer.byteLength(arg));
    }
    // Forward the full argument list: frameError/close listeners count their arguments.
    return Readable.prototype.emit.apply(this, arguments);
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

  // Role credit hooks. Server overrides both; client keeps arrival-based credit (no-ops).
  _onBytesParked(_n) {},
  _onBytesConsumed(_n) {},
  _onResume() {}
};

module.exports = { techniques, isolateAppCallback, queueAppError };

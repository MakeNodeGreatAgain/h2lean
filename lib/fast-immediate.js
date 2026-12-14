'use strict';

// A batched replacement for the one setImmediate site h2lean pays on
// (Http2ServerStream._maybeAutoClose's deferredAutoCloseNT on unread uploads),
// built like lib/fast-tick.js: one module, one class, one process-wide pump;
// callback order is the contract. Exports instance plus class so the pump can be
// lifted by moving the file; sessions never construct their own (a per-instance
// pump puts an Immediate entry back on every server). Opt in per server/client with
// `batchImmediates: true` (default false = node's setImmediate);
// H2LEAN_BATCH_IMMEDIATES=1 turns it on where undefined. Explicit false always wins.
// Independent of batchNextTick: routes resolved separately.
//
// Only that one site is routed; error, cancellation, teardown and pool-release
// immediates stay native: the routed site fires once per upload, never on GET/compat.
// Frequency, costs and paired ABBA numbers: item 63 in OPTIMIZATION.md (small win on
// plain 32 KiB uploads, TLS inside noise -- gated opt-in, not default).
//
// Keeps: FIFO as node's single Immediate queue, including re-entrant schedules during
// a drain (next generation, double buffer). processImmediate() clears head/tail at
// drain start, so entries queued then run in the NEXT check phase; ours does the same.
// Two same-turn setImmediates already run back-to-back in ONE check phase on node
// (internal/timers), so the pump removes Immediate objects, not loop turns.
//
// Cannot keep, and the option documents:
//   (a) FOREIGN immediates (an application's setImmediate from a handler) between two
//       of ours move to the end of the coalesced generation, not stay between them.
//       ONLY ordering divergence: same-turn OUR immediates already ran back-to-back,
//       so coalescing them changes nothing observable on their own.
//   (b) async-context propagation: the callback runs in the pump's context, not the
//       scheduling context (node exchanges an AsyncContextFrame per immediate);
//       AsyncLocalStorage readers in a deferred handler need default mode.
//   (c) cross-request coalescing: callbacks from several requests share one generation,
//       so a handler cannot rely on one immediate per request as a turn boundary.
//
// Cursor-filled preallocated stride-2 [fn, arg] stores reset instead of right-trimming
// (length = 0 makes V8 re-grow, item 38); scheduler is a constructor closure, not a
// bound method; callback shape (fn, arg), no per-callback closure or args array. A
// variadic schedule(cb, ...args) would allocate an args array and give back what the
// pump removes. Oversized store released only after its generation drains and is idle.
//
// On an exception, the throwing pair is dropped; callbacks after it go to the FRONT of
// the next generation and a pump is queued. The thrower is gone as node's is; carrying
// it would re-run it at every later generation's head and starve survivors.
//
//   const fastImmediate = require('./fast-immediate');
//   this._immediate = fastImmediate.resolve(opts);  // schedule | setImmediate
//   this._immediate(fn, arg);                        // (fn, arg) shape

// Read at resolve() time, not module load: mode can turn on after require (suite
// gate runs the whole tree under the pump). One env getter per session, never per immediate.
function envForced() {
  return process.env.H2LEAN_BATCH_IMMEDIATES === '1';
}

class FastImmediate {
  constructor(capacity) {
    this.capacity = capacity;
    this.ready = new Array(capacity); // [fn, arg, fn, arg, ...] up to readyCount
    this.readyCount = 0;
    this.idle = new Array(capacity); // the drained store, empty between turns
    this.scheduled = false; // a pump entry exists in the real immediate queue
    // Reference sessions hold: one closure per process, never per schedule. Sessions
    // must not mix routes (a pump generation reordering against native entries is
    // the incoherence resolve() prevents); the resolved reference is copied through
    // streams unchanged. Closure, not bound method: one call frame, not two.
    this.schedule = (fn, arg) => {
      const c = this.readyCount;
      if (c + 2 > this.ready.length) {
        this._grow(c);
      }
      const store = this.ready;
      store[c] = fn;
      store[c + 1] = arg;
      this.readyCount = c + 2;
      if (!this.scheduled) {
        this.scheduled = true;
        setImmediate(this._pumpBound);
      }
    };
    this._pumpBound = this.pump.bind(this);
  }

  _grow(count) {
    // Rare: generation larger than preallocation. Store replaced under caller with
    // live entries carried over; oversized size given back when the store drains (pump finally).
    const old = this.ready;
    const bigger = new Array(old.length * 2);
    for (let i = 0; i < count; i++) {
      bigger[i] = old[i];
    }
    this.ready = bigger;
  }

  pump() {
    this.scheduled = false;
    const items = this.ready;
    const count = this.readyCount;
    // Re-entrant schedules push into `this.ready` (next generation) and queue the
    // next pump: entries node's queue would have run in the next check phase.
    this.ready = this.idle;
    this.readyCount = 0;
    this.idle = items;
    let i = 0;
    try {
      while (i < count) {
        items[i](items[i + 1]);
        i += 2;
      }
    } catch (err) {
      // Immediates behind the throw stay queued on node too: drain aborts, leftovers
      // run at the next check phase, if the loop gets there. Carry ours to the FRONT
      // of the next generation and queue a pump. The failed pair is gone as node's
      // is; carrying it would re-run the thrower at every later generation's head
      // and starve survivors.
      const rest = count - (i + 2);
      if (rest > 0) {
        const ahead = this.readyCount;
        if (ahead > 0) {
          this.ready.copyWithin(rest, 0, ahead);
        }
        for (let k = 0; k < rest; k++) {
          this.ready[k] = items[i + 2 + k];
        }
        this.readyCount = ahead + rest;
      }
      if (!this.scheduled && this.readyCount !== 0) {
        this.scheduled = true;
        setImmediate(this._pumpBound);
      }
      throw err;
    } finally {
      // Drained store idle; release an oversized store now, the same one-oversized-
      // generation-does-not-pin-it rule lib/flat-list.js applies, at the point the
      // store is provably empty.
      if (items.length > this.capacity) {
        this.idle = new Array(this.capacity);
      }
    }
  }

  resolve(opts) {
    return ((opts && opts.batchImmediates) ?? envForced()) ? this.schedule : setImmediate;
  }
}

// One pump for the whole process; the class is exported beside it so the
// module can be lifted out as-is.
module.exports = new FastImmediate(64);
module.exports.FastImmediate = FastImmediate;

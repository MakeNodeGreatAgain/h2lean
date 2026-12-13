'use strict';

// A batched replacement for the one setImmediate site h2lean actually pays on
// (Http2ServerStream._maybeAutoClose's deferredAutoCloseNT on unread uploads),
// built exactly like lib/fast-tick.js is built: one module, one class, one
// process-wide pump shared by every session, and the callback order as the
// contract. The module exports the process-wide instance plus the class, so the
// pump can be lifted out by moving the file; sessions never construct their own,
// because per-instance pumps would put an Immediate entry back on every server.
// The application opts in per server/client with `batchImmediates: true`
// (default false = node's own setImmediate); H2LEAN_BATCH_IMMEDIATES=1 turns it
// on wherever the option is left undefined, so the whole suite can run under
// the pump. An explicit false always wins. The resolved route is independent of
// batchNextTick: a session may resolve the two pumps separately.
//
// Only that one site is routed -- error, cancellation, teardown and pool-release
// immediates stay native: the routed site fires exactly once per upload request
// and never on GET/compat, so those paths have nothing to gain from the pump.
// The frequency count, the entry and drain costs, and the paired ABBA numbers
// (a small win on plain 32 KiB uploads, TLS inside noise -- why this is a gated
// opt-in and not the default) are OPTIMIZATION.md item 63.
//
// What it keeps: FIFO order exactly as node's single Immediate queue gives it --
// including re-entrant schedules during a drain, which land in the next
// generation (the double buffer below). node's processImmediate() clears the
// queue head/tail at the start of a drain, so entries queued during it run in
// the NEXT check phase; ours does the same. Two setImmediates scheduled in the
// same turn already run back-to-back in ONE check phase on node (read off
// internal/timers this session), so the pump removes Immediate objects, not
// loop turns.
//
// What it cannot keep, and the option documents:
//   (a) node's ONE queue interleaves FOREIGN immediates -- an application's own
//       setImmediate called from inside a handler -- with ours in schedule
//       order, while a pump generation runs as one queue entry. A foreign
//       immediate scheduled between two of ours therefore moves to the end of
//       the coalesced generation instead of staying between them. This is the
//       ONLY ordering divergence: same-turn OUR immediates already ran
//       back-to-back on node, so coalescing them changes nothing observable on
//       their own.
//   (b) async-context propagation: a callback runs in the pump's context, not
//       in the context current when it was scheduled (node exchanges an
//       AsyncContextFrame per immediate), so an application reading
//       AsyncLocalStorage inside a deferred handler needs the default mode.
//   (c) cross-request coalescing in one check phase: callbacks from several
//       requests share one generation, so a turn that would have had many
//       Immediate entries now has one drain. That is the point, but it also
//       means a handler cannot rely on one immediate per request as a turn
//       boundary.
//
// The queues are cursor-filled preallocated stride-2 [fn, arg] stores that
// reset instead of right-trimming, the same shape lib/fast-tick.js measured:
// length = 0 makes V8 re-grow the store from scratch on the next fill. The
// scheduler is a constructor closure rather than a bound method -- one call
// frame instead of two -- and the callback shape is (fn, arg), the shape the
// routed site schedules through: one argument, no per-callback closure or
// argument array. A site that needs more arguments wraps them in a closure at
// that site. A variadic schedule(cb, ...args) would allocate an args array per
// call and give back what the pump removes. An oversized store is released only
// after its generation has drained and it is provably idle.
//
// On an exception inside the pump, the throwing pair is dropped and the
// callbacks after it are carried into the FRONT of the next generation, ahead
// of whatever the aborted drain scheduled there, and a pump is queued for it.
// The thrower is gone the way node's throwing immediate is gone -- carrying it
// too would re-run it at the head of every later generation and starve the
// survivors.
//
//   const fastImmediate = require('./fast-immediate');
//   this._immediate = fastImmediate.resolve(opts);  // schedule | setImmediate
//   this._immediate(fn, arg);                        // (fn, arg) shape

// Read at resolve() time, not at module load, so a process can turn the mode
// on after the library is required (the suite gate runs the whole tree under
// the pump this way). One env getter per session construction, never per
// immediate.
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
    // The reference the sessions hold: one closure per process, never per
    // schedule. Sessions must not mix routes -- a pump generation reordering
    // against its own native entries is the incoherence resolve() exists to
    // prevent -- so the resolved reference is copied through streams unchanged.
    // A closure rather than a bound method: one call frame instead of two.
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
    // Rare: a generation larger than the preallocation. The store is replaced
    // under the caller with the live entries carried over; the oversized size
    // is given back when the store finishes draining (see pump's finally).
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
    // Re-entrant schedules during the drain push into `this.ready` -- the next
    // generation -- and queue the next pump: the entries node's queue would
    // have run in the next check phase.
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
      // The immediates behind the throwing one stay queued on node too -- the
      // drain aborts, the leftovers run at the next check phase, if the loop
      // gets there. Carry ours to the FRONT of the next generation, ahead of
      // whatever the aborted drain scheduled there, and make sure a pump is
      // queued. The failed pair is gone the way node's throwing immediate is
      // gone -- carrying it too re-runs the thrower at the head of every later
      // generation and starves the survivors.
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
      // The drained store is idle: empty in the cursor sense, and if one
      // generation grew it past the preallocation, the size is released now --
      // the same one-oversized-generation-does-not-pin-it rule lib/flat-list.js
      // applies, at the point where the store is provably empty.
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

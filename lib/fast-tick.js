'use strict';

// A batched replacement for process.nextTick, built like lib/fast-timer.js is
// built: one module, one class, one pump shared by every session in the
// process, and the callback order as the contract. The module exports a
// process-wide instance plus the class itself, so the pump can be lifted into
// a standalone module by moving the file; sessions never construct their own,
// because per-instance pumps would put a tick entry back on every server --
// the cost this exists to remove. The application opts in per server or
// client with `batchNextTick: true` (default false = node's own
// process.nextTick); H2LEAN_BATCH_TICKS=1 turns it on wherever the option is
// left undefined, so the whole suite can run under the pump and pin its event
// orders.
//
// What it changes: instead of one tick-queue entry per callback, callbacks
// land in a flat array and ONE real nextTick -- the pump -- drains them, so a
// busy server pays the scheduler entry once per event-loop turn instead of
// once per request. bench/micro/tick-cost.js prices the entry at ~0.1 us
// isolated while the server-measured marginal of one merged tick is
// 0.03-0.05 us (OPTIMIZATION.md item 46, the pump's paired numbers in item
// 47), which is why this removes ALL of a session's entries rather than
// merging two. The queues are cursor-filled preallocated stores that reset
// instead of right-trimming (`length = 0` makes the next fill re-grow the
// store from scratch on V8, item 38) -- bench/micro/tick-queue-shape.js puts
// the trimmed shape at 27 ns/schedule against 12 for the cursor store at the
// 2-entries-per-turn size a quiet connection produces, and shows the class
// method layer costing nothing over the flat cursor. The scheduler itself is
// a constructor closure rather than a bound method -- the reason is at the
// closure. The literal FlatList API
// (one push() per item) measured slower than the pair write, and its
// setImmediate shrink would rebuild a store that can already hold the next
// generation's entries -- so the technique is re-implemented here with a
// release-when-idle rule (an oversized store is replaced only after its
// generation has drained), not by requiring lib/flat-list.js.
//
// What it keeps: FIFO order exactly as node's single queue gives it --
// including callbacks scheduled while the pump drains, which land in the next
// generation (the double buffer below). That reproduces node's tail-of-the-
// queue semantics for everything h2lean schedules, which is why the suite
// passes with the pump on: test/event-order.test.js and the teardown traces
// pin the orders this depends on.
//
// What it cannot keep, and the option documents: node's ONE queue interleaves
// foreign ticks -- an application's own process.nextTick called from inside
// an event handler -- with ours in schedule order, while a pump generation
// runs as one queue entry, so such a foreign tick can observe a different
// position between two of our callbacks. And async-context propagation: a
// callback runs in the pump's context, not in the context that was current
// when it was scheduled, so an application reading AsyncLocalStorage inside
// a deferred 'finish' handler needs the default mode.
//
// The callback shape is (fn, arg), the shape every h2lean site schedules
// through: one argument, no per-callback closure or argument array, which is
// the allocation the entry price is made of. A site that needs more
// arguments -- the pushStream callback, the error paths -- wraps them in a
// closure at that site, the way the rare paths always have. A variadic
// schedule(callback, ...args) would allocate an args array per call and give
// back what the pump removes.
//
// On an exception inside the pump, the throwing pair is dropped and the
// callbacks after it are carried into the next generation -- ahead of
// whatever the aborted drain scheduled there, the order node's tail-of-the-
// queue semantics give them. Measured on a live node: an exception escaping a
// tick aborts that turn's drain -- the ticks behind it stay in the queue and
// run at the next tick phase only if the event loop gets there (a pending
// tick queue alone does not start a turn, and without an uncaughtException
// handler the process dies), so the pump reproduces exactly that shape.
//
//   const fastTick = require('./fast-tick');
//   this._tick = fastTick.resolve(opts);   // schedule | process.nextTick
//   this._tick(fn, arg);                   // (fn, arg) shape, like nextTick

// Read at resolve() time, not at module load, so a process can turn the mode
// on after the library is required (the suite gate runs the whole tree under
// the pump this way). One env getter per session construction, never per tick.
function envForced() {
  return process.env.H2LEAN_BATCH_TICKS === '1';
}

class FastTick {
  // 64 slots = 32 pairs per generation before the store grows; at saturation
  // the generations reach a few dozen entries, at low load they hold one or
  // two -- the microbench's losing size, which is exactly what the cursor
  // store fixes.
  constructor(capacity) {
    this.capacity = capacity;
    this.ready = new Array(capacity); // [fn, arg, fn, arg, ...] up to readyCount
    this.readyCount = 0;
    this.idle = new Array(capacity); // the drained store, empty between turns
    this.scheduled = false; // a pump entry exists in the real tick queue
    // The reference the sessions hold: one closure per process, never per
    // schedule. Sessions must not mix routes -- a pump generation reordering
    // against its own native entries is the incoherence resolve() exists to
    // prevent -- so the resolved reference is copied through streams and the
    // compat objects unchanged. A closure rather than a bound method: one
    // call frame instead of two, and a raw call-shape probe prices the bound
    // wrapper at ~7 ns against ~5 for the closure. Paired rounds of this tree
    // against the shipped flat pump, both under the pump, put the whole
    // conversion within noise on all three server arms -- the shape claim is
    // the probe's, not the server's.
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
        process.nextTick(this._pumpBound);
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
    // Re-entrant schedules during the drain push into `this.ready` -- the
    // next generation -- and queue the next pump, which is node's
    // tail-of-the-queue semantics: a callback scheduled while tick A runs
    // executes after the ticks that were queued before A did.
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
      // The ticks behind the throwing one stay queued on node too -- the
      // drain aborts, the leftovers run at the next tick phase, if the loop
      // gets there. Carry ours to the FRONT of the next generation, ahead of
      // whatever the aborted drain scheduled there, and make sure a pump is
      // queued. The failed pair is gone the way node's throwing tick is gone
      // -- carrying it too re-runs the thrower at the head of every later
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
        process.nextTick(this._pumpBound);
      }
      throw err;
    } finally {
      // The drained store is idle: empty in the cursor sense (readyCount of
      // the other store is 0), and if one generation grew it past the
      // preallocation, the size is released now -- the same
      // one-oversized-generation-does-not-pin-it rule FlatList applies to
      // header blocks (lib/flat-list.js), at the point where the store is
      // provably empty.
      if (items.length > this.capacity) {
        this.idle = new Array(this.capacity);
      }
    }
  }

  resolve(opts) {
    return ((opts && opts.batchNextTick) ?? envForced()) ? this.schedule : process.nextTick;
  }
}

// One pump for the whole process; the class is exported beside it so the
// module can be lifted out as-is.
module.exports = new FastTick(64);
module.exports.FastTick = FastTick;

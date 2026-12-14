'use strict';

// A batched replacement for process.nextTick, built like lib/fast-timer.js: one
// module, one class, one process-wide pump; callback order is the contract.
// Exports the instance plus the class so the pump can be lifted by moving the file.
// Sessions never construct their own (a per-instance pump puts a tick entry back on
// every server). Opt in per server/client with `batchNextTick: true` (default false
// = node's own nextTick); H2LEAN_BATCH_TICKS=1 turns it on where the option is left
// undefined, so the suite pins event orders under the pump.
//
// Changes: callbacks land in a flat array; ONE real nextTick (the pump) drains them,
// once per turn, not once per callback (items 46, 47 in OPTIMIZATION.md).
// Cursor-filled preallocated stores reset instead of right-trimming (item 38).
// Scheduler is a constructor closure, not a bound method; callback shape is (fn, arg),
// no per-callback closure or args array -- a variadic schedule(cb, ...args) would
// allocate an args array and give back what the pump removes. The FlatList technique
// is re-implemented here with a release-when-idle rule (an oversized store replaced
// only after its generation drained), not by requiring lib/flat-list.js: its
// one-push-per-item API and setImmediate shrink both measured worse.
//
// Keeps: FIFO as node's single queue, including callbacks scheduled during a drain
// (next generation, double buffer) -- test/event-order.test.js and the teardown
// traces pin the orders.
//
// Cannot keep, and the option documents: a FOREIGN tick's position between two of
// ours (node interleaves per entry; a generation runs as one entry), and
// async-context propagation (the callback runs in the pump's context, not the
// scheduling context; AsyncLocalStorage readers in a deferred 'finish' handler need default mode).
//
// On an exception in the pump, the throwing pair is dropped and callbacks after it
// go to the FRONT of the next generation, ahead of whatever the aborted drain
// scheduled; a pump is queued. Matches the binary: an escaping exception aborts that
// turn's drain, leaving later ticks to run at the next tick phase only if the loop
// gets there (a pending tick queue alone does not start a turn; without an
// uncaughtException handler the process dies).
//
//   const fastTick = require('./fast-tick');
//   this._tick = fastTick.resolve(opts);   // schedule | process.nextTick
//   this._tick(fn, arg);                   // (fn, arg) shape, like nextTick

// Read at resolve() time, not module load: mode can turn on after require (suite
// gate runs the whole tree under the pump). One env getter per session, never per tick.
function envForced() {
  return process.env.H2LEAN_BATCH_TICKS === '1';
}

class FastTick {
  // 64 slots = 32 pairs per generation before growth; saturation reaches a few
  // dozen, low load one or two -- the microbench's losing size the cursor store fixes.
  constructor(capacity) {
    this.capacity = capacity;
    this.ready = new Array(capacity); // [fn, arg, fn, arg, ...] up to readyCount
    this.readyCount = 0;
    this.idle = new Array(capacity); // the drained store, empty between turns
    this.scheduled = false; // a pump entry exists in the real tick queue
    // Reference the sessions hold: one closure per process, never per schedule.
    // Sessions must not mix routes -- a pump generation reordering against its own
    // native entries is the incoherence resolve() prevents -- so the resolved
    // reference is copied through streams and compat objects unchanged. Closure vs
    // bound method: one call frame, not two (item 47).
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
    // next pump: node's tail-of-queue -- a callback scheduled while tick A runs
    // runs after ticks queued before A.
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
      // Ticks behind the throw stay queued on node too: drain aborts, leftovers run
      // at next tick phase, if the loop gets there. Carry ours to the FRONT of the
      // next generation and queue a pump. The failed pair is gone as node's
      // throwing tick is; carrying it would re-run the thrower at every later
      // generation's head and starve survivors.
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
      // Drained store idle; release an oversized store now, the same one-oversized-
      // generation-does-not-pin-it rule FlatList applies (lib/flat-list.js), at the
      // point the store is provably empty.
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

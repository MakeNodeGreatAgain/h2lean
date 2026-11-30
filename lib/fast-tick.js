'use strict';

// A batched replacement for process.nextTick, built like lib/fast-timer.js is
// built: one module, one pump shared by every session in the process, and the
// callback order as the contract. The application opts in per server or client
// with `batchNextTick: true` (default false = node's own process.nextTick);
// H2LEAN_BATCH_TICKS=1 turns it on wherever the option is left undefined, so
// the whole suite can run under the pump and pin its event orders.
//
// What it changes: instead of one tick-queue entry per callback, callbacks
// land in a flat array and ONE real nextTick -- the pump -- drains them, so a
// busy server pays the scheduler entry once per event-loop turn instead of
// once per request. bench/micro/tick-cost.js prices the entry at ~0.1 us
// isolated while the server-measured marginal of one merged tick is
// 0.03-0.05 us (OPTIMIZATION.md item 46, the pump's paired numbers in item
// 47), which is why this removes ALL of a session's entries rather than
// merging two.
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
// On an exception inside the pump, the throwing pair is dropped and the
// callbacks after it are carried into the next generation, whose pump entry
// runs at the next turn. Measured on a live node: an exception escaping a
// tick aborts that turn's drain -- the ticks behind it stay in the queue and
// run at the next tick phase only if the event loop gets there (a pending
// tick queue alone does not start a turn, and without an uncaughtException
// handler the process dies), so the pump reproduces exactly that shape.
//
//   const fastTick = require('./fast-tick');
//   this._tick = fastTick.resolve(opts);   // schedule | process.nextTick
//   this._tick(fn, arg);                   // (fn, arg) shape, like nextTick

let ready = []; // callbacks awaiting the next pump run: [fn, arg, fn, arg, ...]
let idle = []; // the recycled array of the generation just drained
let scheduled = false; // a pump entry exists in the real tick queue

// Read at resolve() time, not at module load, so a process can turn the mode
// on after the library is required (the suite gate runs the whole tree under
// the pump this way). One env getter per session construction, never per tick.
function envForced() {
  return process.env.H2LEAN_BATCH_TICKS === '1';
}

function pump() {
  scheduled = false;
  const list = ready;
  // Re-entrant schedules during the drain push into `ready` -- the next
  // generation -- and queue the next pump, which is node's tail-of-the-queue
  // semantics: a callback scheduled while tick A runs executes after the
  // ticks that were queued before A did.
  ready = idle;
  idle = list;
  let i = 0;
  try {
    while (i < list.length) {
      const fn = list[i];
      fn(list[i + 1]);
      i += 2;
    }
  } catch (err) {
    // The ticks behind the throwing one stay queued on node too -- the drain
    // aborts, the leftovers run at the next tick phase, if the loop gets
    // there. Carry ours into the next generation, ahead of whatever the
    // aborted drain scheduled there, and make sure a pump is queued. The
    // failed pair is gone the way node's throwing tick is gone -- carrying it
    // too re-runs the thrower at the head of every later generation and
    // starves the survivors.
    if (i + 2 < list.length) {
      const rest = list.slice(i + 2);
      for (let k = rest.length - 1; k >= 0; k--) {
        ready.unshift(rest[k]);
      }
    }
    if (!scheduled && ready.length !== 0) {
      scheduled = true;
      process.nextTick(pump);
    }
    throw err;
  } finally {
    list.length = 0;
  }
}

function schedule(fn, arg) {
  ready.push(fn, arg);
  if (!scheduled) {
    scheduled = true;
    process.nextTick(pump);
  }
}

// The scheduler a session runs all of its ticks through. One reference per
// session keeps that session coherent -- its ticks must not mix routes, or
// a pump generation could reorder against its own native entries. The pump
// itself is one instance for the whole process: sessions in batch mode share
// it, sessions in the default mode never meet it.
function resolve(opts) {
  return ((opts && opts.batchNextTick) ?? envForced()) ? schedule : process.nextTick;
}

module.exports = { schedule, resolve };

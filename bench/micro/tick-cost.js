'use strict';
// The scheduler price a finish tick pays: one process.nextTick entry per finished
// stream against calling the same work inside a tick that exists anyway (what the
// finish fuse does) or inside one batched tick. An empty body isolates the
// scheduler's own cost (queue entry + drain step); the finishNT-shaped body shows
// how much of a per-request tick is the work itself. setImmediate is here because
// it is the standard advice against nextTick starvation -- and the wrong tool for
// event parity, node's own event orders ride nextTick.
//
//   node bench/micro/tick-cost.js
const { EventEmitter } = require('node:events');

const N = 1000000;
const M = 200000;

const obj = { x: 1, a: false, b: false, q: null };
const emitter = new EventEmitter();
emitter.on('error', () => {});
const stream = { x: 1, a: false, b: false, q: null, e: emitter };

function f0(s) {
  return s.x;
}

// finishNT's body: clear the queued bit, the two guards, flip the flag, emit.
function f1(s) {
  s.a = false;
  if (s.b || s.q !== null) {
    return 0;
  }
  s.b = true;
  s.e.emit('finish');
  return 1;
}

function sync(name, fn) {
  for (let i = 0; i < 100000; i++) {
    fn();
  }
  const t0 = process.hrtime.bigint();
  let sink = 0;
  for (let i = 0; i < N; i++) {
    sink += fn();
  }
  const ns = Number(process.hrtime.bigint() - t0) / N;
  console.log(`${name.padEnd(34)} ${ns.toFixed(1)} ns  (sink ${sink & 1})`);
}

// Schedules N entries and lets them drain; the sentinel runs last, so the window
// covers N schedule calls + N queue entries + N drain steps + N invocations.
function ticked(name, fn, arg, n) {
  return new Promise((resolve) => {
    setImmediate(() => {
      const t0 = process.hrtime.bigint();
      for (let i = 0; i < n; i++) {
        process.nextTick(fn, arg);
      }
      process.nextTick(() => {
        const ns = Number(process.hrtime.bigint() - t0) / n;
        console.log(`${name.padEnd(34)} ${ns.toFixed(1)} ns`);
        resolve();
      });
    });
  });
}

function immediate(name, fn, arg, n) {
  return new Promise((resolve) => {
    setImmediate(() => {
      const t0 = process.hrtime.bigint();
      for (let i = 0; i < n; i++) {
        setImmediate(fn, arg);
      }
      setImmediate(() => {
        const ns = Number(process.hrtime.bigint() - t0) / n;
        console.log(`${name.padEnd(34)} ${ns.toFixed(1)} ns`);
        resolve();
      });
    });
  });
}

function microtasked(name, fn, arg, n) {
  return new Promise((resolve) => {
    setImmediate(() => {
      const t0 = process.hrtime.bigint();
      for (let i = 0; i < n; i++) {
        queueMicrotask(() => fn(arg));
      }
      queueMicrotask(() => {
        const ns = Number(process.hrtime.bigint() - t0) / n;
        console.log(`${name.padEnd(34)} ${ns.toFixed(1)} ns`);
        resolve();
      });
    });
  });
}

(async () => {
  for (let round = 0; round < 2; round++) {
    sync('plain call, empty body', () => f0(obj));
    sync('plain call, finish body', () => f1(stream));
    await ticked('nextTick x N, empty body', f0, obj, N);
    await ticked('nextTick x N, finish body', f1, stream, N);
    // the batching idea: one entry whose body calls the work N times
    await new Promise((resolve) => {
      setImmediate(() => {
        const t0 = process.hrtime.bigint();
        process.nextTick(() => {
          for (let i = 0; i < N; i++) {
            f1(stream);
          }
          const ns = Number(process.hrtime.bigint() - t0) / N;
          console.log(`${'1 nextTick + N finish calls'.padEnd(34)} ${ns.toFixed(1)} ns`);
          resolve();
        });
      });
    });
    await microtasked('queueMicrotask x N, empty', f0, obj, N);
    await immediate('setImmediate x M, empty', f0, obj, M);
    console.log('---');
  }
})();

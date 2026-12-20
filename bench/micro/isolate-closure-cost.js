// Calibrated component probe: what a per-call arrow closure costs at an app-callback dispatch
// boundary (the server's 'stream' accept path / compat's 'request' emit), versus an arity-shaped
// isolate helper. Decision input for "hot dispatch boundaries must not allocate a closure per
// request" and for the lib/Readable.js isolateEmit2/isolateEmit4/isolateCall1 helpers.
//
//   N=200000 ROUNDS=5 node bench/micro/isolate-closure-cost.js
//
// Arms, identical emitter, listener set and listener work; only the dispatch shape moves:
//   inline      - try { e.emit(name, a, b) } catch -- written out at the site, no helper, no
//                 closure. The pre-isolation shape (lib/Readable.js before the DIVERGENCES 50
//                 boundary).
//   arrow-fresh - isolateAppCallback(() => e.emit(...)): a new JSFunction + context allocated
//                 EVERY call, capturing the site's variables. The shape e459e5d shipped at the
//                 accept path.
//   arrow-held  - one arrow created ONCE outside the loop over a fixed emitter: only the extra
//                 indirection frame, no per-call allocation. Isolates the allocation share.
//   arity       - isolateEmit2(e, name, a, b): the shipped helper -- one frame, one try/catch,
//                 no allocation.
// The catch arms also queue a process.nextTick drain only when the catch fires (never here),
// so the error contour costs nothing in the measured regime. Metric: process.cpuUsage()
// us/op, ABBA interleaved rounds, median + spread; GC share reported per arm.
'use strict';

const { EventEmitter } = require('node:events');
const { PerformanceObserver } = require('node:perf_hooks');
const { isolateAppCallback, isolateEmit2 } = require('../../lib/Readable');

const N = Number(process.env.N || 200000);
const ROUNDS = Number(process.env.ROUNDS || 5);

let sink = 0; // module-level so callbacks land and are not dead-code-eliminated
let gcMs = 0;
let gcCount = 0;
let gcArm = null;
const gcByArm = {};

new PerformanceObserver((list) => {
  for (const e of list.getEntries()) {
    gcMs += e.duration;
    gcCount++;
  }
}).observe({ entryTypes: ['gc'] });

// The app handler shape: two args, a couple of field reads. One listener, attached once --
// the per-op cost under test is the dispatch shape, not the subscription.
const HANDLER = (stream, headers) => {
  sink += stream.length + headers.length;
};

// A fixed emitter per arm-run so no arm pays construction.
function makeEmitter() {
  const e = new EventEmitter();
  e.on('stream', HANDLER);
  return e;
}

const fakeStream = { length: 64 };
const fakeHeaders = { length: 32 };

// arrow-held: the closure is created once, outside the timed loop, over a fixed emitter.
function makeHeld(emitter) {
  const held = () => emitter.emit('stream', fakeStream, fakeHeaders);
  return (n) => {
    for (let i = 0; i < n; i++) {
      isolateAppCallback(held);
    }
  };
}

const ARMS = [
  ['inline', (e) => (n) => {
    for (let i = 0; i < n; i++) {
      try {
        e.emit('stream', fakeStream, fakeHeaders);
      } catch (err) {
        sink += err === undefined ? 1 : 0;
      }
    }
  }],
  ['arrow-fresh', (e) => (n) => {
    // The site's shape: the closure captures the call's locals (receiver + the frame's
    // arguments), so a context and a JSFunction are allocated per call.
    const self = e;
    for (let i = 0; i < n; i++) {
      const stream = fakeStream;
      const headers = fakeHeaders;
      const flags = i & 1;
      const raw = fakeHeaders;
      isolateAppCallback(() => self.emit('stream', stream, headers, flags, raw));
    }
  }],
  ['arrow-held', (e) => makeHeld(e)],
  ['arity', (e) => (n) => {
    for (let i = 0; i < n; i++) {
      isolateEmit2(e, 'stream', fakeStream, fakeHeaders);
    }
  }]
];

function median(a) {
  const s = [...a].sort((x, y) => x - y);
  const m = s.length >> 1;
  return s.length % 2 ? s[m] : (s[m - 1] + s[m]) / 2;
}

function drain() {
  return new Promise((res) => setImmediate(res));
}

async function measure(make) {
  const e = makeEmitter();
  const fn = make(e);
  for (let i = 0; i < 3; i++) {
    fn(3000);
    await drain();
  }
  gcMs = 0;
  gcCount = 0;
  const c0 = process.cpuUsage();
  fn(N);
  await drain();
  await drain();
  const cpu = process.cpuUsage(c0);
  const gc = gcMs;
  gcByArm[gcArm] = { gc, gcCount };
  return (cpu.user + cpu.system) / N;
}

(async () => {
  console.log(`N=${N} rounds=${ROUNDS}`);
  const samples = Object.fromEntries(ARMS.map(([name]) => [name, []]));
  for (let r = 0; r < ROUNDS; r++) {
    const order = r % 2 === 0 ? ARMS : [...ARMS].reverse();
    for (const [name, make] of order) {
      gcArm = name;
      samples[name].push(await measure(make));
    }
  }
  const med = Object.fromEntries(ARMS.map(([name]) => [name, median(samples[name])]));
  for (const [name] of ARMS) {
    const s = samples[name];
    const g = gcByArm[name];
    console.log(`  ${name.padEnd(11)} ${med[name].toFixed(4)} us/op  spread=${(Math.max(...s) - Math.min(...s)).toFixed(4)}  [${s.map((v) => v.toFixed(4)).join(' ')}]  gc=${g.gc.toFixed(1)}ms/${g.gcCount}`);
  }
  console.log(`  arrow-fresh - inline    = ${(med['arrow-fresh'] - med.inline).toFixed(4)} us/op`);
  console.log(`  arrow-held  - inline    = ${(med['arrow-held'] - med.inline).toFixed(4)} us/op  (indirection only)`);
  console.log(`  arrow-fresh - arrow-held = ${(med['arrow-fresh'] - med['arrow-held']).toFixed(4)} us/op  (allocation share)`);
  console.log(`  arity       - arrow-held = ${(med.arity - med['arrow-held']).toFixed(4)} us/op`);
  console.log(`  sink=${sink}`);
})();

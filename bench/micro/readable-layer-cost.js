// Calibrated component probe: what the lib/Readable.js techniques mixin costs over a plain
// native Readable subclass -- the gate for "no measurable layer cost" over a plain subclass.
//
//   MODE=construct N=200000 node bench/micro/readable-layer-cost.js
//   MODE=attach    N=100000 node bench/micro/readable-layer-cost.js
//
// construct - only `new`: prices the native state the base constructs and the prototype
//             shape. The mixin adds no constructor, so `mixin - direct` must read ~0.
// attach    - construct + on('data')/on('end') + settle: prices the resume machinery and the
//             no-op _read() hook on a stream that carries no body.
//
// The `direct` arm declares _read() in the class body; the `mixin` arm receives the identical
// function through Object.assign(prototype, techniques) from lib/Readable.js. Same super()
// options, one user constructor in both. `stream` is the pre-adoption baseline for reference,
// not a parity target. Fresh object per operation, identical call shapes, CPU window drained
// to setImmediate; metric process.cpuUsage() us/op, ABBA interleaved rounds, median + spread.
// Own-property order is printed once to show the hidden class.
'use strict';

const { Stream, Readable } = require('node:stream');
const techniques = require('../../lib/Readable').techniques;

const MODE = process.env.MODE || 'construct';
const N = Number(process.env.N || (MODE === 'construct' ? 200000 : 100000));
const ROUNDS = Number(process.env.ROUNDS || 4);
const OPTIONS = { autoDestroy: false, emitClose: false };

let sink = 0; // module-level so async callbacks land and are not dead-code-eliminated

class DirectReadable extends Readable {
  constructor() {
    super(OPTIONS);
  }

  _read() {}
}

class MixinReadable extends Readable {
  constructor() {
    super(OPTIONS);
  }
}

Object.assign(MixinReadable.prototype, techniques);

function attach(s) {
  s.on('data', (c) => {
    sink += c.length;
  });
  s.on('end', () => {
    sink += 1;
  });
}

const ARMS = {
  construct: [
    ['stream', (n) => {
      for (let i = 0; i < n; i++) {
        const s = new Stream();
        if (s === null) {
          sink++;
        }
      }
    }],
    ['direct', (n) => {
      for (let i = 0; i < n; i++) {
        const s = new DirectReadable();
        if (s === null) {
          sink++;
        }
      }
    }],
    ['mixin', (n) => {
      for (let i = 0; i < n; i++) {
        const s = new MixinReadable();
        if (s === null) {
          sink++;
        }
      }
    }]
  ],
  attach: [
    ['stream', (n) => {
      for (let i = 0; i < n; i++) {
        attach(new Stream());
      }
    }],
    ['direct', (n) => {
      for (let i = 0; i < n; i++) {
        attach(new DirectReadable());
      }
    }],
    ['mixin', (n) => {
      for (let i = 0; i < n; i++) {
        attach(new MixinReadable());
      }
    }]
  ],
  // Delivery cost: native push() vs the gate's direct-emit path, both on a flowing
  // stream with one 'data' listener and an empty buffer. The chunk is a fresh 2 KB
  // view per operation so neither arm reuses a buffer the other could have cached.
  gate: [
    ['direct', (n) => {
      const s = new DirectReadable();
      s.on('data', (c) => {
        sink += c.length;
      });
      const chunk = Buffer.alloc(2048, 1);
      s.push(chunk); // clear kReading before the timed loop
      for (let i = 0; i < n; i++) {
        s.push(chunk);
      }
    }],
    ['mixin', (n) => {
      const s = new MixinReadable();
      s.on('data', (c) => {
        sink += c.length;
      });
      const chunk = Buffer.alloc(2048, 1);
      s._emitData(chunk); // clear kReading before the timed loop
      for (let i = 0; i < n; i++) {
        s._emitData(chunk);
      }
    }]
  ]
};

function drain() {
  return new Promise((res) => setImmediate(res));
}

async function measure(fn) {
  for (let i = 0; i < 3; i++) {
    fn(3000);
    await drain();
  }
  const c0 = process.cpuUsage();
  fn(N);
  await drain();
  await drain();
  const cpu = process.cpuUsage(c0);
  return (cpu.user + cpu.system) / N;
}

function median(a) {
  const s = [...a].sort((x, y) => x - y);
  const m = s.length >> 1;
  return s.length % 2 ? s[m] : (s[m - 1] + s[m]) / 2;
}

(async () => {
  const arms = ARMS[MODE];
  if (!arms) {
    throw new Error(`unknown MODE=${MODE}; have ${Object.keys(ARMS).join(', ')}`);
  }
  console.log(`MODE=${MODE} N=${N} rounds=${ROUNDS}`);
  for (const [name, make] of [
    ['stream', () => new Stream()],
    ['direct', () => new DirectReadable()],
    ['mixin', () => new MixinReadable()]
  ]) {
    console.log(`  ${name.padEnd(7)} own: ${Object.getOwnPropertyNames(make()).join(',')}`);
  }
  const samples = Object.fromEntries(arms.map(([name]) => [name, []]));
  for (let r = 0; r < ROUNDS; r++) {
    const order = r % 4 < 2 ? arms : [...arms].reverse();
    for (const [name, fn] of order) {
      samples[name].push(await measure(fn));
    }
  }
  const med = Object.fromEntries(arms.map(([name]) => [name, median(samples[name])]));
  for (const [name] of arms) {
    const s = samples[name];
    console.log(`  ${name.padEnd(7)} ${med[name].toFixed(4)} us/op  spread=${(Math.max(...s) - Math.min(...s)).toFixed(4)}  [${s.map((v) => v.toFixed(4)).join(' ')}]`);
  }
  console.log(`  mixin - direct = ${(med.mixin - med.direct).toFixed(4)} us/op (x${(med.mixin / med.direct).toFixed(3)})`);
  console.log(`  sink=${sink}`);
})();

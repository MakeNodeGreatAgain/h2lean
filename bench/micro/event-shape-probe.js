'use strict';
// Standalone probe behind OPTIMIZATION.md item 99: the `extends EventEmitter`
// shape h2lean uses, measured with the preseed applied after super() and with
// EventEmitter.init re-entered for its shapeMode flag. Mirrors the eventshape
// arms of bench/micro/readable-vs-duplex.js at a smaller call footprint.
// Usage: N=200000 ROUNDS=5 node bench/micro/event-shape-probe.js
const { EventEmitter } = require('node:events');
const N = Number(process.env.N || 200000);
const ROUNDS = Number(process.env.ROUNDS || 5);
const CHUNKS = 8;
const body = Buffer.alloc(2048);
let sink = 0;

function lit() {
  return {
    close: undefined, error: undefined, prefinish: undefined, finish: undefined,
    drain: undefined, data: undefined, end: undefined, readable: undefined
  };
}

class Plain extends EventEmitter {}

class Reinit extends EventEmitter {
  constructor() {
    super();
    this._events = lit();
    EventEmitter.init.call(this);
  }
}

class SetOnly extends EventEmitter {
  constructor() {
    super();
    this._events = lit();
  }
}

const arms = {
  plain: () => {
    for (let i = 0; i < N; i++) {
      const s = new Plain();
      s.on('data', (c) => {
        sink += c.length;
      });
      for (let k = 0; k < CHUNKS; k++) {
        s.emit('data', body);
      }
    }
  },
  'set-only': () => {
    for (let i = 0; i < N; i++) {
      const s = new SetOnly();
      s.on('data', (c) => {
        sink += c.length;
      });
      for (let k = 0; k < CHUNKS; k++) {
        s.emit('data', body);
      }
    }
  },
  reinit: () => {
    for (let i = 0; i < N; i++) {
      const s = new Reinit();
      s.on('data', (c) => {
        sink += c.length;
      });
      for (let k = 0; k < CHUNKS; k++) {
        s.emit('data', body);
      }
    }
  }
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
  fn();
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
  const names = Object.keys(arms);
  const samples = Object.fromEntries(names.map((n) => [n, []]));
  for (let r = 0; r < ROUNDS; r++) {
    const order = r % 2 === 0 ? names : [...names].reverse();
    for (const n of order) {
      samples[n].push(await measure(arms[n]));
    }
  }
  for (const n of names) {
    console.log(n.padEnd(10), median(samples[n]).toFixed(6), 'us/op  samples:', samples[n].map((x) => x.toFixed(4)).join(' '));
  }
  console.log('sink', sink);
})();

// Verifies the tick-attribution methodology and the fast-tick technique
//
//   MODE=count CHUNKS=8 N=2000 taskset -c 0-7 node bench/micro/readable-ticks.js
//   MODE=stacks CHUNKS=8 N=200 node bench/micro/readable-ticks.js
//   MODE=price N=200000 ROUNDS=7 taskset -c 0-7 node bench/micro/readable-ticks.js
//   MODE=endchain N=50000 ROUNDS=7 taskset -c 0-7 node bench/micro/readable-ticks.js
//
// count   - monkey-patches process.nextTick while fresh streams are created, fed and
//           drained; reports real nextTick entries per request per arm/regime (§0.2
//           claims async ~4-6/req, sync ~2-3/req). Legal for attribution, never in prod.
// stacks  - same patch, captures a stack per call and aggregates the scheduling site so
//           the per-arm entries can be attributed to resume_/maybeReadMore_/end/close.
// price   - cost of scheduling K no-op callbacks per batch through process.nextTick
//           versus lib/fast-tick.js schedule (one real tick per turn) (§0.5).
// endchain- a 3-tick end -> destroy -> close chain per stream on process.nextTick versus
//           fast-tick (the shape §2.4/§3.7 proposes to put behind this._tick).
'use strict';

const { EventEmitter } = require('node:events');
const { Readable, Duplex } = require('node:stream');
const fastTick = require('../../lib/fast-tick');

const MODE = process.env.MODE || 'count';
const CHUNKS = Number(process.env.CHUNKS || 8);
const CSZ = Number(process.env.CSZ || 2048);
const N = Number(process.env.N || 2000);
const ROUNDS = Number(process.env.ROUNDS || 7);

const body = Buffer.alloc(CSZ, 0x61);
let sink = 0;

class RStream extends Readable {
  _read() {}

  write(chunk, encoding, cb) {
    sink += chunk.length;
    if (typeof encoding === 'function') {
      encoding();
    } else if (typeof cb === 'function') {
      cb();
    }
  }

  end(chunk, encoding, cb) {
    if (typeof chunk === 'function') {
      chunk();
    } else if (typeof encoding === 'function') {
      encoding();
    } else if (typeof cb === 'function') {
      cb();
    }
  }
}

class GateStream extends Readable {
  _read() {}

  _emitData(chunk) {
    const st = this._readableState;
    if (this.readableFlowing && this.listenerCount('data') > 0 &&
        st.length === 0 && !st.decoding && !st.reading && st.buffer.length === 0) {
      this.emit('data', chunk);
    } else {
      this.push(chunk);
    }
  }
}

class DStream extends Duplex {
  constructor() {
    super({ allowHalfOpen: true, decodeStrings: false, autoDestroy: false });
  }

  _read() {}

  _write(chunk, _e, cb) {
    sink += chunk.length;
    cb();
  }

  _final(cb) {
    cb();
  }
}

function feedPush(s) {
  for (let k = 0; k < CHUNKS; k++) {
    s.push(body);
  }
  s.push(null);
}

// Each arm builds a fresh stream, consumes it, and resolves when the 'end' event fires
// (or immediately for the bare EventEmitter baseline).
const ARMS = {
  ee: () => {
    const s = new EventEmitter();
    s.on('data', (c) => {
      sink += c.length;
    });
    s.on('end', () => {
      sink += 1;
    });
    for (let k = 0; k < CHUNKS; k++) {
      s.emit('data', body);
    }
    s.emit('end');
  },
  'readable-async': () => {
    const s = new RStream();
    s.on('data', (c) => {
      sink += c.length;
    });
    s.on('end', () => {
      sink += 1;
    });
    feedPush(s);
  },
  'readable-read0': () => {
    const s = new RStream();
    s.read(0);
    s.on('data', (c) => {
      sink += c.length;
    });
    s.on('end', () => {
      sink += 1;
    });
    feedPush(s);
  },
  'readable-kick': () => {
    const s = new RStream();
    s.read();
    s.on('data', (c) => {
      sink += c.length;
    });
    s.on('end', () => {
      sink += 1;
    });
    feedPush(s);
  },
  'readable-gate': () => {
    const s = new GateStream();
    s.on('data', (c) => {
      sink += c.length;
    });
    s.on('end', () => {
      sink += 1;
    });
    for (let k = 0; k < CHUNKS; k++) {
      s._emitData(body);
    }
    s.push(null);
  },
  'readable-paused': () => {
    const s = new RStream();
    s.on('readable', () => {
      let c;
      while ((c = s.read()) !== null) {
        sink += c.length;
      }
    });
    s.on('end', () => {
      sink += 1;
    });
    feedPush(s);
  },
  'duplex-async': () => {
    const s = new DStream();
    s.on('data', (c) => {
      sink += c.length;
    });
    s.on('end', () => {
      sink += 1;
    });
    feedPush(s);
  },
  'duplex-read0': () => {
    const s = new DStream();
    s.read(0);
    s.on('data', (c) => {
      sink += c.length;
    });
    s.on('end', () => {
      sink += 1;
    });
    feedPush(s);
  }
};

function drain() {
  return new Promise((res) => setImmediate(res));
}

async function countArm(make) {
  for (let i = 0; i < 200; i++) {
    make();
  }
  await drain();
  await drain();
  const orig = process.nextTick;
  let count = 0;
  process.nextTick = function (fn, ...a) {
    count++;
    return orig.call(process, fn, ...a);
  };
  try {
    for (let i = 0; i < N; i++) {
      make();
    }
    await drain();
    await drain();
  } finally {
    process.nextTick = orig;
  }
  return count / N;
}

async function stacksArm(make) {
  const orig = process.nextTick;
  const sites = new Map();
  process.nextTick = function (fn, ...a) {
    const line = (new Error().stack || '').split('\n')[2] || '?';
    const site = line.trim().replace(/^at\s+/, '');
    sites.set(site, (sites.get(site) || 0) + 1);
    return orig.call(process, fn, ...a);
  };
  try {
    for (let i = 0; i < N; i++) {
      make();
    }
    await drain();
    await drain();
  } finally {
    process.nextTick = orig;
  }
  return sites;
}

function median(a) {
  const s = [...a].sort((x, y) => x - y);
  const m = s.length >> 1;
  return s.length % 2 ? s[m] : (s[m - 1] + s[m]) / 2;
}

// price: schedule K no-op callbacks in one turn, drain, repeat B times inside the CPU
// window. `drain-only` is the baseline (one await setImmediate per turn, no callbacks);
// its per-batch CPU is subtracted before dividing by K so the event-loop wake-up cost
// does not mask the scheduler difference. nextTick pays K entries, fast-tick pays one
// pump entry per K callbacks.
async function price() {
  const B = N;
  const arms = [['drain-only', 0, false]];
  for (const K of [1, 8, 64]) {
    arms.push([`nextTick K=${K}`, K, false]);
    arms.push([`fast-tick K=${K}`, K, true]);
  }
  const samples = Object.fromEntries(arms.map(([name]) => [name, []]));
  for (let r = 0; r < ROUNDS; r++) {
    const order = r % 2 === 0 ? arms : [...arms].reverse();
    for (const [name, K, fast] of order) {
      const sched = fast ? fastTick.schedule : process.nextTick;
      for (let w = 0; w < 2000; w++) {
        for (let k = 0; k < K; k++) {
          sched(noop, null);
        }
        await drain();
      }
      const c0 = process.cpuUsage();
      for (let b = 0; b < B; b++) {
        for (let k = 0; k < K; k++) {
          sched(noop, null);
        }
        await drain();
      }
      const cpu = process.cpuUsage(c0);
      samples[name].push((cpu.user + cpu.system) / B);
    }
  }
  const med = Object.fromEntries(arms.map(([name]) => [name, median(samples[name])]));
  const drainOnly = med['drain-only'];
  console.log(`MODE=price N=${N} rounds=${ROUNDS} sink=${sink} drain-only=${drainOnly.toFixed(4)} us/batch`);
  for (const [name, K] of arms) {
    if (K === 0) {
      continue;
    }
    const s = samples[name].map((v) => (v - drainOnly) / K);
    console.log(`  ${name.padEnd(18)} ${median(s).toFixed(4)} us/cb net  [${s.map((v) => v.toFixed(4)).join(' ')}]`);
  }
  console.log(`  raw per-batch ms: ${arms.map(([name]) => `${name}=${med[name].toFixed(4)}`).join(' ')}`);
}

function noop() {
  sink += 1;
}

// endchain: per stream schedule 3 ticks chained end -> destroy -> close, all no-op work
// except the three schedule calls.
const END_ARMS = {
  'nextTick-3': () => {
    process.nextTick(function end() {
      process.nextTick(function destroy() {
        process.nextTick(function close() {
          sink += 1;
        });
      });
    });
  },
  'fastTick-3': () => {
    fastTick.schedule(function end() {
      fastTick.schedule(function destroy() {
        fastTick.schedule(function close() {
          sink += 1;
        });
      });
    });
  }
};

async function endchain() {
  const names = Object.keys(END_ARMS);
  const samples = Object.fromEntries(names.map((name) => [name, []]));
  for (let r = 0; r < ROUNDS; r++) {
    const order = r % 2 === 0 ? names : [...names].reverse();
    for (const name of order) {
      const fn = END_ARMS[name];
      for (let w = 0; w < 2000; w++) {
        fn();
      }
      await drain();
      const c0 = process.cpuUsage();
      for (let b = 0; b < N; b++) {
        fn();
      }
      await drain();
      await drain();
      const cpu = process.cpuUsage(c0);
      samples[name].push((cpu.user + cpu.system) / N);
    }
  }
  console.log(`MODE=endchain N=${N} rounds=${ROUNDS} sink=${sink} (us per 3-tick stream end chain)`);
  for (const name of names) {
    const s = samples[name];
    console.log(`  ${name.padEnd(14)} ${median(s).toFixed(4)} us/stream  [${s.map((v) => v.toFixed(4)).join(' ')}]`);
  }
}

(async () => {
  if (MODE === 'price') {
    return price();
  }
  if (MODE === 'endchain') {
    return endchain();
  }
  if (MODE === 'stacks') {
    for (const name of Object.keys(ARMS)) {
      const sites = await stacksArm(ARMS[name]);
      console.log(`ARM ${name} chunks=${CHUNKS} N=${N}`);
      const rows = [...sites.entries()].sort((a, b) => b[1] - a[1]);
      for (const [site, count] of rows) {
        console.log(`  ${(count / N).toFixed(3)}/req  ${site}`);
      }
    }
    return;
  }
  console.log(`MODE=count chunks=${CHUNKS}x${CSZ}B N=${N} sink=${sink} (real process.nextTick entries/req)`);
  for (const name of Object.keys(ARMS)) {
    const ticks = await countArm(ARMS[name]);
    console.log(`  ${name.padEnd(16)} ${ticks.toFixed(3)} nextTick entries/req`);
  }
})();

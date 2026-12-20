// Calibrated component probe: what `class X extends Readable` costs versus
// `class X extends Duplex` for a stream that is fed by the session and consumed by the
// application -- the decision input for replacing h2lean's hand-rolled Duplex-surface shim
// (lib/Http2Stream.js, `extends Stream`, OPTIMIZATION.md item 42) with node's native
// Readable plus a hand-rolled writable half.
//
//   MODE=construct N=200000 node bench/micro/readable-vs-duplex.js
//   MODE=attach    N=100000 node bench/micro/readable-vs-duplex.js
//   MODE=deliver CHUNKS=8 CSZ=2048 N=20000 node bench/micro/readable-vs-duplex.js
//   MODE=end       N=50000 node bench/micro/readable-vs-duplex.js
//   MODE=surface CHUNKS=8 CSZ=2048 N=10000 node bench/micro/readable-vs-duplex.js
//   MODE=eventshape N=200000 node bench/micro/readable-vs-duplex.js
//   MODE=fromlist  node bench/micro/readable-vs-duplex.js
//   MODE=ticks     node bench/micro/readable-vs-duplex.js
//
// Read with OPTIMIZATION.md items 41/42. The modes are split
// because they answer different questions and want different windows:
//
//   construct   - only `new`, no events: prices the two state objects, the arrays and the
//                 per-state closure (the "Option 1" field/closure class of cost).
//   attach      - construct + on('data')/on('end') + settle: prices the resume() machinery
//                 and the EOF lifecycle ticks, i.e. the fixed per-stream cost of a stream
//                 that carries no body at all.
//   deliver     - construct + attach + CHUNKS pushes + push(null) + settle: the per-chunk
//                 push -> flow -> read -> emit path.
//   end         - construct + attach + push(null) + end() + settle: the writable finish
//                 path, which a Readable does not have and a hand-rolled half does not pay.
//   surface     - the consumer surfaces (data/read/await/pipe) on the same Readable.
//   eventshape  - the pre-shaped 8-key `_events` map Duplex installs versus a plain
//                 EventEmitter, to price the shape-mode trick the analysis credits.
//   fromlist    - correctness + copy cost of read() over one chunk versus two.
//   ticks       - how many process.nextTick entries one stream schedules per body size.
//
// Every arm creates a fresh object per request (allocation included), uses identical chunk
// counts/sizes, and the CPU window is drained to setImmediate so that the asynchronous
// delivery and EOF ticks land inside it. Metric: process.cpuUsage() us/request, ABBA
// interleaved over ROUNDS rounds, median + full sample list.
'use strict';

const { EventEmitter } = require('node:events');
const { Stream, Readable, Duplex, Writable } = require('node:stream');
const { preshapeEvents } = require('../../lib/utils');

const MODE = process.env.MODE || 'deliver';
const CHUNKS = Number(process.env.CHUNKS || 8);
const CSZ = Number(process.env.CSZ || 2048);
const N = Number(process.env.N || (MODE === 'construct' ? 200000 : 20000));
const ROUNDS = Number(process.env.ROUNDS || 5);

const body = Buffer.alloc(CSZ, 0x61);
let sink = 0; // module-level so async callbacks land and are not dead-code-eliminated

// ---------------------------------------------------------------------------------------
// Stream shapes. All three put their methods on the prototype, which is how node's own
// Http2Stream is shaped (internal/http2/core.js passes `{}` to super and supplies
// _read/_write/_final on the prototype), so the comparison is not biased by per-stream
// option closures.
// ---------------------------------------------------------------------------------------

// The proposal: native Readable for the inbound half, writable half by hand (h2lean stages
// request bytes itself, so the write path only has to accept and account for them).
class RStream extends Readable {
  _read() { /* the session pushes; there is nothing to pull */ }

  write(chunk, encoding, cb) {
    sink += typeof chunk === 'string' ? chunk.length : chunk.length;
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

// Technique 2.3 from readable-optimizations.md: the session calls an internal gate
// method instead of push(); when the consumer is flowing with a 'data' listener and the
// buffer is empty, emit('data') directly and fall back to the native push() otherwise.
// This deliberately skips the push ladder / addChunk / maybeReadMore tick, so it changes
// same-tick ordering for mixed consumers -- the probe measures the ceiling only.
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

// Node's Http2Stream shape: one mutated options object, both halves live.
class DStream extends Duplex {
  constructor() {
    super({ allowHalfOpen: true, decodeStrings: false, autoDestroy: false });
  }

  _read() { /* the session pushes */ }

  _write(chunk, encoding, cb) {
    sink += chunk.length;
    cb();
  }

  _final(cb) {
    cb();
  }
}

// Same stream through the no-options constructor path (node-duplex-source-fix.md Option 2):
// the three flags node sets on the options object are applied after super() instead, so no
// options object is allocated and neither state constructor takes its options branch.
class DStreamNoOpts extends Duplex {
  constructor() {
    super();
    this._readableState.autoDestroy = false;
    this._writableState.autoDestroy = false;
    this._writableState.decodeStrings = false;
  }

  _read() { /* the session pushes */ }

  _write(chunk, encoding, cb) {
    sink += chunk.length;
    cb();
  }

  _final(cb) {
    cb();
  }
}

// The current bench shape (bench/micro/duplex-cost.js `native`): read/write/final supplied
// as option functions, so Duplex installs three own method properties per stream.
function dStreamOptClosures() {
  return new Duplex({
    read() { /* the session pushes */ },
    write(chunk, _e, cb) {
      sink += chunk.length;
      cb();
    },
    final(cb) {
      cb();
    }
  });
}

function feed(s) {
  for (let k = 0; k < CHUNKS; k++) {
    s.push(body);
  }
  s.push(null);
}

// ---------------------------------------------------------------------------------------
// Arms
// ---------------------------------------------------------------------------------------

const ARMS = {};

// ---- construct ------------------------------------------------------------------------
ARMS.construct = [
  ['ee', (n) => {
    for (let i = 0; i < n; i++) {
      const o = new EventEmitter();
      if (o === null) {
        sink++;
      }
    }
  }],
  ['stream', (n) => {
    for (let i = 0; i < n; i++) {
      const o = new Stream();
      if (o === null) {
        sink++;
      }
    }
  }],
  ['readable', (n) => {
    for (let i = 0; i < n; i++) {
      const o = new RStream();
      if (o === null) {
        sink++;
      }
    }
  }],
  ['readable-opts', (n) => {
    for (let i = 0; i < n; i++) {
      const o = new Readable({ read() {} });
      if (o === null) {
        sink++;
      }
    }
  }],
  ['duplex', (n) => {
    for (let i = 0; i < n; i++) {
      const o = new DStream();
      if (o === null) {
        sink++;
      }
    }
  }],
  ['duplex-noopts', (n) => {
    for (let i = 0; i < n; i++) {
      const o = new DStreamNoOpts();
      if (o === null) {
        sink++;
      }
    }
  }],
  ['duplex-optfn', (n) => {
    for (let i = 0; i < n; i++) {
      const o = dStreamOptClosures();
      if (o === null) {
        sink++;
      }
    }
  }]
];

// ---- attach (no body) -----------------------------------------------------------------
ARMS.attach = [
  ['ee', (n) => {
    for (let i = 0; i < n; i++) {
      const s = new EventEmitter();
      s.on('data', (c) => {
        sink += c.length;
      });
      s.on('end', () => {
        sink += 1;
      });
    }
  }],
  ['readable', (n) => {
    for (let i = 0; i < n; i++) {
      const s = new RStream();
      s.on('data', (c) => {
        sink += c.length;
      });
      s.on('end', () => {
        sink += 1;
      });
    }
  }],
  ['duplex', (n) => {
    for (let i = 0; i < n; i++) {
      const s = new DStream();
      s.on('data', (c) => {
        sink += c.length;
      });
      s.on('end', () => {
        sink += 1;
      });
    }
  }]
];

// ---- deliver --------------------------------------------------------------------------
ARMS.deliver = [
  ['ee', (n) => {
    for (let i = 0; i < n; i++) {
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
    }
  }],
  ['readable', (n) => {
    for (let i = 0; i < n; i++) {
      const s = new RStream();
      s.on('data', (c) => {
        sink += c.length;
      });
      s.on('end', () => {
        sink += 1;
      });
      feed(s);
    }
  }],
  // one consumer-side read() clears kSync, so every later push takes the direct-emit
  // branch of addChunk instead of buffering and draining through the flow loop.
  ['readable-read0', (n) => {
    for (let i = 0; i < n; i++) {
      const s = new RStream();
      s.read(0);
      s.on('data', (c) => {
        sink += c.length;
      });
      s.on('end', () => {
        sink += 1;
      });
      feed(s);
    }
  }],
  // Technique 2.1 from readable-optimizations.md: the session, not the consumer, calls
  // read() once right after construction to clear kSync before the first push.
  ['readable-kick', (n) => {
    for (let i = 0; i < n; i++) {
      const s = new RStream();
      s.read();
      s.on('data', (c) => {
        sink += c.length;
      });
      s.on('end', () => {
        sink += 1;
      });
      feed(s);
    }
  }],
  // Technique 2.3 from readable-optimizations.md: session-driven _emitData gate with
  // native push() fallback (the session feeds through the gate below).
  ['readable-gate', (n) => {
    for (let i = 0; i < n; i++) {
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
    }
  }],
  ['duplex', (n) => {
    for (let i = 0; i < n; i++) {
      const s = new DStream();
      s.on('data', (c) => {
        sink += c.length;
      });
      s.on('end', () => {
        sink += 1;
      });
      feed(s);
    }
  }],
  ['duplex-read0', (n) => {
    for (let i = 0; i < n; i++) {
      const s = new DStream();
      s.read(0);
      s.on('data', (c) => {
        sink += c.length;
      });
      s.on('end', () => {
        sink += 1;
      });
      feed(s);
    }
  }]
];

// ---- end (0-byte body, full lifecycle) ------------------------------------------------
ARMS.end = [
  ['ee', (n) => {
    for (let i = 0; i < n; i++) {
      const s = new EventEmitter();
      s.on('data', (c) => {
        sink += c.length;
      });
      s.on('end', () => {
        sink += 1;
      });
      s.emit('end');
    }
  }],
  ['readable-handend', (n) => {
    for (let i = 0; i < n; i++) {
      const s = new RStream();
      s.on('data', (c) => {
        sink += c.length;
      });
      s.on('end', () => {
        sink += 1;
      });
      s.end();
      s.push(null);
    }
  }],
  ['duplex', (n) => {
    for (let i = 0; i < n; i++) {
      const s = new DStream();
      s.on('data', (c) => {
        sink += c.length;
      });
      s.on('end', () => {
        sink += 1;
      });
      s.end();
      s.push(null);
    }
  }]
];

// ---- surface (consumer shapes on the same object) -------------------------------------
ARMS.surface = [
  ['readable-data', (n) => {
    for (let i = 0; i < n; i++) {
      const s = new RStream();
      s.on('data', (c) => {
        sink += c.length;
      });
      s.on('end', () => {
        sink += 1;
      });
      feed(s);
    }
  }],
  ['readable-read', (n) => {
    for (let i = 0; i < n; i++) {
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
      feed(s);
    }
  }],
  ['readable-await', (n) => {
    for (let i = 0; i < n; i++) {
      const s = new RStream();
      feed(s);
      (async () => {
        for await (const c of s) {
          sink += c.length;
        }
        sink += 1;
      })();
    }
  }],
  ['readable-pipe', (n) => {
    for (let i = 0; i < n; i++) {
      const s = new RStream();
      const out = new Writable({
        write(c, _e, cb) {
          sink += c.length;
          cb();
        }
      });
      out.on('finish', () => {
        sink += 1;
      });
      s.pipe(out);
      feed(s);
    }
  }],
  ['duplex-data', (n) => {
    for (let i = 0; i < n; i++) {
      const s = new DStream();
      s.on('data', (c) => {
        sink += c.length;
      });
      s.on('end', () => {
        sink += 1;
      });
      feed(s);
    }
  }],
  ['duplex-read', (n) => {
    for (let i = 0; i < n; i++) {
      const s = new DStream();
      s.on('readable', () => {
        let c;
        while ((c = s.read()) !== null) {
          sink += c.length;
        }
      });
      s.on('end', () => {
        sink += 1;
      });
      feed(s);
    }
  }],
  ['duplex-await', (n) => {
    for (let i = 0; i < n; i++) {
      const s = new DStream();
      feed(s);
      (async () => {
        for await (const c of s) {
          sink += c.length;
        }
        sink += 1;
      })();
    }
  }],
  ['duplex-pipe', (n) => {
    for (let i = 0; i < n; i++) {
      const s = new DStream();
      const out = new Writable({
        write(c, _e, cb) {
          sink += c.length;
          cb();
        }
      });
      out.on('finish', () => {
        sink += 1;
      });
      s.pipe(out);
      feed(s);
    }
  }]
];

// ---- eventshape -----------------------------------------------------------------------
// Duplex pre-shapes `_events` with the eight common keys and enters EventEmitter shape
// mode. This arm isolates that trick: same object count, only the map construction differs.
ARMS.eventshape = [
  ['ee-plain', (n) => {
    for (let i = 0; i < n; i++) {
      const s = new EventEmitter();
      s.on('data', (c) => {
        sink += c.length;
      });
      for (let k = 0; k < CHUNKS; k++) {
        s.emit('data', body);
      }
    }
  }],
  ['ee-preshaped', (n) => {
    for (let i = 0; i < n; i++) {
      const s = Object.create(EventEmitter.prototype);
      s._events = {
        close: undefined,
        error: undefined,
        prefinish: undefined,
        finish: undefined,
        drain: undefined,
        data: undefined,
        end: undefined,
        readable: undefined
      };
      EventEmitter.call(s);
      s.on('data', (c) => {
        sink += c.length;
      });
      for (let k = 0; k < CHUNKS; k++) {
        s.emit('data', body);
      }
    }
  }],
  ['extends-plain', (n) => {
    class PlainEE extends EventEmitter {}
    for (let i = 0; i < n; i++) {
      const s = new PlainEE();
      s.on('data', (c) => {
        sink += c.length;
      });
      for (let k = 0; k < CHUNKS; k++) {
        s.emit('data', body);
      }
    }
  }],
  ['extends-preshaped', (n) => {
    class ShapedEE extends EventEmitter {
      constructor() {
        super();
        preshapeEvents(this);
      }
    }
    for (let i = 0; i < n; i++) {
      const s = new ShapedEE();
      s.on('data', (c) => {
        sink += c.length;
      });
      for (let k = 0; k < CHUNKS; k++) {
        s.emit('data', body);
      }
    }
  }]
];

// ---------------------------------------------------------------------------------------
// Harness
// ---------------------------------------------------------------------------------------

function drain() {
  return new Promise((res) => setImmediate(res));
}

async function measure(fn) {
  for (let i = 0; i < 3; i++) {
    fn(3000); // warm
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

// ---- fromlist: read() over one chunk versus two, and reference identity ------------------
function fromlist() {
  const s = new RStream();
  s.push(body);
  const one = s.read();
  console.log(`  one chunk: read() returned ${one === body ? 'the SAME buffer (no copy)' : 'a copy'} (${one.length} B)`);

  const a = Buffer.alloc(CSZ >> 1, 0x61);
  const b = Buffer.alloc(CSZ >> 1, 0x62);
  const s2 = new RStream();
  s2.push(a);
  s2.push(b);
  const first = s2.read(CSZ);
  console.log(`  two chunks read(${CSZ}): returned length ${first.length}, joined=${first !== a && first !== b} (first byte ${first[0]}, second half ${first[CSZ >> 1]})`);

  // cost of delivering the same bytes as one buffer versus two half buffers through read().
  const N2 = Number(process.env.N || 200000);
  const rounds = [];
  for (let r = 0; r < ROUNDS; r++) {
    const t = [];
    for (const shape of ['one', 'two']) {
      const s3 = new RStream();
      for (let i = 0; i < 3000; i++) {
        if (shape === 'one') {
          s3.push(body);
        } else {
          s3.push(a); s3.push(b);
        }
        const c = s3.read(CSZ);
        sink += c.length;
      }
      const c0 = process.cpuUsage();
      for (let i = 0; i < N2; i++) {
        if (shape === 'one') {
          s3.push(body);
        } else {
          s3.push(a); s3.push(b);
        }
        const c = s3.read(CSZ);
        sink += c.length;
      }
      t.push(process.cpuUsage(c0).user / N2);
    }
    rounds.push(t);
  }
  const med = (i) => median(rounds.map((x) => x[i]));
  console.log(`  read(${CSZ}) as 1 chunk ${med(0).toFixed(4)} us/op, as 2x${CSZ >> 1} ${med(1).toFixed(4)} us/op, 2-chunk penalty ${(med(1) - med(0)).toFixed(4)} us/op (synchronous push+read, no drain)`);
}

// ---- ticks: process.nextTick entries per stream ----------------------------------------
async function ticks() {
  const orig = process.nextTick;
  const counts = {};
  for (const [label, make] of [
    ['readable', () => new RStream()],
    ['duplex', () => new DStream()]
  ]) {
    for (const chunks of [1, 8, 128]) {
      let n = 0;
      process.nextTick = function (fn, ...a) {
        n++;
        return orig.call(process, fn, ...a);
      };
      for (let i = 0; i < 1000; i++) {
        const s = make();
        s.on('data', (c) => {
          sink += c.length;
        });
        s.on('end', () => {
          sink += 1;
        });
        for (let k = 0; k < chunks; k++) {
          s.push(body);
        }
        s.push(null);
      }
      process.nextTick = orig;
      await drain();
      await drain();
      counts[`${label}/${chunks}`] = n / 1000;
    }
  }
  for (const k of Object.keys(counts)) {
    console.log(`  ${k.padEnd(14)} ${counts[k].toFixed(3)} nextTick entries/stream`);
  }
}

// ---------------------------------------------------------------------------------------

(async () => {
  if (MODE === 'fromlist') {
    return fromlist();
  }
  if (MODE === 'ticks') {
    return ticks();
  }

  const arms = ARMS[MODE];
  if (!arms) {
    throw new Error(`unknown MODE=${MODE}; have ${Object.keys(ARMS).join(', ')}`);
  }
  const samples = Object.fromEntries(arms.map(([name]) => [name, []]));
  for (let r = 0; r < ROUNDS; r++) {
    const order = r % 2 === 0 ? arms : [...arms].reverse();
    for (const [name, fn] of order) {
      samples[name].push(await measure(fn));
    }
  }
  const med = Object.fromEntries(arms.map(([name]) => [name, median(samples[name])]));
  console.log(`MODE=${MODE} chunks=${CHUNKS}x${CSZ}B N=${N} rounds=${ROUNDS} sink=${sink}`);
  for (const [name] of arms) {
    const s = samples[name];
    console.log(`  ${name.padEnd(16)} ${med[name].toFixed(4)} us/op  spread=${(Math.max(...s) - Math.min(...s)).toFixed(4)}  [${s.map((v) => v.toFixed(4)).join(' ')}]`);
  }
  if (med.readable !== undefined && med.duplex !== undefined) {
    console.log(`  duplex - readable = ${(med.duplex - med.readable).toFixed(4)} us/op (x${(med.duplex / med.readable).toFixed(2)})`);
  }
  if (med.readable !== undefined && med['readable-read0'] !== undefined) {
    console.log(`  kSync fast path (readable - readable-read0) = ${(med.readable - med['readable-read0']).toFixed(4)} us/op`);
  }
})();

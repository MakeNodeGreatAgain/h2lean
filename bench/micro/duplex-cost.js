// Calibrated component probe: what the stream.Duplex machinery costs per "request"
// versus the bare EventEmitter that h2lean's server stream is today (OPTIMIZATION.md
// item 41). Isolates the machinery -- object construction, push bookkeeping, the nextTick
// flow loop, state transitions -- with no socket, no HPACK and no parse, so the number
// reads at the granularity where the effect acts (AGENTS.md 7).
//
// Regime note, read off node's internal/streams/readable (v26): a fresh Duplex starts with
// kSync SET (ReadableState init: kEmitClose|kAutoDestroy|kConstructed|kSync), and the
// addChunk fast path -- emit('data') straight out of push() -- runs only when
// kFlowing|kDataListening are set AND kSync is clear. kSync clears only inside a
// consumer-side read() ("do read": |=kReading|kSync, _read(), &=~kSync). So the SAME object
// has two delivery regimes: an event-only consumer (listener attached, read() never called)
// gets every push buffered and drained asynchronously on the flow loop (native, the
// expensive regime); one read() before the pushes flips it into the synchronous fast path
// (nativeRead, much cheaper). The lazy sketch's activation trigger IS a read(), so its
// activated arm lives in the cheap regime by construction -- which is why it must be
// compared against nativeRead, not against native.
//
//   CHUNKS=8 CSZ=2048 N=20000 node bench/micro/duplex-cost.js
//
// Arms, deliberately distinct in what they measure:
//   lean    - ONE EventEmitter, synchronous emit('data'/'end') to the consumer. Today's design.
//   native  - ONE Duplex fed by stream.push(chunk) directly, event-only consumer (listener
//             attached, read() never called). The exact way node's Http2Stream extends Duplex
//             is driven for an app that only listens -- core.js onData calls stream.push.
//             native-lean is the intrinsic Duplex machinery cost in that regime.
//   nativeRead - the same Duplex with one consumer read() before the listener: the
//             synchronous fast-path regime of the same object. The activated arm's
//             apples-to-apples pair, since activation goes through read().
//   wrapper - an EventEmitter pushed INTO a Duplex the consumer reads. The adapter a
//             throwaway shim would bolt on; native is cheaper than this because it drops the
//             source object and the bridging listeners. Read wrapper-lean as an upper bound.
//   dormant / activated - the lazy-duplex sketch: the class stays an EventEmitter and
//             constructs its real Duplex only when a Duplex-only entry point (read(), pipe(),
//             ...) is first touched. dormant never touches one, so it models the steady
//             state of every stream an app consumes purely through events -- the null-check
//             dispatch and the overridden on() are the whole sleeping tax. activated models
//             the steady state after the touch: listeners land on the real Duplex (via the
//             overridden on), delivery goes through _onData's null-check into push(). The
//             per-request construction IS included there -- an activated stream builds its
//             Duplex once, same as native. Not modeled: the one-time transition itself
//             (listener migration for listeners attached before the touch), which is a
//             correctness question, not a per-request cost.
//
// A Duplex delivers 'data' asynchronously (the read runs on nextTick); an EventEmitter
// delivers synchronously -- so the CPU window is drained to setImmediate on every arm to
// capture the full, settled cost rather than only the synchronous part. Identical chunk
// counts and sizes across arms; a fresh object per request (allocation included). The metric
// is process.cpuUsage() us/request, ABBA interleaved over ROUNDS rounds, median reported.
'use strict';

const { EventEmitter } = require('node:events');
const { Duplex } = require('node:stream');

const CHUNKS = Number(process.env.CHUNKS || 8); // chunks per request
const CSZ = Number(process.env.CSZ || 2048); // bytes per chunk (8*2048 = 16 KB)
const N = Number(process.env.N || 20000); // requests per sample
const ROUNDS = Number(process.env.ROUNDS || 5); // ABBA rounds

const body = Buffer.alloc(CSZ, 0x61);
let sink = 0; // module-level so the async callbacks land and are not dead-code-eliminated

// a single EventEmitter handing 'data'/'end' straight to the consumer.
function armLean(n) {
  for (let i = 0; i < n; i++) {
    const src = new EventEmitter();
    src.on('data', (c) => {
      sink += c.length;
    });
    src.on('end', () => {
      sink += 1;
    });
    for (let k = 0; k < CHUNKS; k++) {
      src.emit('data', body);
    }
    src.emit('end');
  }
}

// native parity model: a single Duplex pushed directly, exactly how node feeds its
// Http2Stream. Same one-object-per-request shape as armLean -- the fair comparison.
function armNative(n) {
  for (let i = 0; i < n; i++) {
    const d = new Duplex({
      read() { /* the session pushes; there is nothing to pull */ },
      write(_c, _e, cb) {
        cb();
      },
      final(cb) {
        cb();
      }
    });
    d.on('data', (c) => {
      sink += c.length;
    });
    d.on('end', () => {
      sink += 1;
    });
    for (let k = 0; k < CHUNKS; k++) {
      d.push(body);
    }
    d.push(null);
  }
}

// the same Duplex as armNative, but the consumer calls read() once before attaching the
// listener -- one read() clears kSync, so every push afterwards takes the synchronous
// addChunk fast path. This is the regime the lazy sketch's activated arm lives in (its
// activation trigger IS a read()), so the bridge is honest only against this arm.
function armNativeRead(n) {
  for (let i = 0; i < n; i++) {
    const d = new Duplex({
      read() { /* the session pushes; there is nothing to pull */ },
      write(_c, _e, cb) {
        cb();
      },
      final(cb) {
        cb();
      }
    });
    d.read();
    d.on('data', (c) => {
      sink += c.length;
    });
    d.on('end', () => {
      sink += 1;
    });
    for (let k = 0; k < CHUNKS; k++) {
      d.push(body);
    }
    d.push(null);
  }
}

// the wrapper proxy: an EventEmitter pushed INTO a Duplex -- one object and a bridging
// hop more than the native case, so it overstates. Keep it to show the bridge's share.
function armWrapper(n) {
  for (let i = 0; i < n; i++) {
    const src = new EventEmitter();
    const d = new Duplex({
      read() { /* the source pushes; nothing to pull */ },
      write(_c, _e, cb) {
        cb();
      },
      final(cb) {
        cb();
      }
    });
    src.on('data', (c) => {
      d.push(c);
    });
    src.on('end', () => {
      d.push(null);
    });
    d.on('data', (c) => {
      sink += c.length;
    });
    d.on('end', () => {
      sink += 1;
    });
    for (let k = 0; k < CHUNKS; k++) {
      src.emit('data', body);
    }
    src.emit('end');
  }
}

// the lazy-duplex sketch (out/lazy-duplex.js): an EventEmitter that builds its real
// Duplex on the first Duplex-only entry point and reroutes from there. on() must be
// overridden -- without it, listeners attached after the touch land on the dead EE list
// and never fire; the dormant arm pays that override too, so the sleeping tax is honest.
class LazyStream extends EventEmitter {
  constructor() {
    super();
    this._duplex = null;
  }

  _ensureDuplex() {
    if (this._duplex !== null) {
      return this._duplex;
    }
    const d = new Duplex({
      read() { /* fed by _onData; nothing to pull */ },
      write(_c, _e, cb) {
        cb();
      },
      final(cb) {
        cb();
      }
    });
    this._duplex = d;
    return d;
  }

  _onData(c) {
    if (this._duplex !== null) {
      this._duplex.push(c);
    } else {
      this.emit('data', c);
    }
  }

  _onEnd() {
    if (this._duplex !== null) {
      this._duplex.push(null);
    } else {
      this.emit('end');
    }
  }

  read(size) {
    return this._ensureDuplex().read(size);
  }

  on(name, fn) {
    if (this._duplex !== null) {
      return this._duplex.on(name, fn);
    }
    return super.on(name, fn);
  }
}

// the lazy sketch in its sleeping state: the session drives _onData/_onEnd, the consumer
// listens on the object itself, the Duplex is never built. The delta vs lean is the whole
// price every event-only consumer would pay under this design.
function armDormant(n) {
  for (let i = 0; i < n; i++) {
    const s = new LazyStream();
    s.on('data', (c) => {
      sink += c.length;
    });
    s.on('end', () => {
      sink += 1;
    });
    for (let k = 0; k < CHUNKS; k++) {
      s._onData(body);
    }
    s._onEnd();
  }
}

// the lazy sketch after the touch: read() builds the Duplex once per request, later
// listeners route into it, delivery goes _onData -> push(). The delta vs native is the
// extra object plus the dispatch hop -- the bridge the design keeps paying forever after.
function armActivated(n) {
  for (let i = 0; i < n; i++) {
    const s = new LazyStream();
    s.read(); // the first Duplex-only entry point constructs the real Duplex
    s.on('data', (c) => {
      sink += c.length;
    });
    s.on('end', () => {
      sink += 1;
    });
    for (let k = 0; k < CHUNKS; k++) {
      s._onData(body);
    }
    s._onEnd();
  }
}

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
  await drain(); // let the Duplex's nextTick delivery finish inside the window
  const cpu = process.cpuUsage(c0);
  return (cpu.user + cpu.system) / N;
}

function median(a) {
  const s = [...a].sort((x, y) => x - y);
  const m = s.length >> 1;
  return s.length % 2 ? s[m] : (s[m - 1] + s[m]) / 2;
}

(async () => {
  const ARMS = [
    ['lean', armLean],
    ['native', armNative],
    ['nativeRead', armNativeRead],
    ['wrapper', armWrapper],
    ['dormant', armDormant],
    ['activated', armActivated]
  ];
  const results = Object.fromEntries(ARMS.map(([name]) => [name, []]));
  for (let r = 0; r < ROUNDS; r++) {
    // ABBA on even rounds, the reverse order on odd ones -- same total work, order alternates.
    const order = r % 2 === 0 ? ARMS : [...ARMS].reverse();
    for (const [name, fn] of order) {
      results[name].push(await measure(fn));
    }
  }
  const m = Object.fromEntries(ARMS.map(([name]) => [name, median(results[name])]));
  const line = (name, label, tag) =>
    console.log(`  ${name.padEnd(10)} (${label}): ${m[name].toFixed(3)} us/req  [${results[name].map((v) => v.toFixed(3)).join(' ')}]${tag || ''}`);
  console.log(`chunks=${CHUNKS}x${CSZ}B (body ${CHUNKS * CSZ / 1024}KB) N=${N} rounds=${ROUNDS} sink=${sink}`);
  line('lean', 'EventEmitter, today');
  line('native', 'Duplex, event-only', `  = intrinsic (async regime): +${(m.native - m.lean).toFixed(3)} us (x${(m.native / m.lean).toFixed(2)})`);
  line('nativeRead', 'Duplex, after read()', `  = intrinsic (sync regime):  +${(m.nativeRead - m.lean).toFixed(3)} us (x${(m.nativeRead / m.lean).toFixed(2)})`);
  line('wrapper', 'EE -> Duplex bridge', `  = upper-bound proxy:        +${(m.wrapper - m.lean).toFixed(3)} us (x${(m.wrapper / m.lean).toFixed(2)})`);
  line('dormant', 'lazy sketch, asleep', `  = sleeping tax vs lean:     +${(m.dormant - m.lean).toFixed(3)} us (x${(m.dormant / m.lean).toFixed(2)})`);
  line('activated', 'lazy sketch, awake', `  = bridge vs nativeRead:     +${(m.activated - m.nativeRead).toFixed(3)} us (x${(m.activated / m.nativeRead).toFixed(2)})`);
  console.log(`  regime gap alone (nativeRead-native) = ${(m.nativeRead - m.native).toFixed(3)} us/req`);
  console.log(`  bridging hop alone (wrapper-native) = ${(m.wrapper - m.native).toFixed(3)} us/req`);
})();

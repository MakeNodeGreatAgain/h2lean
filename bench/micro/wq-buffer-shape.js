'use strict';
// Client stream writableBuffer: array shape for the buffer half of the flat
// _wq pairs [Buffer, cb]. Arm A is the current code (new Array(n) + indexed
// fill), which stays HOLEY_ELEMENTS: every later read carries a hole check.
// B/C/D build a PACKED_ELEMENTS result. All arms take the same _wq, return the
// same Buffers in the same order, and consume the result with the same read
// pass, so the metric covers both the fill and the read side of the claim.
// writableBuffer is a probe/debug surface, not a request hot path; this
// measures the getter alone, at the granularity where a shape difference acts.
//
// Elements kinds (result of each builder at n=4), verified with %DebugPrint:
//   A HOLEY_ELEMENTS, B/C/D PACKED_ELEMENTS.
// To re-verify, run the builders under --allow-natives-syntax and %DebugPrint
// once; the bench itself has no native-syntax dependency.
//   node bench/micro/wq-buffer-shape.js
const NS = [1, 4, 16, 64];
const ROUNDS = 5;
const OPS = { 1: 3000000, 4: 2000000, 16: 1000000, 64: 400000 };

// _wq in Http2ClientStream.js is [] filled with push(buf), push(cb) -- PACKED.
function makeWq(n) {
  const wq = [];
  for (let i = 0; i < n; i++) {
    wq.push(Buffer.alloc(64, 0x61 + (i & 15)));
    wq.push(() => {});
  }
  return wq;
}

const WQ = {};
for (const n of NS) {
  WQ[n] = makeWq(n);
}

function buildA(wq) {
  const out = new Array(wq.length / 2);
  for (let i = 0; i < out.length; i++) {
    out[i] = wq[i * 2];
  }
  return out;
}

function buildB(wq) {
  return Array.from({ length: wq.length / 2 }, (_, i) => wq[i * 2]);
}

function buildC(wq) {
  const n = wq.length / 2;
  const out = [];
  for (let i = 0; i < n; i++) {
    out.push(wq[i * 2]);
  }
  return out;
}

function buildD(wq) {
  return wq.filter((_, i) => (i & 1) === 0);
}

const ARMS = [['A:new Array+idx', buildA], ['B:Array.from', buildB],
  ['C:push', buildC], ['D:filter', buildD]];

// sink defeats dead-code elimination of the read-back pass: the sums below
// would otherwise be dropped once readOut is inlined with an unused result
// (same pattern as bench/micro/data-full-view.js and toobject-real.js).
let sink = 0;
function readOut(out) {
  for (let i = 0; i < out.length; i++) {
    sink += out[i].length;
  }
}

// Verify all builders produce the identical buffer sequence before timing.
for (const n of NS) {
  const wq = WQ[n];
  for (const [name, build] of ARMS) {
    const got = build(wq);
    if (got.length !== n) {
      throw new Error(`${name} n=${n}: length ${got.length}`);
    }
    for (let i = 0; i < n; i++) {
      if (got[i] !== wq[i * 2]) {
        throw new Error(`${name} n=${n}: element ${i}`);
      }
    }
  }
}

function bench(build, n, ops) {
  const wq = WQ[n];
  for (let i = 0; i < Math.floor(ops / 10); i++) {
    readOut(build(wq));
  }
  const t0 = process.hrtime.bigint();
  for (let i = 0; i < ops; i++) {
    readOut(build(wq));
  }
  return Number(process.hrtime.bigint() - t0) / ops;
}

// Warm all arms at all sizes once so first-run compilation is not priced.
for (const n of NS) {
  for (const [, build] of ARMS) {
    bench(build, n, 10000);
  }
}

const samples = {};
for (const n of NS) {
  samples[n] = {};
  for (const [name] of ARMS) {
    samples[n][name] = [];
  }
}

for (let round = 1; round <= ROUNDS; round++) {
  const seq = round % 2 ? [...ARMS, ...[...ARMS].reverse()]
    : [...[...ARMS].reverse(), ...ARMS];
  console.log(`--- round ${round} (${seq.map((a) => a[0][0]).join('')})`);
  console.log('  n    A:new Array+idx   B:Array.from       C:push         D:filter   ns/op');
  for (const n of NS) {
    const r = {};
    for (const [name, build] of seq) {
      r[name] = bench(build, n, OPS[n]);
      samples[n][name].push(r[name]);
    }
    console.log(`${String(n).padStart(4)}  ` +
      ARMS.map(([name]) => r[name].toFixed(1).padStart(16)).join('  '));
  }
}

const med = (a) => {
  const s = [...a].sort((x, y) => x - y);
  return (s[Math.floor(s.length / 2) - 1] + s[Math.floor(s.length / 2)]) / 2;
};
console.log('--- summary (median, min..max over 10 samples)');
for (const n of NS) {
  console.log(`  n=${String(n).padStart(2)}  ` + ARMS.map(([name]) => {
    const s = samples[n][name];
    return `${name} ${med(s).toFixed(1)} (${Math.min(...s).toFixed(1)}..${Math.max(...s).toFixed(1)})`;
  }).join('  |  '));
}
console.log(`sink ${sink & 1}`);

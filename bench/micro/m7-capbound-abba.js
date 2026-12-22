'use strict';
// M7 isolation: one loop computing cap+bound against the shipped two passes,
// at the granularity where they act (per response on a block-cache miss).
// Both arms walk the same parsed block (pseudo step 2, fields step 3), call the
// same Encoder.maxBytesOf, return cap as a number and publish bound through the
// same module-level slot as the real code (no per-call array). ABBA, median over
// rounds, ns/op.
//
//   GC=1 node bench/micro/m7-capbound-abba.js
const { Encoder } = require('../../lib/hpack');
const { parse } = require('../../lib/headers');

const ROUNDS = Number(process.env.ROUNDS || 5);
const ITERS = Number(process.env.ITERS || 400000);
let sink = 0;
let boundSlot = 0; // stands in for headers.js `sent.bound`

// --- shipped: two separate walks ---
function capOf(parsed, at) {
  let cap = 16 + at;
  const pseudo = parsed.pseudo;
  const fields = parsed.fields;
  for (let i = 0; i < pseudo.length; i += 2) {
    cap += Encoder.maxBytesOf(pseudo[i], pseudo[i + 1]);
  }
  for (let i = 0; i < fields.length; i += 3) {
    cap += Encoder.maxBytesOf(fields[i], fields[i + 1]);
  }
  return cap;
}
function boundOf(parsed) {
  let bound = 12;
  const pseudo = parsed.pseudo;
  const fields = parsed.fields;
  for (let i = 0; i < pseudo.length; i += 2) {
    bound += 12 + pseudo[i].length + pseudo[i + 1].length;
  }
  for (let i = 0; i < fields.length; i += 3) {
    bound += 12 + fields[i].length + fields[i + 1].length;
  }
  return bound;
}
function twoPass(parsed, at) {
  const cap = capOf(parsed, at);
  boundSlot = boundOf(parsed);
  return cap;
}

// --- candidate: one walk accumulating both ---
function onePass(parsed, at) {
  let cap = 16 + at;
  let bound = 12;
  const pseudo = parsed.pseudo;
  const fields = parsed.fields;
  for (let i = 0; i < pseudo.length; i += 2) {
    const name = pseudo[i];
    const value = pseudo[i + 1];
    cap += Encoder.maxBytesOf(name, value);
    bound += 12 + name.length + value.length;
  }
  for (let i = 0; i < fields.length; i += 3) {
    const name = fields[i];
    const value = fields[i + 1];
    cap += Encoder.maxBytesOf(name, value);
    bound += 12 + name.length + value.length;
  }
  boundSlot = bound;
  return cap;
}

const ARMS = [['two-pass', twoPass], ['one-pass', onePass]];
const med = (a) => {
  const s = [...a].sort((x, y) => x - y);
  const m = s.length >> 1;
  return s.length % 2 ? s[m] : (s[m - 1] + s[m]) / 2;
};

const TYPICAL = parse({
  ':status': 200,
  'content-type': 'text/plain',
  'server': 'h2lean-stream-nofreeze',
  'x-trace': '0123456789abcdef0123456789abcdef',
  'cache-control': 'no-cache'
}, { sendDate: true });

const wideSrc = { ':status': 200 };
for (let i = 0; i < 24; i++) {
  wideSrc['x-header-' + i] = 'value-' + i + '-0123456789abcdef';
}
const WIDE = parse(wideSrc, { sendDate: true });

function bench(fn, parsed, at) {
  const cycle = (iters) => {
    for (let i = 0; i < iters; i++) {
      sink += fn(parsed, at) + boundSlot;
    }
  };
  cycle(5000);
  const t0 = process.hrtime.bigint();
  cycle(ITERS);
  return Number(process.hrtime.bigint() - t0) / ITERS;
}

for (const [label, parsed] of [['typical (5 fields)', TYPICAL], ['wide (25 fields)', WIDE]]) {
  const at = 5;
  // equivalence check on the exact inputs
  const ca = twoPass(parsed, at); const ba = boundSlot;
  const cb = onePass(parsed, at); const bb = boundSlot;
  if (ca !== cb || ba !== bb) {
    throw new Error(`arms differ on ${label}: cap ${ca}/${cb} bound ${ba}/${bb}`);
  }
  for (const [, fn] of ARMS) {
    bench(fn, parsed, at);
  }
  const samples = { 'two-pass': [], 'one-pass': [] };
  for (let round = 1; round <= ROUNDS; round++) {
    const seq = round % 2
      ? [ARMS[0], ARMS[1], ARMS[1], ARMS[0]]
      : [ARMS[1], ARMS[0], ARMS[0], ARMS[1]];
    for (const [name, fn] of seq) {
      samples[name].push(bench(fn, parsed, at));
    }
  }
  console.log(`\n== ${label}, ${ITERS} iter/round, ABBA x${ROUNDS}, ns/op (cap+bound)`);
  for (const [name] of ARMS) {
    const s = samples[name];
    console.log(`  ${name.padEnd(9)} median ${med(s).toFixed(2)}  range ` +
      `${Math.min(...s).toFixed(2)}..${Math.max(...s).toFixed(2)}`);
  }
  console.log(`  one-pass - two-pass: ${(med(samples['one-pass']) - med(samples['two-pass'])).toFixed(2)} ns/op`);
}
console.log(`sink=${sink}`);

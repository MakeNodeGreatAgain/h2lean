'use strict';
// Decoder dynamic table: one [name, value] pair per entry (what lib/hpack.js does
// today) against parallel name/value arrays with nameAt/valueAt-style reads.
// Measured live frequency under a unique-request-id workload: 5 at() calls and
// 1 insert() per request, so one iteration here decodes 5 indexed fields and
// inserts one line -- the same call count at the same granularity.
// Both arms have the same call shape: index math, output writes and eviction are
// identical; only the table's storage and the lookup expression differ.
//
//   node bench/micro/dyn-pair-vs-parallel.js
const FIELDS = 5;
const TABLE = 100;
let sink = 0;
const out = [];

function makePair() {
  const dyn = [];
  let base = 0;
  for (let i = 0; i < TABLE; i++) {
    dyn.push(['x-request-id', 'req-' + i]);
  }
  return () => {
    out.length = 0;
    const live = dyn.length - base;
    for (let f = 0; f < FIELDS; f++) {
      const e = dyn[dyn.length - 1 - (f % live)];
      out.push(e[0], e[1]);
    }
    const name = 'x-request-id';
    const value = 'req-' + (sink & 0xffff);
    dyn.push([name, value]);
    if (dyn.length - base > TABLE) {
      base++;
    }
    if (base > 64) {
      dyn.copyWithin(0, base); dyn.length -= base; base = 0;
    }
    sink += out.length + name.length + value.length;
  };
}

function makeSplit() {
  const names = [];
  const values = [];
  let base = 0;
  for (let i = 0; i < TABLE; i++) {
    names.push('x-request-id'); values.push('req-' + i);
  }
  return () => {
    out.length = 0;
    const live = names.length - base;
    for (let f = 0; f < FIELDS; f++) {
      const k = names.length - 1 - (f % live);
      out.push(names[k], values[k]);
    }
    const name = 'x-request-id';
    const value = 'req-' + (sink & 0xffff);
    names.push(name); values.push(value);
    if (names.length - base > TABLE) {
      base++;
    }
    if (base > 64) {
      names.copyWithin(0, base); names.length -= base;
      values.copyWithin(0, base); values.length -= base;
      base = 0;
    }
    sink += out.length + name.length + value.length;
  };
}

const A = ['pair', makePair()];
const B = ['split', makeSplit()];
const OPS = 1000000;

function bench(f) {
  for (let i = 0; i < OPS / 10; i++) {
    f();
  }
  const t0 = process.hrtime.bigint();
  for (let i = 0; i < OPS; i++) {
    f();
  }
  return Number(process.hrtime.bigint() - t0) / OPS;
}

bench(A[1]); bench(B[1]);
const samples = { pair: [], split: [] };
for (let round = 1; round <= 4; round++) {
  const seq = round % 2 ? [A, B, B, A] : [B, A, A, B];
  const line = [];
  for (const [name, f] of seq) {
    const ns = bench(f);
    samples[name].push(ns);
    line.push(`${name} ${ns.toFixed(1)}`);
  }
  console.log(`round ${round}: ${line.join('  ')} ns/request`);
}
const med = (a) => {
  const s = [...a].sort((x, y) => x - y); return (s[3] + s[4]) / 2;
};
console.log(`median pair ${med(samples.pair).toFixed(1)} ns  split ${med(samples.split).toFixed(1)} ns ` +
  `saved ${(med(samples.pair) - med(samples.split)).toFixed(1)} ns/request`);
console.log(`pair range ${Math.min(...samples.pair).toFixed(1)}..${Math.max(...samples.pair).toFixed(1)}  ` +
  `split range ${Math.min(...samples.split).toFixed(1)}..${Math.max(...samples.split).toFixed(1)}`);

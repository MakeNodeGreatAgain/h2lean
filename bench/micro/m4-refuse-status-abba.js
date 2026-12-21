'use strict';
// M4 isolation: the shipped _refuseHeaders pseudo walk plus the :status walk in
// _processBlock, against a merged walk that returns the status from the first
// one. Both arms read the same flat decoded field list and return the same
// value; the pair-count check is O(1) in both and is not part of the comparison.
// ABBA, median over rounds, ns/op.
//
//   GC=1 node bench/micro/m4-refuse-status-abba.js
const ROUNDS = Number(process.env.ROUNDS || 5);
const ITERS = Number(process.env.ITERS || 400000);
let sink = 0;

function fieldsOf(src) {
  const out = [];
  for (const k of Object.keys(src)) {
    out.push(k, src[k]);
  }
  return out;
}

// --- shipped: pseudo walk, then the :status walk at the caller ---
function twoPass(fields, count, responseEmitted, end) {
  let status = 0;
  let statusCode = 0;
  let bad = null;
  for (let i = 0; i < count; i += 2) {
    const name = fields[i];
    if (name.charCodeAt(0) !== 58) {
      continue;
    }
    if (!responseEmitted && name === ':status') {
      status++;
      statusCode = fields[i + 1] | 0;
    } else {
      bad = name;
      break;
    }
  }
  if (responseEmitted) {
    if (bad !== null) {
      return null;
    }
  } else if (bad !== null || status !== 1) {
    return null;
  } else if (statusCode === 101 || (statusCode >= 100 && statusCode < 200 && end)) {
    return null;
  }
  // The caller's second walk, reached only when the block was accepted.
  let found;
  for (let i = 0; i < count; i += 2) {
    if (fields[i] === ':status') {
      found = fields[i + 1] | 0;
      break;
    }
  }
  return found;
}

// --- candidate: the pseudo walk carries the status out ---
function onePass(fields, count, responseEmitted, end) {
  let status = 0;
  let statusCode = 0;
  let bad = null;
  for (let i = 0; i < count; i += 2) {
    const name = fields[i];
    if (name.charCodeAt(0) !== 58) {
      continue;
    }
    if (!responseEmitted && name === ':status') {
      status++;
      statusCode = fields[i + 1] | 0;
    } else {
      bad = name;
      break;
    }
  }
  if (responseEmitted) {
    if (bad !== null) {
      return null;
    }
    return undefined;
  }
  if (bad !== null || status !== 1) {
    return null;
  }
  if (statusCode === 101 || (statusCode >= 100 && statusCode < 200 && end)) {
    return null;
  }
  return statusCode;
}

const ARMS = [['two-pass', twoPass], ['one-pass', onePass]];
const med = (a) => {
  const s = [...a].sort((x, y) => x - y);
  const m = s.length >> 1;
  return s.length % 2 ? s[m] : (s[m - 1] + s[m]) / 2;
};

const typical = { ':status': '200' };
for (let i = 0; i < 9; i++) {
  typical['x-header-' + i] = 'value-' + i;
}
const wide = { ':status': '200' };
for (let i = 0; i < 99; i++) {
  wide['x-header-' + i] = 'value-' + i + '-0123456789abcdef';
}
const late = { 'x-header-0': 'value-0' };
for (let i = 1; i < 10; i++) {
  late['x-header-' + i] = 'value-' + i;
}
late[':status'] = '200';
const trailers = {};
for (let i = 0; i < 10; i++) {
  trailers['x-trailer-' + i] = 'value-' + i;
}

function bench(fn, fields, responseEmitted, end) {
  const count = fields.length;
  const cycle = (iters) => {
    for (let i = 0; i < iters; i++) {
      const r = fn(fields, count, responseEmitted, end);
      sink += typeof r === 'number' ? r : 0;
    }
  };
  cycle(5000);
  const t0 = process.hrtime.bigint();
  cycle(ITERS);
  return Number(process.hrtime.bigint() - t0) / ITERS;
}

for (const [label, src, trailer] of [
  ['response 10 fields', typical, false],
  ['response 100 fields', wide, false],
  ['response 10 fields, :status last', late, false],
  ['trailers 10 fields', trailers, true]
]) {
  const fields = fieldsOf(src);
  const count = fields.length;
  const a = twoPass(fields, count, trailer, false);
  const b = onePass(fields, count, trailer, false);
  if (a !== b) {
    throw new Error(`arms differ on ${label}: ${a} / ${b}`);
  }
  for (const [, fn] of ARMS) {
    bench(fn, fields, trailer, false);
  }
  const samples = { 'two-pass': [], 'one-pass': [] };
  for (let round = 1; round <= ROUNDS; round++) {
    const seq = round % 2
      ? [ARMS[0], ARMS[1], ARMS[1], ARMS[0]]
      : [ARMS[1], ARMS[0], ARMS[0], ARMS[1]];
    for (const [name, fn] of seq) {
      samples[name].push(bench(fn, fields, trailer, false));
    }
  }
  console.log(`\n== ${label}, ${ITERS} iter/round, ABBA x${ROUNDS}, ns/op (refuse+status)`);
  for (const [name] of ARMS) {
    const s = samples[name];
    console.log(`  ${name.padEnd(9)} median ${med(s).toFixed(2)}  range `
      + `${Math.min(...s).toFixed(2)}..${Math.max(...s).toFixed(2)}`);
  }
  console.log(`  one-pass - two-pass: ${(med(samples['one-pass']) - med(samples['two-pass'])).toFixed(2)} ns/op`);
}
console.log(`sink=${sink}`);

// The for-in question on the megamorphic edge: 50 own keys per object, 50k
// distinct hidden classes so the `obj[key]` loads go megamorphic. OPTIMIZATION.md
// item 112 measured the opposite regime -- repeated monomorphic null-prototype
// response maps (~7 fields), where for-in won by 35%. This bench prices the
// other regime with the same ABBA protocol; the two results together are the
// scope note for item 112, not a contradiction of it.
//
// Arms (from the same call shape): A = Object.keys() + indexed for, B = for-in.
// Two cases: B with an Object.hasOwn guard per key, B raw (the maps here are
// plain objects, so the guard is what honest production code would pay).
//
//   node bench/micro/keys-forin-megamorphic.js --verify
//   node bench/micro/keys-forin-megamorphic.js
//
// Parent runs ABBA rounds in fresh child processes (A B B A per round).
'use strict';

const { execFileSync } = require('node:child_process');
const assert = require('node:assert/strict');

const OBJECTS_COUNT = 50000;
const KEYS_PER_OBJ = 50;

// A pool of unique-shaped objects: the key names carry the object index, so
// every object gets its own hidden class and every iteration site sees a new map.
const pool = new Array(OBJECTS_COUNT);
for (let i = 0; i < OBJECTS_COUNT; i++) {
  const obj = {};
  for (let j = 0; j < KEYS_PER_OBJ; j++) {
    obj[`k_${i % 100}_${j}`] = j;
  }
  pool[i] = obj;
}

function keysFor(obj) {
  let sum = 0;
  const keys = Object.keys(obj);
  for (let i = 0; i < keys.length; i++) {
    sum += obj[keys[i]];
  }
  return sum;
}

function forInGuarded(obj) {
  let sum = 0;
  for (const key in obj) {
    if (Object.hasOwn(obj, key)) {
      sum += obj[key];
    }
  }
  return sum;
}

function forInRaw(obj) {
  let sum = 0;
  for (const key in obj) {
    sum += obj[key];
  }
  return sum;
}

const CASES = {
  hasOwn: { A: keysFor, B: forInGuarded, N: 20000 },
  raw: { A: keysFor, B: forInRaw, N: 20000 }
};

function verify() {
  let expect = 0;
  for (let j = 0; j < KEYS_PER_OBJ; j++) {
    expect += j;
  }
  for (const [name, { A, B }] of Object.entries(CASES)) {
    for (const i of [0, Math.floor(OBJECTS_COUNT / 2), OBJECTS_COUNT - 1]) {
      assert.equal(A(pool[i]), expect, `${name} A mismatch`);
      assert.equal(B(pool[i]), expect, `${name} B mismatch`);
    }
  }
  console.log('verify: all arms produce identical sums');
}

function measure(name) {
  const { A, B, N } = CASES[name];
  let sink = 0;
  // Warm both call sites in every child, so neither arm times cold.
  for (let i = 0; i < 1000; i++) {
    sink += A(pool[i]); sink += B(pool[i]);
  }
  const t0 = process.hrtime.bigint();
  for (let i = 0; i < N; i++) {
    sink += B(pool[i % OBJECTS_COUNT]);
  }
  const t1 = process.hrtime.bigint();
  const ns = Number(t1 - t0) / N;
  process.stdout.write(`${ns.toFixed(2)} ${sink > 0}\n`);
}

const med = (a) => a.slice().sort((x, y) => x - y)[Math.floor(a.length / 2)];

if (process.argv[2] === '--verify') {
  verify();
} else if (process.argv[2] === '--arm') {
  measure(process.argv[4]);
} else {
  verify();
  const rounds = 6;
  for (const name of Object.keys(CASES)) {
    const A = [];
    const B = [];
    for (let r = 0; r < rounds; r++) {
      const order = ['A', 'B', 'B', 'A'];
      const vals = [];
      for (const arm of order) {
        const out = execFileSync(process.execPath, [__filename, '--arm', arm, name],
          { encoding: 'utf8' }).trim().split(' ');
        assert.equal(out[1], 'true', `${name} arm ${arm} lost its sink`);
        const ns = Number(out[0]);
        vals.push(ns.toFixed(2));
        (arm === 'A' ? A : B).push(ns);
      }
      console.log(`${name.padEnd(6)} round ${r + 1}: ${vals.join('  ')}`);
    }
    const fmt = (a) => `${med(a).toFixed(2)} ns [${Math.min(...a).toFixed(2)}..${Math.max(...a).toFixed(2)}]`;
    const d = ((med(B) - med(A)) / med(A)) * 100;
    console.log(`${name.padEnd(6)} objectKeys ${fmt(A)}   forIn ${fmt(B)}   ${d.toFixed(1)}%`);
  }
}

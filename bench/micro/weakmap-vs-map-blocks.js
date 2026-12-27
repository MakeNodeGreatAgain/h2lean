// The outbound block cache lookup line, WeakMap (shipped) against an identity
// Map, on the exact call shape the library uses. An earlier model estimate
// priced `get` + `isFrozen` + `delete` at 14.6 ns; the pool question that
// surfaced the ~100 ns WeakMap figure was a different mechanism (the staging
// pool must hold, so weakness solved nothing there); this bench re-measures
// the cache line.
//
// Arms per case: A = WeakMap as in lib/headers.js / lib/client/Http2ClientSession.js,
// B = plain Map keyed by the same object identity (no eviction machinery — the
// eviction question is separate and not measured here). One case runs identical
// code on both arms (`isFrozen`) as a built-in noise calibration: its delta
// should read ~0.
//
//   node bench/micro/weakmap-vs-map-blocks.js --verify
//   node bench/micro/weakmap-vs-map-blocks.js
//
// Parent runs ABBA rounds in fresh child processes (A B B A per round), then
// reports the median with min..max for each arm.
'use strict';

const { execFileSync } = require('node:child_process');
const assert = require('node:assert/strict');
const { nullProto } = require('../../lib/headers');

// The cached key shape: the frozen 5-field response map, as compat passes it
// into prepare() after the frozen-writeHead view.
const KEY = nullProto();
KEY['content-type'] = 'text/plain; charset=utf-8';
KEY['cache-control'] = 'no-cache, no-store';
KEY['server'] = 'h2lean';
KEY['x-request-id'] = '9f2c1d4e01ab23cd';
KEY['vary'] = 'accept-encoding';
Object.freeze(KEY);
// A distinct uncached shape for the miss arms: same fields, different identity.
const MISS = nullProto();
for (const k of Object.keys(KEY)) {
  MISS[k] = KEY[k];
}
Object.freeze(MISS);

const mkSession = () => ({ _blocks: new (process.env.ARM_MAP ? Map : WeakMap)() });

const CASES = {
  // The unfrozen-map path: get (absent key), isFrozen, delete (absent key).
  lineMiss: {
    N: 5000000,
    fn(sess, key) {
      const hit = sess._blocks.get(key);
      if (Object.isFrozen(key)) {
        sess._blocks.delete(key);
      }
      return hit === undefined;
    }
  },
  // The repeat-frozen path: get (present key), isFrozen, no delete.
  lineHit: {
    N: 5000000,
    fn(sess, key) {
      const hit = sess._blocks.get(key);
      if (Object.isFrozen(key)) {
        return hit !== undefined && hit.stamp === 1;
      }
      return false;
    }
  },
  getMiss: { N: 8000000, fn(sess, key) {
    return sess._blocks.get(key) === undefined;
  } },
  getHit: { N: 8000000, fn(sess, key) {
    return sess._blocks.get(key) !== undefined;
  } },
  deleteMiss: { N: 8000000, fn(sess, key) {
    sess._blocks.delete(key); return true;
  } },
  deleteHit: {
    N: 8000000,
    fn(sess, key) {
      sess._blocks.delete(key); sess._blocks.set(key, STAMP); return true;
    }
  },
  // Both arms identical: built-in noise calibration, the delta should read ~0.
  isFrozen: { N: 10000000, fn(sess, key) {
    return Object.isFrozen(key);
  } }
};
const STAMP = { stamp: 1, epoch: 0, bytes: null, status: 200, date: '', bound: 0 };

function verify() {
  const wm = mkSession(); wm._blocks.set(KEY, STAMP);
  const map = mkSession(); map._blocks.set(KEY, STAMP);
  for (const sess of [wm, map]) {
    assert.equal(CASES.lineHit.fn(sess, KEY), true);
    assert.equal(CASES.lineHit.fn(sess, MISS), false);
    assert.equal(CASES.getHit.fn(sess, KEY), true);
    assert.equal(CASES.getMiss.fn(sess, MISS), true);
    assert.equal(CASES.deleteHit.fn(sess, KEY), true);
    assert.equal(CASES.deleteMiss.fn(sess, MISS), true);
    assert.equal(CASES.isFrozen.fn(sess, KEY), true);
  }
  assert.ok(wm._blocks.has(KEY));
  assert.ok(map._blocks.has(KEY));
  console.log('verify: all arms produce identical outputs');
}

const POPULATED = new Set(['lineHit', 'getHit', 'deleteHit']);

function measure(name) {
  const sess = mkSession();
  // The populated cases start with the entry present (the repeat-frozen path);
  // the miss cases start empty, exactly as the unfrozen-map path finds it.
  if (POPULATED.has(name)) {
    sess._blocks.set(KEY, STAMP);
  }
  const { fn, N } = CASES[name];
  let sink = null;
  for (let i = 0; i < 100000; i++) {
    sink = fn(sess, KEY, MISS);
  }
  const t0 = process.hrtime.bigint();
  for (let i = 0; i < N; i++) {
    sink = fn(sess, KEY, MISS);
  }
  const t1 = process.hrtime.bigint();
  const ns = Number(t1 - t0) / N;
  process.stdout.write(`${ns.toFixed(2)} ${sink ? 1 : 0}\n`);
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
        const out = execFileSync(process.execPath,
          [__filename, '--arm', arm, name],
          { encoding: 'utf8', env: { ...process.env, ARM_MAP: arm === 'B' ? '1' : '' } })
          .trim().split(' ');
        assert.equal(out[1], '1', `${name} arm ${arm} lost its sink`);
        const ns = Number(out[0]);
        vals.push(ns.toFixed(2));
        (arm === 'A' ? A : B).push(ns);
      }
      console.log(`${name.padEnd(10)} round ${r + 1}: ${vals.join('  ')}`);
    }
    const fmt = (a) => `${med(a).toFixed(2)} ns [${Math.min(...a).toFixed(2)}..${Math.max(...a).toFixed(2)}]`;
    const d = ((med(B) - med(A)) / med(A)) * 100;
    console.log(`${name.padEnd(10)} weakmap ${fmt(A)}   map ${fmt(B)}   ${d.toFixed(1)}%`);
  }
}

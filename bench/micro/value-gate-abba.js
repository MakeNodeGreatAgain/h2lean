// Length-gated checked() hybrid: charCodeAt scan at <= 12 code units, the
// flat regex test above. Every value is a flat runtime-built
// SeqOneByteString and each timed op rotates through four same-shape variants,
// so no receiver is constant-foldable and neither arm sees a different value
// sequence.
//
//   node bench/micro/value-gate-abba.js --verify
//   node bench/micro/value-gate-abba.js --rounds=6
//
// A = shipped checked() (regex test only), B = hybrid (scan <= 12, regex above).

'use strict';

const assert = require('node:assert/strict');
const { entry } = require('./abba-harness');
const { VALUES, fuzzValues, VALUE_BAD_RE } = require('./value-corpus');

const GATE = 12;

// Shipped shape: typeof/String coercion + single regex test (lib/headers.js).
function checkedShipped(v) {
  const s = typeof v === 'string' ? v : String(v);
  return VALUE_BAD_RE.test(s) ? 1 : 0;
}

// Hybrid shape: same coercion, length gate, scan on the short side.
function checkedHybrid(v) {
  const s = typeof v === 'string' ? v : String(v);
  let bad = false;
  if (s.length <= GATE) {
    for (let i = 0; i < s.length; i++) {
      const c = s.charCodeAt(i);
      if (c < 32) {
        if (c !== 9) {
          bad = true; break;
        }
      } else if (c === 127) {
        bad = true; break;
      }
    }
  } else {
    bad = VALUE_BAD_RE.test(s);
  }
  return bad ? 1 : 0;
}

// Calibration: identical code on both arms, exercising both gate sides.
function calibFn(v) {
  const s = typeof v === 'string' ? v : String(v);
  return (VALUE_BAD_RE.test(s) ? 1 : 0) | (s.length <= GATE ? 2 : 0);
}

// Flat one-byte strings: Array.prototype.join with '' produces a flat
// SeqOneByteString (verified via %DebugPrint);
// 'a'.repeat(n) does not (ConsString) and is not used here.
const ALPHA = 'abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-_.~';
function mkFlat(n, k) {
  const out = new Array(n);
  for (let j = 0; j < n; j++) {
    out[j] = ALPHA[(j + k * 13) % ALPHA.length];
  }
  return out.join('');
}

// Generic clean lengths around and beyond the gate.
const LENGTHS = [4, 8, 12, 16, 24, 32, 64, 120];

const VS = {};
for (const n of LENGTHS) {
  VS[`len${n}`] = [0, 1, 2, 3].map((k) => mkFlat(n, k));
}
VS.status = ['200', '204', '206', '304'];
VS.clen = ['14762', '983', '1048576', '512'];
VS.date = [
  'Tue, 29 Dec 2026 09:00:00 GMT',
  'Wed, 30 Dec 2026 09:00:00 GMT',
  'Thu, 31 Dec 2026 09:00:00 GMT',
  'Fri, 01 Jan 2027 09:00:00 GMT'
];
VS.ct = [
  'text/html; charset=utf-8',
  'application/json',
  'text/plain; charset=iso-8859-1',
  'application/javascript; charset=utf-8'
];
VS.json = [
  'application/json; charset=utf-8',
  'application/hal+json; profile=x',
  'application/vnd.api+json',
  'application/ld+json; charset=utf-8'
];
VS.url = [
  'https://example.com/assets/app.b82d1f.css?v=9',
  'https://example.com/assets/vendor.min.js?v=8',
  'https://cdn.example.com/img/banner.avif?q=70',
  'https://example.com/assets/logo-sprite.svg?v=2'
];
VS.etag = [
  'W/"08915e2-2215-48f0-b9a1-3e5c2af01d44"',
  '"a4f8-2215-48f0-b9a1-c9d2e3f40516"',
  'W/"c3a2-1d44-48f0-b9a1-5b6f7a8c90d1"',
  '"f00d-2215-48f0-b9a1-1122334455aa"'
];
VS.high = [
  'ümläut-vàlüé-ß',
  'naïve-café- Pokémon',
  'žšř-čtyři-große-Grüße',
  'åäö- Smörgås- Génève'
];

const cases = {};
for (const n of LENGTHS) {
  cases[`len${n}`] = { N: n <= 12 ? 4000000 : 2000000 };
}
for (const k of ['status', 'clen', 'date', 'ct', 'json', 'url', 'etag', 'high']) {
  cases[k] = { N: k === 'url' || k === 'etag' || k === 'date' ? 2500000 : 3500000 };
}
cases.calibration = { N: 3000000, calibrate: true };

function build(arm, name) {
  if (name === 'calibration') {
    return { vs: VS.status, fn: calibFn, i: 0 };
  }
  return { vs: VS[name], fn: arm === 'B' ? checkedHybrid : checkedShipped, i: 0 };
}

function verify() {
  const check = (v, tag) => {
    assert.equal(checkedHybrid(v), VALUE_BAD_RE.test(v) ? 1 : 0, `drift ${tag}`);
  };
  for (const [name, vs] of Object.entries(VS)) {
    for (const v of vs) {
      check(v, name);
    }
  }
  for (const [, v] of Object.entries(VALUES)) {
    check(v, 'corpus');
  }
  let t = 0;
  for (const v of fuzzValues(40000)) {
    check(v, `fuzz${t++}`);
  }
  for (let c = 0; c < 256; c++) {
    check(String.fromCharCode(c), `unit${c}`);
  }
  for (const c of [0x7f, 0xe9, 0x20ac, 0xd83d, 0xde00]) {
    check(String.fromCharCode(c), `hi${c}`);
  }
  // Gate boundary: bad unit at every position around the gate, both sides.
  for (let n = 8; n <= 18; n++) {
    for (const bad of ['\u0000', '\u001f', '\u007f']) {
      for (let p = 0; p < n; p++) {
        check(mkFlat(n, 1).slice(0, p) + bad + mkFlat(n - p - 1, 2), `gate${n}/${p}`);
      }
    }
  }
  console.log('verify: hybrid === shipped VALUE_BAD_RE.test on corpus + case values '
    + '+ 40000 fuzz + all 256 units + gate boundary');
}

entry({
  script: __filename,
  cases,
  build,
  op: (st) => st.fn(st.vs[(st.i++) & 3]),
  verify,
  describe: 'A = shipped checked() regex test, B = length-gated hybrid '
    + `(charCodeAt scan at <= ${GATE} units, regex above); flat runtime-built values, `
    + 'four rotating variants per case, calibration identical both arms.'
});

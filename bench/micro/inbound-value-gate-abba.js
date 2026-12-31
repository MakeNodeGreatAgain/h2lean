// Inbound field-value scan vs flat regex ABBA, on realistic request header values.
// Arm A is the flat nghttp2-class regex test; arm B is the length-gated hybrid
// (flat range test for <= GATE units, regex above) shared by checked(),
// filterFieldValues() and _requestProblem() (OPTIMIZATION.md item 129).
//
//   node bench/micro/inbound-value-gate-abba.js --verify
//   node bench/micro/inbound-value-gate-abba.js --rounds=6
//
// Values are runtime-built flat SeqOneByteStrings rotated four ways per case,
// so no receiver is constant-foldable at either call site (item 129 boundary a).

'use strict';

const assert = require('node:assert/strict');
const { entry } = require('./abba-harness');
const { fuzzValues, VALUE_BAD_RE, real } = require('./value-corpus');

const GATE = 12;
const ALPHA = 'abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-_.~:/@;,=?&%+"\'';

function mkFlat(n, k) {
  const out = new Array(n);
  for (let j = 0; j < n; j++) {
    out[j] = ALPHA[(j + k * 17) % ALPHA.length];
  }
  return out.join('');
}

// Flat regex test: the inbound path before the shared predicate.
function flatRegex(v) {
  return VALUE_BAD_RE.test(v);
}

// Length-gated hybrid: same shape as hasBadValueByte() in lib/headers.js.
function gatedScan(v) {
  if (v.length <= GATE) {
    for (let i = 0; i < v.length; i++) {
      const c = v.charCodeAt(i);
      if ((c < 32 && c !== 9) || c === 127) {
        return true;
      }
    }
    return false;
  }
  return VALUE_BAD_RE.test(v);
}

// Identical code on both arms: calibrates the harness.
function calibFn(v) {
  return (VALUE_BAD_RE.test(v) ? 1 : 0) | (v.length <= GATE ? 2 : 0);
}

const VAR = (fn) => [0, 1, 2, 3].map(fn);

// Realistic inbound values, plus clean lengths bracketing the gate.
const VS = {
  method: ['GET', 'POST', 'HEAD', 'PUT'],
  scheme: ['https', 'http', 'https', 'http'],
  cache: ['no-cache', 'max-age=0', 'no-store', 'must-revalidate'],
  authority12: VAR((k) => mkFlat(12, k)),
  authority16: VAR((k) => mkFlat(16, k)),
  authLong: VAR((k) => mkFlat(48, k)),
  pathShort: ['/', '/a', '/v1', '/index.html'],
  pathLong: VAR((k) => mkFlat(56, k)),
  accept: VAR((k) => mkFlat(68, k)),
  ua: VAR((k) => mkFlat(112, k)),
  cookie: VAR((k) => mkFlat(84, k)),
  htab: ['a\tb', 'text\thtml', 'x\ty\tz', '\ttoken'],
  len4: VAR((k) => mkFlat(4, k)),
  len8: VAR((k) => mkFlat(8, k)),
  len16: VAR((k) => mkFlat(16, k)),
  len24: VAR((k) => mkFlat(24, k)),
  len120: VAR((k) => mkFlat(120, k))
};

const cases = {};
for (const k of Object.keys(VS)) {
  cases[k] = { N: 3500000 };
}
cases.calibration = { N: 3000000, calibrate: true };

function build(arm, name) {
  if (name === 'calibration') {
    return { vs: VS.method, fn: calibFn, i: 0 };
  }
  return { vs: VS[name], fn: arm === 'B' ? gatedScan : flatRegex, i: 0 };
}

function verify() {
  const check = (v) => {
    assert.equal(gatedScan(v), flatRegex(v), `drift ${JSON.stringify(v)}`);
    assert.equal(real.hasBadValueByte(v), gatedScan(v), `shipped drift ${JSON.stringify(v)}`);
  };
  for (const vs of Object.values(VS)) {
    for (const v of vs) {
      check(v);
    }
  }
  for (const v of fuzzValues(40000)) {
    check(v);
  }
  for (let c = 0; c < 65536; c++) {
    check(String.fromCharCode(c));
  }
  for (let n = 8; n <= 18; n++) {
    for (const bad of ['\u0000', '\u001f', '\u007f']) {
      for (let p = 0; p < n; p++) {
        check(mkFlat(n, 1).slice(0, p) + bad + mkFlat(n - p - 1, 2));
      }
    }
  }
  console.log('verify: gatedScan === flatRegex on inbound values, 40000 fuzz, '
    + 'all 65536 units and gate boundary');
}

entry({
  script: __filename,
  cases,
  build,
  op: (st) => st.fn(st.vs[(st.i++) & 3]) ? 1 : 0,
  verify,
  describe: `A = flat regex test, B = length-gated scan at <= ${GATE} units then regex `
    + '(realistic inbound header values, four rotating variants per case).'
});

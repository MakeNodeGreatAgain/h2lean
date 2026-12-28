// Microbench: the request() normalization tail of lib/client/Http2ClientSession.js,
// on the exact call shape (3-stripe list built by _addField, object and array
// forms). Arm A is the replaced code verbatim (method walk + the host walk for
// the :authority gate + three list.includes scans + the `missing` array +
// push/unshift spread + the completed-list origin walk + the origin template
// string). Arm B fuses every walk into one pass, pushes the missing triples as
// fixed-argument calls (array form: backwards unshifts) and derives the origin
// from the walk's captures; origin semantics are the shipped ones — app
// :authority, else app host on the object form (the :authority fill gate leaves
// it unfilled), else the session's; array form ignores host entries. verify()
// pins several shapes including host-only and authority-after-host.
//
//   node bench/micro/micro-p6-normalize.js --verify
//   node bench/micro/micro-p6-normalize.js
//
// Parent runs ABBA rounds in fresh child processes (A B B A per round), then
// reports median with min..max per arm and the delta.
'use strict';

const { execFileSync } = require('node:child_process');
const assert = require('node:assert/strict');

const AUTH = 'example.org:8443';
const SCHEME = 'https';
const NL = false; // the never flag value _addField writes for non-sensitive fields

// A base list as _addField leaves it for { ':method': 'GET', ':path': '/' }.
const BASE_METHOD_PATH = [':method', 'GET', NL, ':path', '/', NL];
// { 'x-a': '1', 'x-b': '2' } with no pseudos at all.
const BASE_APP_ONLY = ['x-a', '1', NL, 'x-b', '2', NL];
// { ':path': '/' } — method, authority and scheme all missing (object form).
const BASE_PATH_ONLY = [':path', '/', NL];
// Array form [':method', 'GET', ':path', '/'] — same 3-stripe content.
const BASE_ARRAY = [':method', 'GET', NL, ':path', '/', NL];

// ---- arm A: the replaced code -------------------------------------------------

function tailA(list, arrayForm) {
  let sawMethod = false;
  let method = 'GET';
  for (let i = 0; i < list.length; i += 3) {
    if (list[i] === ':method') {
      method = list[i + 1];
      sawMethod = true;
      break;
    }
  }
  const missing = [];
  // the :authority gate's host walk (object form only)
  let hasHost = false;
  if (!arrayForm) {
    for (let i = 0; i < list.length; i += 3) {
      if (list[i] === 'host') {
        hasHost = true;
        break;
      }
    }
  }
  if (!sawMethod) {
    missing.push(':method', method, NL !== null && false);
  }
  if (!list.includes(':authority') && !hasHost) {
    missing.push(':authority', AUTH, NL !== null && false);
  }
  if (!list.includes(':scheme')) {
    missing.push(':scheme', SCHEME, NL !== null && false);
  }
  if (!list.includes(':path')) {
    missing.push(':path', '/', NL !== null && false);
  }
  if (missing.length > 0) {
    if (arrayForm) {
      list.unshift(...missing);
    } else {
      list.push(...missing);
    }
  }
  let originScheme, originAuthority;
  for (let i = 0; i < list.length; i += 3) {
    const key = list[i];
    if (key === ':scheme') {
      if (originScheme === undefined) {
        originScheme = list[i + 1];
      }
    } else if (key === ':authority') {
      originAuthority = list[i + 1]; break;
    } else if (key === 'host' && originAuthority === undefined) {
      originAuthority = list[i + 1];
    }
  }
  return `${originScheme === undefined ? SCHEME : originScheme}`
    + `://${originAuthority === undefined ? AUTH : originAuthority}`;
}

// ---- arm B: one fused walk, both forms ----------------------------------------

function tailB(list, arrayForm) {
  let sawMethod = false;
  let hasAuthority = false;
  let hasScheme = false;
  let hasPath = false;
  let method = 'GET';
  let originScheme;
  let originAuthority;
  let hostValue;
  for (let i = 0; i < list.length; i += 3) {
    const key = list[i];
    if (key === ':method') {
      if (!sawMethod) {
        method = list[i + 1];
        sawMethod = true;
      }
    } else if (key === ':authority') {
      if (!hasAuthority) {
        hasAuthority = true;
        originAuthority = list[i + 1];
      }
    } else if (key === ':scheme') {
      if (!hasScheme) {
        hasScheme = true;
        originScheme = list[i + 1];
      }
    } else if (key === ':path') {
      hasPath = true;
    } else if (key === 'host' && hostValue === undefined) {
      hostValue = list[i + 1];
    }
  }
  if (arrayForm) {
    // Backwards unshifts: each call prepends, so issuing path, scheme,
    // authority, method lands the block [method, authority, scheme, path]
    // ahead of the caller's fields with no scratch array.
    if (!hasPath) {
      list.unshift(':path', '/', NL);
    }
    if (!hasScheme) {
      list.unshift(':scheme', SCHEME, NL);
    }
    if (!hasAuthority) {
      list.unshift(':authority', AUTH, NL);
    }
    if (!sawMethod) {
      list.unshift(':method', method, NL);
    }
  } else {
    if (!sawMethod) {
      list.push(':method', method, NL);
    }
    if (!hasAuthority && hostValue === undefined) {
      list.push(':authority', AUTH, NL);
    }
    if (!hasScheme) {
      list.push(':scheme', SCHEME, NL);
    }
    if (!hasPath) {
      list.push(':path', '/', NL);
    }
  }
  return `${originScheme === undefined ? SCHEME : originScheme}`
    + `://${originAuthority === undefined
      ? (arrayForm || hostValue === undefined ? AUTH : hostValue)
      : originAuthority}`;
}

const CASES = {
  // The bench client hand's shape: both pseudos supplied, authority+scheme filled.
  objMethodPath: { N: 4000000, base: BASE_METHOD_PATH, arrayForm: false },
  // No pseudos at all: method, authority, scheme, path all filled (8 slots).
  objAppOnly: { N: 4000000, base: BASE_APP_ONLY, arrayForm: false },
  // One pseudo: method, authority, scheme filled.
  objPathOnly: { N: 4000000, base: BASE_PATH_ONLY, arrayForm: false },
  // Array form rides the unshift path.
  arrMethodPath: { N: 4000000, base: BASE_ARRAY, arrayForm: true },
  // Built-in noise calibration: identical code on both arms, delta should read ~0.
  calibration: { N: 8000000, base: BASE_METHOD_PATH, arrayForm: false, calibrate: true }
};

function calibrate(list) {
  let n = 0;
  for (let i = 0; i < list.length; i += 3) {
    if (list[i] === ':authority') {
      n++;
    }
  }
  return n === 1 ? 'x://' : 'y://';
}

function verify() {
  for (const [name, c] of Object.entries(CASES)) {
    if (c.calibrate) {
      continue;
    }
    for (let i = 0; i < 2; i++) {
      const la = c.base.slice();
      const lb = c.base.slice();
      const a = tailA(la, c.arrayForm);
      const b = tailB(lb, c.arrayForm);
      assert.equal(a, b, `${name}: origin`);
      assert.deepEqual(lb, la, `${name}: completed list`);
    }
    // The host-only shape pins the shipped origin semantics: the :authority
    // gate leaves the fill out, so getAuthority() reads the app's host.
    const hostOnly = ['host', 'app.example:1', NL, ':path', '/', NL];
    const laHost = hostOnly.slice();
    const lbHost = hostOnly.slice();
    assert.equal(tailA(laHost, false), `${SCHEME}://app.example:1`, 'host-only: A origin');
    assert.equal(tailB(lbHost), `${SCHEME}://app.example:1`, 'host-only: B origin');
    // authority-after-host still resolves to the app's :authority.
    const afterHost = ['host', 'app.example:1', NL, ':authority', 'other.example:2', NL];
    const la2 = afterHost.slice();
    const lb2 = afterHost.slice();
    assert.equal(tailA(la2, false), `${SCHEME}://other.example:2`, 'after-host: A origin');
    assert.equal(tailB(lb2), `${SCHEME}://other.example:2`, 'after-host: B origin');
  }
  console.log('verify: arms agree on origins and completed lists');
}

function measure(name) {
  const c = CASES[name];
  const arm = process.env.ARM_B === '1' ? 'B' : 'A';
  const { N } = c;
  let sink = null;
  const run = c.calibrate
    ? (list) => calibrate(list)
    : (list) => (arm === 'B' ? tailB : tailA)(list, c.arrayForm);
  for (let i = 0; i < 100000; i++) {
    sink = run(c.base.slice());
  }
  const t0 = process.hrtime.bigint();
  for (let i = 0; i < N; i++) {
    sink = run(c.base.slice());
  }
  const t1 = process.hrtime.bigint();
  const ns = Number(t1 - t0) / N;
  process.stdout.write(`${ns.toFixed(2)} ${sink !== null ? 1 : 0}\n`);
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
          { encoding: 'utf8', env: { ...process.env, ARM_B: arm === 'B' ? '1' : '' } })
          .trim().split(' ');
        assert.equal(out[1], '1', `${name} arm ${arm} lost its sink`);
        const ns = Number(out[0]);
        vals.push(ns.toFixed(2));
        (arm === 'A' ? A : B).push(ns);
      }
      console.log(`${name.padEnd(14)} round ${r + 1}: ${vals.join('  ')}`);
    }
    const fmt = (a) => `${med(a).toFixed(2)} ns [${Math.min(...a).toFixed(2)}..${Math.max(...a).toFixed(2)}]`;
    const d = ((med(B) - med(A)) / med(A)) * 100;
    console.log(`${name.padEnd(14)} A ${fmt(A)}   B ${fmt(B)}   ${d >= 0 ? '+' : ''}${d.toFixed(1)}%`);
  }
}

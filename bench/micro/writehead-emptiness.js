// lib/server/compat.js:1072, `const clean = Object.keys(this._headers).length === 0;`
// in writeHead's object branch. Arm A is the shipped line; arm B is the early-exit
// for-in walk over the same null-prototype header map (no inherited enumerables, so
// the early break has the same meaning). Both arms are own methods installed on the
// same receiver shape and called as `recv.isClean()`, so the call shape is identical.
//
//   node bench/micro/writehead-emptiness.js --verify
//   node bench/micro/writehead-emptiness.js --rounds=2
//   node bench/micro/writehead-emptiness.js
//
// Parent runs ABBA rounds (A B B A) in fresh forked children and prints the median
// with min..max spread. Bytes/op comes from heapUsed deltas over a small allocation
// sample in the same child, separated from the timed block by gc().

'use strict';

const { fork } = require('node:child_process');
const assert = require('node:assert/strict');

function nullProto() {
  return Object.setPrototypeOf({}, null);
}

function makeReceiver(fields) {
  const headers = nullProto();
  for (const [k, v] of fields) {
    headers[k] = v;
  }
  return { _headers: headers };
}

const FOUR = [
  [':status', '200'],
  ['content-type', 'text/plain; charset=utf-8'],
  ['cache-control', 'no-cache'],
  ['x-request-id', '9f2c1d4e01ab23cd']
];

function armA() {
  return Object.keys(this._headers).length === 0;
}

function armB() {
  let clean = true;
  for (const key in this._headers) {
    globalThis.sinkKey = key;
    clean = false;
    break;
  }
  return clean;
}

// Identical code on both arms: pure noise calibration.
function calibration() {
  return Object.keys(this._headers).length === 0;
}

const CASES = {
  empty: { fields: [], N: 40000000 },
  fourFields: { fields: FOUR, N: 25000000 },
  calibration: { fields: [], N: 40000000, calibrate: true }
};

// Small allocation samples keep the whole block inside the young generation so
// heapUsed deltas reflect allocation rather than a scavenge reset. GC only lowers
// the delta, so the median of several samples is a lower bound on bytes/op.
const SAMPLE_OPS = 2000;
const SAMPLE_COUNT = 5;
const med = (a) => a.slice().sort((x, y) => x - y)[Math.floor(a.length / 2)];

function allocBytes(run) {
  const samples = [];
  for (let s = 0; s < SAMPLE_COUNT; s++) {
    if (typeof global.gc === 'function') {
      global.gc();
    }
    const h0 = process.memoryUsage().heapUsed;
    for (let i = 0; i < SAMPLE_OPS; i++) {
      run();
    }
    const h1 = process.memoryUsage().heapUsed;
    samples.push((h1 - h0) / SAMPLE_OPS);
  }
  return med(samples);
}

function build(arm, name) {
  const c = CASES[name];
  const recv = makeReceiver(c.fields);
  recv.isClean = c.calibrate ? calibration : (arm === 'B' ? armB : armA);
  return recv;
}

function verify() {
  for (const name of Object.keys(CASES)) {
    const ra = build('A', name);
    const rb = build('B', name);
    assert.equal(ra.isClean(), rb.isClean(), `${name}: clean`);
    assert.equal(ra.isClean(), CASES[name].fields.length === 0, `${name}: expected`);
  }
  // The early exit must agree with Object.keys on a populated inherited-free map.
  const recv = makeReceiver(FOUR);
  assert.equal(armA.call({ _headers: recv._headers }), false);
  assert.equal(armB.call({ _headers: recv._headers }), false);
  console.log('verify: both arms agree on empty and populated maps');
}

function measure(name, arm, ops) {
  const recv = build(arm, name);
  const fn = recv.isClean;
  const { N } = CASES[name];
  const n = ops === null ? N : ops;
  let sink = 0;
  for (let i = 0; i < 100000; i++) {
    if (fn.call(recv)) {
      sink++;
    }
  }
  const bytes = allocBytes(() => {
    if (fn.call(recv)) {
      sink++;
    }
  });
  // Five timed blocks, each bracketed by an identical control call (calibration)
  // before and after: the target/control ratio cancels child-to-child drift, and
  // the median of block ratios rejects isolated GC/JIT pauses.
  const controlFn = calibration;
  const BLOCKS = 5;
  const per = Math.max(1, Math.floor(n / BLOCKS));
  const rates = [];
  const ratios = [];
  const controls = [];
  const time = (f) => {
    if (typeof global.gc === 'function') {
      global.gc();
    }
    const t0 = process.hrtime.bigint();
    for (let i = 0; i < per; i++) {
      if (f.call(recv)) {
        sink++;
      }
    }
    return Number(process.hrtime.bigint() - t0) / per;
  };
  for (let b = 0; b < BLOCKS; b++) {
    const c1 = time(controlFn);
    const target = time(fn);
    const c2 = time(controlFn);
    const c = (c1 + c2) / 2;
    rates.push(target);
    controls.push(c);
    ratios.push(target / c);
  }
  process.stdout.write(`${med(rates).toFixed(3)} ${med(ratios).toFixed(6)} `
    + `${med(controls).toFixed(3)} ${bytes.toFixed(3)} ${sink}\n`);
}

function runChild(arm, name, ops) {
  return new Promise((resolve, reject) => {
    const argv = ['--arm', arm, name];
    if (ops !== null) {
      argv.push(String(ops));
    }
    const child = fork(__filename, argv, {
      silent: true,
      execArgv: ['--expose-gc', '--max-semi-space-size=64'],
      env: { ...process.env, ARM_B: arm === 'B' ? '1' : '' }
    });
    let out = '';
    let err = '';
    child.stdout.on('data', (d) => {
      out += d;
    });
    child.stderr.on('data', (d) => {
      err += d;
    });
    child.on('error', reject);
    child.on('exit', (code) => {
      if (code !== 0) {
        reject(new Error(`child ${arm} ${name} exited ${code}: ${err}`));
        return;
      }
      const parts = out.trim().split(' ');
      assert.equal(parts.length, 5, `child ${arm} ${name}: ${out}`);
      resolve({ ns: Number(parts[0]), ratio: Number(parts[1]), ctrl: Number(parts[2]),
        bytes: Number(parts[3]), sink: Number(parts[4]) });
    });
  });
}

// Median + MAD rejection, as in bench/micro/flat-vs-extends.js.
function robust(values) {
  const sorted = values.slice().sort((a, b) => a - b);
  const median = sorted[Math.floor(sorted.length / 2)];
  const dev = values.map((v) => Math.abs(v - median)).sort((a, b) => a - b);
  const mad = dev[Math.floor(dev.length / 2)];
  const limit = 4 * (mad > 1e-12 ? mad : 1e-12);
  const kept = values.filter((v) => Math.abs(v - median) <= limit);
  return { median, min: Math.min(...kept), max: Math.max(...kept) };
}

const fmt = (r, digits) => `${r.median.toFixed(digits)} [${r.min.toFixed(digits)}..${r.max.toFixed(digits)}]`;

async function main() {
  verify();
  let rounds = 6;
  let ops = null;
  let only = null;
  for (let i = 2; i < process.argv.length; i++) {
    const arg = process.argv[i];
    if (arg === '--rounds' || arg.startsWith('--rounds=')) {
      rounds = Number(arg.includes('=') ? arg.slice(9) : process.argv[++i]);
    } else if (arg === '--ops' || arg.startsWith('--ops=')) {
      ops = Number(arg.includes('=') ? arg.slice(6) : process.argv[++i]);
    } else if (arg === '--case' || arg.startsWith('--case=')) {
      only = arg.includes('=') ? arg.slice(7) : process.argv[++i];
    }
  }
  const names = only ? [only] : Object.keys(CASES);
  const all = {};
  for (const name of names) {
    all[name] = { A: [], B: [] };
  }
  const ctrls = [];
  for (let r = 0; r < rounds; r++) {
    for (const name of names) {
      const vals = [];
      for (const arm of ['A', 'B', 'B', 'A']) {
        const res = await runChild(arm, name, ops);
        vals.push(res.ns.toFixed(2));
        all[name][arm].push(res);
        ctrls.push(res.ctrl);
      }
      process.stderr.write(`${name.padEnd(12)} round ${r + 1}: ${vals.join('  ')}\n`);
    }
  }
  const refCtrl = med(ctrls);
  const rows = [];
  for (const name of names) {
    const norm = (arm) => all[name][arm].map((x) => x.ratio * refCtrl);
    const aNs = robust(norm('A'));
    const bNs = robust(norm('B'));
    const aBytes = robust(all[name].A.map((x) => x.bytes));
    const bBytes = robust(all[name].B.map((x) => x.bytes));
    const delta = ((bNs.median - aNs.median) / aNs.median) * 100;
    const calibrate = CASES[name].calibrate === true;
    const verdict = calibrate
      ? (Math.abs(delta) <= 3 ? 'calibration' : 'calibration NOISE')
      : Math.abs(delta) <= 3 ? 'inside noise' : delta < 0 ? 'B faster' : 'A faster';
    rows.push(`| ${name} | ${fmt(aNs, 2)} | ${fmt(bNs, 2)} | ${delta >= 0 ? '+' : ''}${delta.toFixed(1)}% `
      + `| ${fmt(aBytes, 1)} | ${fmt(bBytes, 1)} | ${verdict} |`);
  }
  console.log('| case | arm A ns/op | arm B ns/op | delta% | B/op A | B/op B | verdict |');
  console.log('| --- | --- | --- | --- | --- | --- | --- |');
  for (const row of rows) {
    console.log(row);
  }
  console.log(`\nABBA ${rounds} rounds, fresh forked children, ${ops === null ? 'per-case default ops' : `ops=${ops}`}. `
    + 'Cells: median [min..max], control-normalised ns/op (median control '
    + `${refCtrl.toFixed(2)} ns/op, ratio bracketed before/after each block, MAD-filtered). `
    + 'delta% = (B - A) / A * 100. A = Object.keys().length === 0, '
    + 'B = early-exit for-in, calibration = identical code both arms.');
}

if (process.argv[2] === '--verify') {
  verify();
} else if (process.argv[2] === '--arm') {
  const ops = process.argv[5] === undefined ? null : Number(process.argv[5]);
  measure(process.argv[4], process.env.ARM_B === '1' ? 'B' : 'A', ops);
} else {
  main().catch((e) => {
    console.error(e); process.exitCode = 1;
  });
}

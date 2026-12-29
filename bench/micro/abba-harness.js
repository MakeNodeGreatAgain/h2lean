// Shared ABBA microbench harness. ABBA rounds in fresh forked children,
// five timed blocks per child bracketed by an identical control call, median +
// MAD rejection, control-normalised ns/op, bytes/op from small heapUsed deltas,
// calibration case running identical code on both arms.
//
// A script provides:
//   cases    { name: { N, calibrate? } }
//   build    (arm, name) -> state        (receiver/closure inputs, built once)
//   op       (state) -> number           (one measured operation, returns sink)
//   verify   ()                          (arm equivalence, throws on drift)
//   describe string                      (footer: what A and B are)
// and calls run(opts). Child mode: --arm <A|B> <case> [ops].

'use strict';

const { fork } = require('node:child_process');
const assert = require('node:assert/strict');

const med = (a) => a.slice().sort((x, y) => x - y)[Math.floor(a.length / 2)];
const SAMPLE_OPS = 2000;
const SAMPLE_COUNT = 5;

function allocBytes(runOp) {
  const samples = [];
  for (let s = 0; s < SAMPLE_COUNT; s++) {
    if (typeof global.gc === 'function') {
      global.gc();
    }
    const h0 = process.memoryUsage().heapUsed;
    for (let i = 0; i < SAMPLE_OPS; i++) {
      runOp();
    }
    const h1 = process.memoryUsage().heapUsed;
    samples.push((h1 - h0) / SAMPLE_OPS);
  }
  return med(samples);
}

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

function measure(opts, name, arm, ops) {
  const state = opts.build(arm, name);
  const op = opts.op;
  const n = ops === null ? opts.cases[name].N : ops;
  let sink = 0;
  const call = () => {
    sink += op(state);
  };
  for (let i = 0; i < 100000; i++) {
    call();
  }
  const bytes = allocBytes(call);
  const control = opts.build('A', 'calibration');
  const controlFn = () => {
    sink += op(control);
  };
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
      f();
    }
    return Number(process.hrtime.bigint() - t0) / per;
  };
  for (let b = 0; b < BLOCKS; b++) {
    const c1 = time(controlFn);
    const target = time(call);
    const c2 = time(controlFn);
    const c = (c1 + c2) / 2;
    rates.push(target);
    controls.push(c);
    ratios.push(target / c);
  }
  process.stdout.write(`${med(rates).toFixed(3)} ${med(ratios).toFixed(6)} `
    + `${med(controls).toFixed(3)} ${bytes.toFixed(3)} ${sink}\n`);
}

function runChild(script, arm, name, ops) {
  return new Promise((resolve, reject) => {
    const argv = ['--arm', arm, name];
    if (ops !== null) {
      argv.push(String(ops));
    }
    const child = fork(script, argv, {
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

async function run(opts) {
  opts.verify();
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
  const names = only ? [only] : Object.keys(opts.cases);
  const all = {};
  for (const name of names) {
    all[name] = { A: [], B: [] };
  }
  const ctrls = [];
  for (let r = 0; r < rounds; r++) {
    for (const name of names) {
      const vals = [];
      for (const arm of ['A', 'B', 'B', 'A']) {
        const res = await runChild(opts.script, arm, name, ops);
        vals.push(res.ns.toFixed(2));
        all[name][arm].push(res);
        ctrls.push(res.ctrl);
      }
      process.stderr.write(`${name.padEnd(14)} round ${r + 1}: ${vals.join('  ')}\n`);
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
    const calibrate = opts.cases[name].calibrate === true;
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
    + `delta% = (B - A) / A * 100. ${opts.describe}`);
}

function entry(opts) {
  if (process.argv[2] === '--verify') {
    opts.verify();
  } else if (process.argv[2] === '--arm') {
    const ops = process.argv[5] === undefined ? null : Number(process.argv[5]);
    measure(opts, process.argv[4], process.env.ARM_B === '1' ? 'B' : 'A', ops);
  } else {
    run(opts).catch((e) => {
      console.error(e); process.exitCode = 1;
    });
  }
}

module.exports = { entry, med, robust };

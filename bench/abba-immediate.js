'use strict';
// ABBA driver for lib/fast-immediate.js (batchImmediates): same tree, same
// case, both arms; only H2LEAN_BATCH_IMMEDIATES toggles.
// Order per round: A B B A (plus native start/end drift samples).
// GC=1, clients=64, threads=8, duration=8 -- bench/matrix.sh case shape.
const { spawnSync } = require('node:child_process');

const CASES = [
  ['plain-stream', ['--api=stream']],
  ['plain-up32k', ['--api=stream', '--body=32768']],
  ['plain-up128k', ['--api=stream', '--body=131072']],
  ['tls-up32k', ['--api=stream', '--body=32768', '--tls']]
];
const ROUNDS = Number(process.argv[2] || 3);

function run(kind, args, batch) {
  const env = { ...process.env, GC: '1' };
  if (kind === 'native') {
    delete env.H2LEAN_BATCH_IMMEDIATES;
  } else if (batch) {
    env.H2LEAN_BATCH_IMMEDIATES = '1';
  } else {
    delete env.H2LEAN_BATCH_IMMEDIATES;
  }
  const base = ['bench/h2load.js', `--server=${kind}`, ...args,
    '--clients=64', '--threads=8', '--duration=8'];
  const r = spawnSync(process.execPath, base, { env, encoding: 'utf8', timeout: 120000,
    cwd: process.cwd() });
  const out = String(r.stdout || '') + String(r.stderr || '');
  const m = /cpuPerReq=([\d.]+)us/.exec(out);
  const busy = /busy=([\d.]+)%/.exec(out);
  const reqs = /served=(\d+)/.exec(out);
  if (!m) {
    console.error(`FAILED ${kind} ${args.join(' ')} batch=${batch}: ${out.slice(-600)}`);
    return null;
  }
  return { cpu: Number(m[1]), busy: Number(busy ? busy[1] : 0),
    served: Number(reqs ? reqs[1] : 0) };
}

for (const [name, args] of CASES) {
  console.log(`\n=== ${name} ===`);
  const native = [];
  const a = [];
  const b = [];
  for (let round = 0; round < ROUNDS; round++) {
    const order = [
      ['N', 'native', false], ['A', 'h2lean', false], ['B', 'h2lean', true],
      ['B', 'h2lean', true], ['A', 'h2lean', false]
    ];
    const roundVals = [];
    for (const [label, kind, batch] of order) {
      const v = run(kind, args, batch);
      roundVals.push(`${label}=${v ? v.cpu.toFixed(3) : 'FAIL'}`);
      if (v === null) {
        continue;
      }
      if (label === 'N') {
        native.push(v.cpu);
      }
      if (label === 'A') {
        a.push(v.cpu);
      }
      if (label === 'B') {
        b.push(v.cpu);
      }
    }
    console.log(`round ${round}: ${roundVals.join('  ')}`);
  }
  const stat = (xs) => {
    const s = [...xs].sort((x, y) => x - y);
    return { min: s[0], med: s[Math.floor(s.length / 2)], max: s[s.length - 1],
      mean: xs.reduce((x, y) => x + y, 0) / xs.length };
  };
  const sa = stat(a), sb = stat(b), sn = stat(native);
  const diffs = a.map((x, i) => b[i] - x);
  console.log(`A(default) min/med/max/mean ${sa.min.toFixed(3)}/${sa.med.toFixed(3)}/` +
    `${sa.max.toFixed(3)}/${sa.mean.toFixed(3)}`);
  console.log(`B(pump)    min/med/max/mean ${sb.min.toFixed(3)}/${sb.med.toFixed(3)}/` +
    `${sb.max.toFixed(3)}/${sb.mean.toFixed(3)}`);
  console.log(`native     min/med/max/mean ${sn.min.toFixed(3)}/${sn.med.toFixed(3)}/` +
    `${sn.max.toFixed(3)}/${sn.mean.toFixed(3)}`);
  console.log(`pair diff B-A: mean ${(diffs.reduce((x, y) => x + y, 0) / diffs.length).toFixed(3)}` +
    ` median ${stat(diffs).med.toFixed(3)} wins ${diffs.filter((d) => d < 0).length}/${diffs.length}`);
}

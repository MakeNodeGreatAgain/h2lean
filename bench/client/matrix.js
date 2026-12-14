// Paired client benchmark: the same request loop written against node:http2,
// against h2lean and against @passcod/faith, all talking to the same nghttpd
// recipe, in order-reversed rounds, aggregated by median. This is M3's
// measurement harness; the claim it exists to support is "drop-in AND faster",
// and it is built to fail that claim honestly:
//
//   * ONE server shape (nghttpd, C, static file, 4 MB windows) for every arm, so
//     the server never moves; the client library, or one option on it, is the
//     only moving part in the measuring process;
//   * rounds reverse arm order (the arm list is reversed on odd rounds) because
//     the first arm of a pair systematically wins on this machine's conventions
//     -- a saving only counts when the arms do NOT overlap;
//   * cpuPerReq (user+system read inside the client) is the verdict metric;
//     req/s is shown for scale. If the intra-arm spread exceeds the between-arm
//     difference, the summary says INSIDE NOISE, not "faster".
//
// The faith arm is a whole-client comparison, not a codec comparison: it has no
// h2c prior knowledge, so it alone runs over TLS+ALPN and its cpuPerReq includes
// the TLS record protection the h2c arms never pay (arms.js has the full list).
//
// Four extra h2lean arms are real-world variants of the default one: `freeze`
// reuses a frozen request-header object (outbound block-cache hits), `batch`
// passes `batchNextTick: true` to connect(), `noreuse` passes
// `reuseBuffers: false` to disable staging-buffer recycling, and `ephemeral`
// passes `ephemeralBuffers: true` to borrow one slab per session. Each changes one
// knob, so a delta against `h2lean client` is attributable; the default arm
// stays unfrozen. The freeze/batch/noreuse arms run only at 0 and 16 kB and the
// ephemeral arm only at 256 kB (`onlyBodies` in arms.js); `armsFor(n)` below filters
// the run loop and the summary per body, so an arm skipped at a payload never
// contributes an empty (NaN) median.
//
//   node bench/client/matrix.js --rounds=3 --duration=6
//   node bench/client/matrix.js --rounds=1 --duration=3   # quick smoke
//
// Flags: --rounds, --duration (s per run), --basePort, --bodies (comma list of
// response sizes, default 0,16384,262144). Raw samples go to out/client-raw.json.
const { spawnSync } = require('node:child_process');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const ARMS = require('./arms');

// Per-body restriction from arms.js: an arm without `onlyBodies` runs at every
// payload, one with it only at the listed sizes. Used in the run loop and in the
// summary, so a skipped arm never contributes an empty (NaN) median.
const armsFor = (n) => Object.keys(ARMS).filter((a) => !ARMS[a].onlyBodies || ARMS[a].onlyBodies.includes(n));

const opt = Object.fromEntries(process.argv.slice(2).map((a) => {
  const m = /^--([^=]+)=(.*)$/.exec(a);
  return m ? [m[1], m[2]] : [a.slice(2), true];
}));
const rounds = Number(opt.rounds || 3);
const duration = Number(opt.duration || 6);
const basePort = Number(opt.basePort || 8930);
const bodies = String(opt.bodies || '0,16384,262144').split(',').map(Number);
const BASELINE = 'node client';

function median(xs) {
  if (!xs.length) {
    return NaN;
  }
  const s = xs.slice().sort((a, b) => a - b);
  const m = s.length >> 1;
  return s.length % 2 ? s[m] : (s[m - 1] + s[m]) / 2;
}
const fmt = (x, d = 0) => Number.isFinite(x)
  ? x.toLocaleString('en-US', { maximumFractionDigits: d, minimumFractionDigits: d }) : '?';

const samples = {};
for (const a of Object.keys(ARMS)) {
  samples[a] = {};
  for (const n of bodies) {
    samples[a][n] = { rps: [], cpu: [], n: [], fail: [] };
  }
}

let portCursor = basePort;
console.log(`paired client benchmark: ${Object.keys(ARMS).join(' vs ')}` +
            ` | bodies=${bodies.join(',')} rounds=${rounds} duration=${duration}s`);

for (const body of bodies) {
  for (let r = 0; r < rounds; r++) {
    const order = armsFor(body);
    if (r % 2 === 1) {
      order.reverse();
    } // reverse the arm list on odd rounds (ABBA-style interleaving)
    for (const armName of order) {
      const port = ++portCursor;
      process.stdout.write(`  [${body}B r${r + 1}/${rounds}] ${armName} ... `);
      const res = spawnSync(process.execPath, [
        path.join(__dirname, 'run.js'),
        `--arm=${armName}`, `--body=${body}`, `--duration=${duration}`, `--port=${port}`
      ], { encoding: 'utf8' });
      const line = (res.stdout || '').split('\n').reverse().find((l) => l.startsWith('RESULT '));
      if (!line) {
        console.log(`NO RESULT (exit ${res.status}) ${(res.stderr || '').slice(0, 200)}`); process.exit(1);
      }
      const j = JSON.parse(line.slice('RESULT '.length));
      const s = samples[armName][body];
      s.rps.push(j.rps); s.cpu.push(j.cpuPerReq); s.n.push(j.n); s.fail.push(j.fail);
      console.log(`${fmt(j.rps)} req/s, ${fmt(j.cpuPerReq, 3)} us/req` +
                  (j.fail ? ` [fail=${j.fail}!]` : ''));
    }
  }
}

const agg = {};
for (const a of Object.keys(ARMS)) {
  agg[a] = {};
  for (const n of bodies) {
    const s = samples[a][n];
    agg[a][n] = {
      rps: median(s.rps), cpu: median(s.cpu),
      // spread: (max-min)/min over rounds, per arm -- the noise floor this
      // harness is willing to admit to.
      spread: s.rps.length > 1 ? (Math.max(...s.rps) - Math.min(...s.rps)) / Math.min(...s.rps) * 100 : 0,
      fail: s.fail.reduce((x, y) => x + y, 0)
    };
  }
}

fs.mkdirSync(path.join(__dirname, '..', '..', 'out'), { recursive: true });
fs.writeFileSync(path.join(__dirname, '..', '..', 'out', 'client-raw.json'),
  JSON.stringify({
    meta: {
      date: new Date().toISOString().slice(0, 10), node: process.version,
      os: `${os.type()} ${os.release()} (${os.arch()})`,
      cpu: os.cpus()[0] ? os.cpus()[0].model.trim() : 'unknown',
      cores: os.cpus().length
    },
    rounds, duration, bodies, samples, agg
  }, null, 2));

// Summary: the paired ratio per body and arm, with the verdict gated on noise.
console.log('\nbody        arm              node us/req   arm us/req   cpu ratio (node/arm)  verdict');
for (const n of bodies) {
  const base = agg[BASELINE][n];
  for (const a of armsFor(n)) {
    if (a === BASELINE) {
      continue;
    }
    const alt = agg[a][n];
    const ratio = base.cpu / alt.cpu;
    const floor = Math.max(base.spread, alt.spread);
    const verdict = ratio > 1 + floor / 100 ? a + ' faster (outside spread)'
      : ratio < 1 - floor / 100 ? 'node faster (outside spread)'
        : 'INSIDE NOISE';
    console.log(`${String(n).padEnd(11)} ${a.padEnd(16)} ${fmt(base.cpu, 3).padStart(11)}` +
                ` ${fmt(alt.cpu, 3).padStart(12)}  ${fmt(ratio, 3).padStart(10)}x` +
                `  (${fmt(base.spread, 1)}%/${fmt(alt.spread, 1)}% spread)  ${verdict}`);
  }
}
console.log('\nraw samples: out/client-raw.json');

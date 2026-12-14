// Showcase matrix: twelve distinct arms x three payload sizes, run in
// interleaved rounds, aggregated by median, written to PERFORMANCE.md at the
// repository root. This is the advertising benchmark; the A/B proof harness
// stays in bench/matrix.sh. It is honest by construction rather than flattering:
//
//   * every arm is driven by the SAME tool (h2load) at the SAME offered
//     concurrency, so the difference is the stack terminating the protocol, or
//     one opt-in knob on that stack (the four real-world h2lean variants and
//     the two big-window variants);
//   * the four h2lean variants run only at 0 and 16 kB, while the two
//     big-window arms run only at 256 kB. `armsFor(n)` filters the arm list per
//     payload everywhere, so a skipped arm never contributes an empty (NaN)
//     median;
//   * rounds reverse arm order (ABBA) so no arm always runs first -- the repo's
//     own convention is that the first arm of a pair systematically wins;
//   * the metric reported is median over rounds, and cpuPerReq (server-side cost
//     per request) is shown next to req/s, because raw req/s moves 8-13% run to
//     run on identical code and only cpuPerReq is stable enough to trust.
//
//   node bench/showcase/matrix.js --rounds=3 --duration=6 --threads=4
//   node bench/showcase/matrix.js --rounds=1 --duration=3   # quick smoke
//
// Flags: --rounds, --duration (s per run), --threads (h2load), --basePort,
// --out (markdown path, default PERFORMANCE.md at repo root), --keep (leave the
// raw per-sample JSON at out/showcase-raw.json, default on).
const { spawnSync } = require('node:child_process');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const ARMS = require('./arms');

// Per-arms restriction from arms.js: an arm without `onlyBodies` runs at every
// payload, one with it only at the listed sizes. Used in the run loop and in
// every place that renders or summarises arms for a payload.
const armsFor = (n) => Object.keys(ARMS).filter((a) => !ARMS[a].onlyBodies || ARMS[a].onlyBodies.includes(n));

const opt = Object.fromEntries(process.argv.slice(2).map((a) => {
  const m = /^--([^=]+)=(.*)$/.exec(a);
  return m ? [m[1], m[2]] : [a.slice(2), true];
}));
const rounds = Number(opt.rounds || 3);
const duration = Number(opt.duration || 6);
const threads = Number(opt.threads || 4);
const basePort = Number(opt.basePort || 8990);
const outMd = opt.out || path.join(__dirname, '..', '..', 'PERFORMANCE.md');

const PAYLOADS = [
  { n: 0, label: 'no payload (headers only)' },
  { n: 16384, label: '16 kB response' },
  { n: 262144, label: '256 kB response' }
];
// The baseline every row is compared against: node's raw stream API versus the
// h2lean stream arm with the batched tick pump opted in. `batch ticks` is the
// baseline because it is the most common real-world scenario reachable without
// editing application code -- a one-line server option, not a handler rewrite.
const BASELINE = 'node:http2 stream';

function median(xs) {
  if (!xs.length) {
    return NaN;
  }
  const s = xs.slice().sort((a, b) => a - b);
  const m = s.length >> 1;
  return s.length % 2 ? s[m] : (s[m - 1] + s[m]) / 2;
}
const fmt = (x, d = 0) => Number.isFinite(x) ? x.toLocaleString('en-US', { maximumFractionDigits: d, minimumFractionDigits: d }) : '?';

// samples[armName][payloadBytes] = { rps: [], cpu: [], busy: [], failed: [] }
const samples = {};
for (const a of Object.keys(ARMS)) {
  samples[a] = {};
  for (const p of PAYLOADS) {
    samples[a][p.n] = { rps: [], cpu: [], busy: [], failed: [] };
  }
}

let portCursor = basePort;
const nextPort = () => {
  portCursor += 1; return portCursor;
};

for (const p of PAYLOADS) {
  for (let r = 0; r < rounds; r++) {
    // ABBA: reverse the arm order on odd rounds so no arm always runs first.
    const order = armsFor(p.n);
    if (r % 2 === 1) {
      order.reverse();
    }
    for (const armName of order) {
      const port = nextPort();
      process.stdout.write(`  [${p.n}B r${r + 1}/${rounds}] ${armName} ... `);
      const res = spawnSync(process.execPath, [
        path.join(__dirname, 'run.js'),
        `--arm=${armName}`, `--body=${p.n}`, `--duration=${duration}`,
        `--threads=${threads}`, `--port=${port}`
      ], { encoding: 'utf8' });
      const line = (res.stdout || '').split('\n').reverse().find((l) => l.startsWith('RESULT '));
      if (!line) {
        console.log(`NO RESULT (exit ${res.status})`); continue;
      }
      const j = JSON.parse(line.slice('RESULT '.length));
      const s = samples[armName][p.n];
      s.rps.push(j.rps); s.cpu.push(j.cpuPerReq); s.busy.push(j.busy); s.failed.push(j.failed);
      console.log(`${fmt(j.rps)} req/s, ${fmt(j.cpuPerReq, 2)} us/req` +
                  (j.failed ? ` [failed=${j.failed}!]` : ''));
    }
  }
}

// Aggregate to medians.
const agg = {};
for (const a of Object.keys(ARMS)) {
  agg[a] = {};
  for (const p of PAYLOADS) {
    const s = samples[a][p.n];
    agg[a][p.n] = { rps: median(s.rps), cpu: median(s.cpu), busy: median(s.busy),
      spread: s.rps.length > 1 ? (Math.max(...s.rps) - Math.min(...s.rps)) / Math.min(...s.rps) * 100 : 0 };
  }
}

fs.writeFileSync(path.join(__dirname, '..', '..', 'out', 'showcase-raw.json'),
  JSON.stringify({ meta: hostMeta(), rounds, duration, threads, samples, agg }, null, 2));

fs.writeFileSync(outMd, renderMd());
console.log(`\nwrote ${outMd}`);

function hostMeta() {
  let h2v = 'unknown';
  // spawnSync does not throw when h2load is missing: it reports on the result
  const ver = spawnSync('h2load', ['--version'], { encoding: 'utf8' });
  if (!ver.error && ver.stdout) {
    h2v = String(ver.stdout).split('\n')[0].trim();
  }
  return {
    date: new Date().toISOString().slice(0, 10),
    node: process.version,
    os: `${os.type()} ${os.release()} (${os.arch()})`,
    cpu: os.cpus()[0] ? os.cpus()[0].model.trim() : 'unknown',
    cores: os.cpus().length,
    h2load: h2v
  };
}

// The client matrix (bench/client/matrix.js) writes raw samples to
// out/client-raw.json but no markdown. Render them here so PERFORMANCE.md holds
// both sides of the drop-in claim. Until a client run exists, show the historical
// paired numbers from README rather than inventing any.
function renderClientSection() {
  const L = [];
  L.push('## Client benchmarks');
  L.push('');
  L.push('The client matrix drives `node:http2.connect()`, `h2lean.connect()` and the other ' +
         'client arms against one shared nghttpd C server, so the server never moves and only ' +
         'the client library (or one option on it) changes. `cpuPerReq` is read inside the ' +
         'client process. Re-run with `npm run bench:client`; raw samples go to ' +
         '`out/client-raw.json` and are rendered here on the next `npm run bench:showcase`.');
  L.push('');
  const rawPath = path.join(__dirname, '..', '..', 'out', 'client-raw.json');
  if (!fs.existsSync(rawPath)) {
    L.push('No client samples have been generated in this checkout yet. The numbers below are ' +
           'historical (from an earlier paired run against nghttpd) and are shown for scale only.');
    L.push('');
    L.push('| Workload | **node:http2 client** μs/req | **h2lean client** μs/req | Advantage |');
    L.push('|---|--:|--:|---|');
    L.push('| Headers only | 12.08 | **3.61** | 3.35× |');
    L.push('| 16 kB | 19.66 | **11.73** | 1.68× |');
    L.push('| 256 kB | 148.70 | 134.24 | within noise |');
    L.push('');
    return L;
  }
  const d = JSON.parse(fs.readFileSync(rawPath, 'utf8'));
  const base = d.agg['node client'];
  L.push(`Measured ${d.meta.date} on ${d.meta.cpu}, ${d.meta.cores} cores, ${d.meta.os}; ` +
         `Node ${d.meta.node}; ${d.rounds} rounds x ${d.duration}s. ` +
         'Ratios are against **node:http2 client**.');
  L.push('');
  for (const n of d.bodies) {
    // An arm skipped at this payload has an empty sample array and a NaN
    // median; show only arms that actually have a cpu number at this size.
    const arms = Object.keys(d.agg).filter((a) => Number.isFinite(d.agg[a][n]?.cpu));
    L.push(`### ${n === 0 ? 'Headers only' : n + ' B response'}`);
    L.push('');
    L.push('| Client | μs/req | req/s | μs/req vs node:http2 client |');
    L.push('|---|--:|--:|--:|');
    for (const a of arms) {
      const cell = d.agg[a][n];
      const ratio = base && base[n].cpu ? base[n].cpu / cell.cpu : NaN;
      L.push(`| ${a === 'node client' ? '**node:http2 client**' : a === 'h2lean client' ? '**h2lean client**' : a} ` +
             `| ${fmt(cell.cpu, 2)} | ${fmt(cell.rps)} | ${fmt(ratio, 2)}× |`);
    }
    L.push('');
  }
  return L;
}

// Static explanation of the apparent paradox in the 256 kB client row: more
// req/s alongside more us/req. Kept independent of the rendered tables so a
// re-run cannot leave stale numbers in the prose. The paired figures below are
// a separate measurement (out/probe3/aggregate.txt), not a showcase sample.
function renderCpuAccountingSection() {
  const L = [];
  L.push('### Why higher req/s can come with higher μs/req');
  L.push('');
  L.push('A 256 kB client run can show h2lean delivering more requests per second than ' +
         'node:http2 while also reporting more μs/req. Both figures are correct: req/s is ' +
         'wall-clock throughput, while μs/req comes from `process.cpuUsage()`, which on Linux ' +
         'is **process-wide** — it sums the main thread and every background thread. h2lean is ' +
         'pure JS and allocates on the V8 heap, so V8\'s concurrent marking runs on background ' +
         'threads during the run; node:http2 does its HTTP/2 work in nghttp2 C++. That CPU is ' +
         'spent off the request path, on cores the main thread is not using, so it raises ' +
         'μs/req without lowering req/s. In one paired 256 kB run h2lean burned 1.734 ' +
         'CPU-seconds per wall-second against node:http2\'s 1.261 (1.38×) to deliver 1.15× ' +
         'more requests.');
  L.push('');
  L.push('Paired measurements on Node v26.15.0 (ABBA, 256 KiB, 8×64, 6 s) separate the two components:');
  L.push('');
  L.push('| | v22.24.0 | v26.15.0 |');
  L.push('|---|--:|--:|');
  L.push('| req/s | 13,510 | 13,504 |');
  L.push('| main-thread CPU per request | 70.6 μs | 70.8 μs |');
  L.push('| background-thread CPU per request | 26.5 μs | 51.9 μs |');
  L.push('| process-wide CPU per request | 99.9 μs | 127.8 μs |');
  L.push('');
  L.push('`--no-concurrent-marking` on v26 cuts background CPU from 4.62 s to 0.79 s per run ' +
         'and process-wide CPU from 11.40 s to 7.59 s, while req/s and main-thread CPU stay put. ' +
         'The cross-version jump in μs/req is therefore a change in what V8 charges to the ' +
         'process, not a slowdown of the request path: V8 12.4 ran 500–555 Scavenge and ' +
         '306–330 Mark-Compact collections, while V8 14.6 ran 13–14 Scavenge and 714–835 ' +
         'Incremental marking steps. Across the same version change node:http2\'s process-wide ' +
         'CPU stayed within its run-to-run spread (121.750 → 110.851 μs/req), which is why ' +
         'this is specific to the pure-JS arm.');
  L.push('');
  L.push('Consequences for reading the tables:');
  L.push('');
  L.push('- **Keep process-wide μs/req as the comparison metric between implementations on the ' +
         'same Node version.** It is the total CPU cost of running the library; excluding GC ' +
         'would credit the pure-JS arms with work they actually do and make the comparison ' +
         'unfair in h2lean\'s favour.');
  L.push('- **Main-thread CPU is a diagnostic, not a replacement metric.** It answers "how much ' +
         'CPU does request handling itself take?" and is used to detect accounting changes ' +
         'across Node versions. It must not be substituted for the headline number.');
  L.push('- **Do not attribute a cross-version μs/req change to the library** without checking ' +
         'req/s and main-thread CPU first: the GC policy change between V8 12.4 and 14.6 moves ' +
         'the process-wide figure on its own.');
  L.push('');
  return L;
}

function renderMd() {
  const m = hostMeta();
  const L = [];
  L.push('# h2lean — performance');
  L.push('');
  L.push(`Measured ${m.date} on ${m.cpu}, ${m.cores} cores, ${m.os}; Node ${m.node}; ` +
         `load generated by ${m.h2load}. Re-run with \`node bench/showcase/matrix.js\`.`);
  L.push('');
  L.push('## What this measures');
  L.push('');
  L.push('Twelve HTTP servers answering the **same** request (a fixed header set and one of ' +
         'three response bodies) under the **same** offered load, driven by h2load. Six arms ' +
         'are plain responders; the four h2lean variants deliberately change one knob each ' +
         '(unfrozen headers, `batchNextTick: true`, `shareHeaders: true`, `reuseBuffers: false`) ' +
         'to show the real-world cost of those choices, and the two big-window arms raise the ' +
         'server\'s own local connection window to 2**20 on each session. The four variants ' +
         'run only at 0 and 16 kB; the two big-window arms run only at 256 kB; the other six ' +
         'arms run at all three payloads. No cache is warmed by hand — the number describes ' +
         'the stack, not a benchmark trick.');
  L.push('');
  L.push('| Arm | Protocol | What it is |');
  L.push('|---|---|---|');
  L.push('| node:http | HTTP/1.1 | Node\'s HTTP/1.1 server |');
  L.push('| uWebSockets (http1) | HTTP/1.1 | The C++ HTTP/1 server often cited as the Node-ecosystem ceiling |');
  L.push('| **node:http2 (stream)** | h2c | Node\'s HTTP/2, the raw `Http2Stream` API — **the baseline** |');
  L.push('| **node:http2 (compat)** | h2c | Node\'s HTTP/2, the `(req, res)` compatibility layer |');
  L.push('| **h2lean (stream)** | h2c | This library, the `Http2Stream` API |');
  L.push('| **h2lean (compat)** | h2c | This library, the `(req, res)` API — what replaces `node:http2` in an app |');
  L.push('| **h2lean (stream, no freeze)** | h2c | Same stream arm with an **unfrozen** header object — the real-world shape without the response-block cache — **0/16 kB only** |');
  L.push('| **h2lean (stream, batch ticks)** | h2c | Same stream arm with `batchNextTick: true` — **the comparison baseline**: the most common real-world scenario, reachable without editing application code — **0/16 kB only** |');
  L.push('| **h2lean (stream, share headers)** | h2c | Same stream arm with `shareHeaders: true` — the application receives frozen shared inbound headers — **0/16 kB only** |');
  L.push('| **h2lean (stream, no reuse)** | h2c | Same stream arm with `reuseBuffers: false` — staging buffers allocated per batch instead of pooled — **0/16 kB only** |');
  L.push('| **node:http2 (stream, big window)** | h2c | Same stream arm with `setLocalWindowSize(2**20)` on each session — **256 kB only** |');
  L.push('| **h2lean (stream, big window)** | h2c | Same stream arm with `setLocalWindowSize(2**20)` on each session — **256 kB only** |');
  L.push('');
  L.push('## How to read these numbers');
  L.push('');
  L.push('- **μs/req is the metric that travels.** It is the server\'s own CPU time per request ' +
         '(measured inside the process), largely independent of the client and the machine. ' +
         'It is process-wide CPU, including V8 background GC — see ' +
         '[Why higher req/s can come with higher μs/req](#why-higher-reqs-can-come-with-higher-μsreq) ' +
         'before comparing across Node versions. ' +
         '**req/s depends on load shape and host** and moves 8–13% run-to-run on *identical* ' +
         'code; it is shown for scale, not as the verdict.');
  L.push('- **The two HTTP/1.1 arms are not the same protocol.** HTTP/1.1 serialises one request ' +
         'per keep-alive connection; h2load is pointed at ' + ARMS['node:http'].inflight +
         ' connections to match the ' + ARMS['h2lean compat'].inflight + ' in-flight requests the ' +
         'HTTP/2 arms carry over ' + ARMS['h2lean stream'].conn + ' connections. The per-request ' +
         'cost comparison is fair; the req/s ceiling is shaped by the protocol\'s connection model.');
  L.push('- **Ratios are against `node:http2 (stream)`** — the raw API you are replacing. ' +
         'The h2lean comparison baseline is **`h2lean (stream, batch ticks)`**: batch ticks ' +
         'is the most common real-world scenario, reachable with a one-line server option ' +
         'and no changes to application handler code. Higher req/s is better; lower μs/req is better.');
  L.push('');

  for (const p of PAYLOADS) {
    const base = agg[BASELINE][p.n];
    L.push(`### ${p.label.charAt(0).toUpperCase() + p.label.slice(1)}`);
    L.push('');
    L.push('| Server | req/s | μs/req | req/s vs node:http2 (stream) | μs/req vs node:http2 (stream) |');
    L.push('|---|--:|--:|--:|--:|');
    for (const a of armsFor(p.n)) {
      const cell = agg[a][p.n];
      const rRatio = base.rps ? cell.rps / base.rps : NaN;
      const cRatio = cell.cpu ? base.cpu / cell.cpu : NaN;
      const tag = a === BASELINE ? ' *(baseline)*' : '';
      L.push(`| ${ARMS[a].label}${tag} | ${fmt(cell.rps)} | ${fmt(cell.cpu, 2)} | ` +
             `${fmt(rRatio, 2)}× | ${fmt(cRatio, 2)}× |`);
    }
    L.push('');
  }

  L.push('## Caveats, stated plainly');
  L.push('');
  L.push('- Single machine, cleartext (h2c / HTTP/1.1 over loopback). TLS adds a shared record-layer ' +
         'cost to every arm and shifts absolute req/s; it does not change the per-request ranking.');
  L.push('- h2load\'s threads and the servers share cores. On this host the servers did not pin'
        + ' a core during a run (`busy%` in `out/showcase-raw.json`, averaged over a window that '
        + 'includes the server\'s idle tail, so the live figure is higher) -- therefore **req/s here '
        + 'is indicative, not the throughput ceiling**. `μs/req` is read directly inside the server '
        + 'and is the comparison to trust; raise `--threads`/`--duration` on a quiet machine to push '
        + 'req/s toward saturation.');
  L.push('- This is a header-bound GET microbenchmark. It says nothing about application work, ' +
         'streaming bodies over slow links, HPACK churn on unique headers, or back-pressure — ' +
         'those are measured by `bench/matrix.sh`, which is the paired proof harness.');
  L.push('- **Re-measure before quoting.** Numbers here are point-in-time on one host; per the ' +
         'project\'s own rule an unpaired before/after run cannot separate a change from noise.');
  L.push('');
  L.push(...renderClientSection());
  L.push(...renderCpuAccountingSection());
  return L.join('\n');
}

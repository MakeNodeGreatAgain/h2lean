// EE decision matrix (OPTIMIZATION.md item 42's gate hole): the hand-written
// EventEmitter ClientHttp2Stream variant, implemented as a patched copy of lib/
// (bench/client/duplex-ee-variant.patch) so the measurement is reproducible from
// this tree. Three client arms -- node / lean / ee -- against the same fixtures,
// ABCCBA x3 rounds per case, client-side cpuPerReq self-reported by each child
// (bench/client/duplex-ee-arm.js), so the metric is the cost of owning the
// sockets and decoding what arrives.
//
// Two fixtures, one per case kind:
//   * GET cases  -> nghttpd, bench/client/run.js's own flags and docroot recipe.
//     The client is the measured side, so the responder must not cap it: an
//     h2lean server in this parent would spend its own JS budget against the
//     child's and flatten the 0-body delta this gate exists to see. nghttpd is
//     also the fixture the current client numbers were taken on.
//   * POST 1KB up -> an h2lean sink server in this parent (nghttpd does not sink
//     uploads), item 41's arm handler: the upload is sunk, a 0-octet response
//     answers on 'end'. Server deltas (completions, sunk octets) are snapshotted
//     around each run and printed so both arms can be verified to do the same
//     work (the READBODY rule -- SINK/req must match across arms).
//
// The variant is a measurement vehicle, not a candidate: its header comment
// documents the simplifications and which way each biases.
//
//   node bench/client/duplex-ee-ab.js
'use strict';

const { spawn, execFileSync } = require('node:child_process');
const fs = require('node:fs');
const net = require('node:net');
const path = require('node:path');
const h2lean = require('../../index');

const ROOT = path.join(__dirname, '../..');
const VARIANT_DIR = path.join(ROOT, 'out/duplex-ee-variant');
const ARM_SCRIPT = path.join(__dirname, 'duplex-ee-arm.js');
const CONN = Number(process.env.CONN || 8);
const STREAMS = Number(process.env.STREAMS || 64);
const LOAD_MS = Number(process.env.LOAD || 3600);
const ROUNDS = Number(process.env.ROUNDS || 3);
const CASES = [
  { up: 0, down: 0, label: 'GET 0B' },
  { up: 0, down: 16384, label: 'GET 16KB down' },
  { up: 0, down: 262144, label: 'GET 256KB down' },
  { up: 1024, down: 0, label: 'POST 1KB up' }
];
let PORT = Number(process.env.PORT || 8990);

// Build the variant: a pristine copy of the shipped lib plus the patch. git apply
// refuses a tree the patch no longer fits (the mutate-guards rule), so a lib/ edit
// that moves the converted lines fails loudly here instead of measuring a hybrid.
function buildVariant() {
  fs.rmSync(VARIANT_DIR, { recursive: true, force: true });
  fs.mkdirSync(VARIANT_DIR, { recursive: true });
  fs.cpSync(path.join(ROOT, 'lib'), path.join(VARIANT_DIR, 'lib'), { recursive: true });
  fs.copyFileSync(path.join(ROOT, 'index.js'), path.join(VARIANT_DIR, 'index.js'));
  execFileSync('git', ['apply', '--directory=out/duplex-ee-variant',
    path.join(__dirname, 'duplex-ee-variant.patch')], { cwd: ROOT });
  return path.join(VARIANT_DIR, 'index.js');
}

// ---- fixtures ---------------------------------------------------------------

function waitReady(port) {
  return new Promise((resolve) => {
    const deadline = Date.now() + 3000;
    const probe = () => {
      const s = net.connect(port, '127.0.0.1', () => {
        s.destroy(); resolve(true);
      });
      s.on('error', () => {
        s.destroy();
        if (Date.now() < deadline) {
          setTimeout(probe, 25);
        } else {
          resolve(false);
        }
      });
    };
    probe();
  });
}

// run.js's recipe: static docroot, -m 1024 concurrency far above the offered
// streams, -w/-W 22 windows so a 256 kB response is not flow-control-throttled.
function startNghttpd(c, port) {
  const dir = path.join(__dirname, 'dir');
  fs.mkdirSync(path.join(dir, 'f'), { recursive: true });
  fs.writeFileSync(path.join(dir, 'f', 'index.html'), 'x'.repeat(c.down));
  const srv = spawn('nghttpd',
    ['--no-tls', '-m', '1024', '-n', '4', '-w', '22', '-W', '22', String(port), '.'],
    { cwd: dir, stdio: ['ignore', 'ignore', 'pipe'] });
  srv.stderr.on('data', (d) => {
    if (String(d).trim() !== '') {
      process.stderr.write('nghttpd: ' + d);
    }
  });
  return srv;
}

// item 41's arm handler, held in this parent: sink the upload, answer 0 octets
// on 'end'. The per-run deltas of served/sunk are the same-work verification.
function startSinkServer(c, port) {
  const HEADERS = Object.freeze({ ':status': 200 });
  const state = { served: 0, sunk: 0 };
  const server = h2lean.createServer();
  server.on('stream', (stream) => {
    stream.on('error', () => {});
    stream.on('data', (ch) => {
      state.sunk += ch.length;
    });
    stream.on('end', () => {
      state.served++;
      stream.respond(HEADERS, { endStream: true });
    });
    stream.resume();
  });
  server.listen(port, '127.0.0.1');
  return { server, state };
}

// ---- runs --------------------------------------------------------------------

function runArm(arm, c, port, variant) {
  return new Promise((resolve, reject) => {
    const child = spawn(process.execPath, [ARM_SCRIPT], {
      env: {
        ...process.env, PORT: String(port), ARM: arm, VARIANT: variant,
        UP: String(c.up), DOWN: String(c.down), DURATION: String(LOAD_MS),
        CONN: String(CONN), STREAMS: String(STREAMS)
      },
      stdio: ['ignore', 'pipe', 'inherit']
    });
    let buf = '';
    child.stdout.on('data', (d) => {
      buf += d;
    });
    child.on('exit', (code) => {
      const m = buf.match(/CPU=([\d.]+) REQ=(\d+) BUSY=([\d.]+) SINK=(\d+) FAIL=(\d+) WARM=(\d+)/);
      if (code !== 0 || m === null) {
        reject(new Error(`${arm} child exited ${code}: ${buf.slice(-400)}`));
        return;
      }
      resolve({
        cpu: Number(m[1]), req: Number(m[2]), busy: Number(m[3]),
        sink: Number(m[4]), fail: Number(m[5]), warm: Number(m[6])
      });
    });
  });
}

function median(a) {
  const s = [...a].sort((x, y) => x - y);
  const m = s.length >> 1;
  return s.length % 2 ? s[m] : (s[m - 1] + s[m]) / 2;
}
function spread(a) {
  return Math.max(...a) - Math.min(...a);
}

(async () => {
  const variant = buildVariant();
  console.log(`conn=${CONN} streams=${STREAMS} load=${LOAD_MS}ms rounds=${ROUNDS} (ABCCBA)`);
  for (const c of CASES) {
    const port = PORT++;
    const sink = c.up > 0 ? startSinkServer(c, port) : null;
    const nghttpd = sink === null ? startNghttpd(c, port) : null;
    if (sink === null && !(await waitReady(port))) {
      console.error(`nghttpd never came up on ${port}`);
      process.exit(1);
    }
    if (sink !== null) {
      await new Promise((r) => setTimeout(r, 200));
    }

    const samples = { node: [], lean: [], ee: [] };
    const sinks = { node: [], lean: [], ee: [] };
    const busies = { node: [], lean: [], ee: [] };
    const fails = { node: [], lean: [], ee: [] };
    const srvDeltas = { node: [], lean: [], ee: [] };
    async function take(arm) {
      const before = sink === null ? null : { ...sink.state };
      const x = await runArm(arm, c, port, variant);
      const after = sink === null ? null : { ...sink.state };
      samples[arm].push(x.cpu);
      sinks[arm].push(x.req > 0 ? x.sink / x.req : 0);
      busies[arm].push(x.busy);
      fails[arm].push(x.fail);
      if (sink !== null) {
        srvDeltas[arm].push({
          req: after.served - before.served,
          sunk: after.sunk - before.sunk,
          life: x.warm + x.req
        });
      }
    }
    for (let r = 0; r < ROUNDS; r++) {
      const order = r % 2 === 0
        ? ['node', 'lean', 'ee', 'ee', 'lean', 'node']
        : ['ee', 'lean', 'node', 'node', 'lean', 'ee'];
      for (const arm of order) {
        await take(arm);
      }
      process.stderr.write('.');
    }

    console.log(`\n== ${c.label} ==`);
    const med = {};
    for (const arm of ['node', 'lean', 'ee']) {
      const a = samples[arm];
      med[arm] = median(a);
      const failTotal = fails[arm].reduce((n, f) => n + f, 0);
      const srvLine = sink === null
        ? ''
        : ' srv=' + median(srvDeltas[arm].map((d) => d.req)) + '/' +
          median(srvDeltas[arm].map((d) => d.sunk)) +
          ' (child lifetime req=' + median(srvDeltas[arm].map((d) => d.life)) + ')';
      console.log(`${arm.padEnd(5)} cpu=${med[arm].toFixed(3)} us/req  ` +
                  `spread=${spread(a).toFixed(3)}  busy=${median(busies[arm]).toFixed(0)}%  ` +
                  `sink/req=${median(sinks[arm]).toFixed(0)}  fail=${failTotal}${srvLine}`);
    }
    console.log(`ee/lean = x${(med.ee / med.lean).toFixed(3)}   ` +
                `node/lean = x${(med.node / med.lean).toFixed(3)}   ` +
                `node/ee = x${(med.node / med.ee).toFixed(3)}`);

    if (sink !== null) {
      sink.server.close();
    } else {
      nghttpd.kill();
    }
  }
  process.exit(0);
})().catch((err) => {
  console.error('ab crashed: ' + (err && err.stack || err));
  process.exit(1);
});

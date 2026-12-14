// One client arm, one payload: start a dedicated nghttpd, run the load loop with
// the arm's client library as the ONLY difference, and print a single JSON
// result line for matrix.js to collect.
//
//   node bench/client/run.js --arm="h2lean client" --body=16384 --duration=6 --port=8970
//
// The server is nghttpd (nghttp2's own C server) serving a fixed static file, so
// it is the same high-capacity responder for every arm and the bottleneck under
// measurement is the client process. Windows are set to 4 MB (-w/-W 22, i.e.
// 2**22-1) so a 256 kB response is not flow-control-throttled -- the same reason
// the showcase gives h2load -w/-W 22. -m 1024 keeps the per-connection
// concurrency cap far above the offered 64 streams per connection, and -n 4
// spreads accepted connections over worker threads. nghttpd is spawned with the
// docroot as its cwd and serves paths relative to it: an absolute --htdocs
// answered 404 even to nghttp's own client on this host (the working recipe is in
// test/client/client-roundtrip.test.js).
//
// The faith arm (arms.js documents the shape differences) gets nghttpd with
// TLS+ALPN instead of --no-tls: faith 1.1.0 has no h2c prior knowledge, measured
// by tools/probe-faith.js. Its server certificate is the serverAuth pair from
// test/fixtures-tls.js -- rustls refuses the plain test fixture (no EKU).
//
// Metrics, per the repo's benchmark conventions:
//   * req/s     -- requests COMPLETED inside a fixed measurement window. Slots
//                  keep re-issuing until the cutoff and the window's count is
//                  frozen there (in-flight stragglers are drained but not
//                  counted), so a faster arm never earns dead-slot idle time;
//   * cpuPerReq -- process.cpuUsage() delta (user+system: the full cost of owning
//                  the socket) over the window, read inside the client
//                  process. Process-wide means faith's Rust network threads are
//                  counted too. This is the metric that travels; raw req/s
//                  moves 8-13% run-to-run on identical code.
// Every arm gets the identical worker shape: conn x streams persistent
// connection groups, one in-flight request per slot, re-issued on response end,
// body consumed (a server that never reads is not a benchmark, and neither is a
// client that never reads -- the body bytes are what the decode path costs).
const { spawn } = require('node:child_process');
const fs = require('node:fs');
const net = require('node:net');
const path = require('node:path');
const ARMS = require('./arms');

const opt = Object.fromEntries(process.argv.slice(2).map((a) => {
  const m = /^--([^=]+)=(.*)$/.exec(a);
  return m ? [m[1], m[2]] : [a.slice(2), true];
}));

const arm = ARMS[opt.arm];
if (!arm) {
  console.error('unknown arm: ' + opt.arm + ' (have: ' + Object.keys(ARMS).join(', ') + ')');
  process.exit(2);
}
const body = Number(opt.body || 0);
const duration = Number(opt.duration || 6);
const port = Number(opt.port || 8970);
const quiet = opt.verbose !== true && opt.verbose !== '1';
const isFetch = arm.kind === 'fetch';
// Real-world scenario knobs, set per arm in arms.js. `freeze` reuses one frozen
// request-header object across every slot so the client's outbound block cache
// can replay the encoded block; `batch` opts connect() into lib/fast-tick.js's
// batched tick pump; `noreuse` disables staging-buffer recycling; `ephemeral`
// borrows one shared read slab per session. All default off, so the shipped arms
// keep their old shape.
const freeze = arm.freeze === true;
const batch = arm.batch === true;
const noreuse = arm.noreuse === true;
const ephemeral = arm.ephemeral === true;

// A paired tree-vs-tree driver may point at another checkout's entry point; without
// the env var this is the shipped tree, which is what matrix.js measures.
const impl = arm.impl === 'h2lean'
  ? require(process.env.H2LEAN_INDEX || path.join(__dirname, '../../index'))
  : require(arm.impl);
const tlsPair = arm.tls ? require('../../test/fixtures-tls').serverAuth() : null;

// Docroot: one static file, written fresh every spawn, served at /f/index.html.
const dir = path.join(__dirname, 'dir');
fs.mkdirSync(path.join(dir, 'f'), { recursive: true });
fs.writeFileSync(path.join(dir, 'f', 'index.html'), 'x'.repeat(body));
const servedPath = '/f/index.html';

function ready(cb) {
  const deadline = Date.now() + 3000;
  const probe = () => {
    const s = net.connect(port, '127.0.0.1', () => {
      s.destroy(); cb(true);
    });
    s.on('error', () => {
      s.destroy();
      if (Date.now() < deadline) {
        setTimeout(probe, 25);
      } else {
        cb(false);
      }
    });
  };
  probe();
}

const srv = spawn('nghttpd',
  (arm.tls ? [] : ['--no-tls']).concat(
    ['-m', '1024', '-n', '4', '-w', '22', '-W', '22', String(port)],
    arm.tls ? [tlsPair.keyPath, tlsPair.certPath] : ['.']),
  { cwd: dir, stdio: ['ignore', 'ignore', 'pipe'] });
let srvErr = '';
srv.stderr.on('data', (d) => {
  srvErr += d;
});

const wait = (ms) => new Promise((r) => setTimeout(r, ms));

// One round-trip on one connection, resolving when the response body is fully
// consumed. Identical call shape on the node:http2 and h2lean arms -- same
// method, same listener set, same per-slot loop -- so differences in V8 inlining
// cannot be blamed on the harness; they would be the library's own.
// UNIQUE_HEADERS=1 gives every request its own headers object, so the client's
// request-block cache misses on every slot and the encode path is exercised. Off
// (the default) keeps the one shared object the other client benches always used.
// The `freeze` arm always uses its one frozen shared object: unique objects would
// defeat the block cache this arm exists to measure.
const UNIQUE_HEADERS = process.env.UNIQUE_HEADERS === '1' && !freeze;
let headerSeq = 0;

function once(sess, headers, slot) {
  return new Promise((resolve, reject) => {
    let bytes = 0;
    slot.pending = true;
    const sent = UNIQUE_HEADERS
      ? { ':method': 'GET', ':path': servedPath, 'x-i': String(++headerSeq) }
      : headers;
    const s = sess.request(sent);
    s.on('data', (d) => {
      bytes += d.length;
    });
    s.on('error', (e) => {
      slot.pending = false; reject(e);
    });
    s.on('end', () => {
      slot.pending = false; resolve(bytes);
    });
  });
}

// The fetch arm's round-trip: same slot contract (pending flag, resolve on full
// body consumption, byte count), expressed as fetch() + a reader loop. The body
// is read chunk by chunk and only its length kept, the way the 'data' listener
// above does -- arrayBuffer() would add a whole-body copy the other arms skip.
async function onceFetch(agent, url, slot) {
  slot.pending = true;
  try {
    const res = await impl.fetch(url, { agent });
    if (res.status !== 200) {
      throw new Error('unexpected status ' + res.status);
    }
    let bytes = 0;
    const reader = res.body.getReader();
    for (;;) {
      const { done, value } = await reader.read();
      if (done) {
        break;
      }
      bytes += value.length;
    }
    slot.pending = false;
    return bytes;
  } catch (e) {
    slot.pending = false;
    throw e;
  }
}

(async () => {
  const up = await new Promise((r) => ready(r));
  if (!up) {
    console.error('nghttpd never came up: ' + srvErr.slice(0, 400)); srv.kill(); process.exit(1);
  }
  await wait(200);

  const headers = freeze
    ? Object.freeze({ ':method': 'GET', ':path': servedPath })
    : { ':method': 'GET', ':path': servedPath };
  const origin = (arm.tls ? 'https://' : 'http://') + '127.0.0.1:' + port;
  const round = isFetch ? onceFetch : once;
  const target = isFetch ? origin + servedPath : headers;
  const slots = [];
  for (let c = 0; c < arm.conn; c++) {
    // One Agent per connection group: a warm faith Agent multiplexes its slots
    // onto one pooled h2 connection (measured via agent.connections()), so the
    // group count approximates the other arms' pinned socket count. Revocation
    // checking is off: OneCRL/CRLite are background downloads none of the other
    // arms pays, and the fixture CA is local anyway.
    const sess = isFetch
      ? new impl.Agent({
        tls: { extraRoots: [tlsPair.cert], revocation: { onecrl: false, crlite: false } }
      })
      : batch ? impl.connect(origin, { batchNextTick: true })
        : noreuse ? impl.connect(origin, { reuseBuffers: false })
          : ephemeral ? impl.connect(origin, { ephemeralBuffers: true }) : impl.connect(origin);
    // node throws a TypeError if setLocalWindowSize() runs before 'connect'
    // (kHandle not ready), so grant the window on that event for BOTH arms; the
    // warmup absorbs it, keeping it out of the measurement window.
    if (arm.window && !isFetch) {
      sess.once('connect', () => sess.setLocalWindowSize(arm.window));
    }
    if (!isFetch) {
      sess.on('error', () => {});
    }
    for (let i = 0; i < arm.streams; i++) {
      const slot = { sess, active: false, pending: false, done: 0, fail: 0 };
      slot.tick = async () => {
        if (!slot.active) {
          return;
        }
        try {
          await round(sess, target, slot);
          slot.done++;
        } catch {
          slot.fail++; slot.active = false;
        }
        if (slot.active) {
          slot.tick();
        }
      };
      slots.push(slot);
    }
  }

  // Warmup: let the stack reach steady state (TCP write buffers, HPACK dynamic
  // tables, V8 tier-up of the hot loops) BEFORE any counter is read, so the
  // measurement window costs none of the handshake or the interpretation ramp.
  for (const slot of slots) {
    slot.active = true; slot.tick();
  }
  await wait(800);
  let warm = 0;
  for (const slot of slots) {
    warm += slot.done;
  }
  for (const slot of slots) {
    slot.done = 0; slot.fail = 0;
  }

  // Window: cpu is read at both ends of exactly `duration` seconds of load; the
  // per-slot counts are frozen at the cutoff, then the stragglers drain quietly.
  const c0 = process.cpuUsage();
  // Memory sampling is opt-in so matrix.js's cpuPerReq keeps its old call shape.
  const memSamples = process.env.MEM_SAMPLE === '1' ? [] : null;
  const memTimer = memSamples === null ? null
    : setInterval(() => memSamples.push(process.memoryUsage()), 100);
  await wait(duration * 1000);
  const cpu = process.cpuUsage(c0);
  let mem;
  if (memSamples !== null) {
    clearInterval(memTimer);
    const avg = (k) => memSamples.length === 0 ? 0
      : memSamples.reduce((s, m) => s + m[k], 0) / memSamples.length;
    mem = {
      rssAvg: avg('rss'),
      rssMax: memSamples.length === 0 ? 0 : Math.max(...memSamples.map((m) => m.rss)),
      extAvg: avg('external'),
      arrayAvg: avg('arrayBuffers')
    };
  }
  for (const slot of slots) {
    slot.active = false;
  }
  let n = 0, fail = 0;
  for (const slot of slots) {
    n += slot.done; fail += slot.fail;
  }
  for (let i = 0; i < 200 && slots.some((s) => s.pending); i++) {
    await wait(20);
  }

  const result = {
    arm: opt.arm, label: arm.label, impl: arm.impl, body,
    transport: arm.tls ? 'h2-tls' : 'h2c',
    conn: arm.conn, streams: arm.streams, duration,
    n, fail, warm,
    rps: n / duration,
    cpuPerReq: (cpu.user + cpu.system) / n,
    ...(mem === undefined ? {} : { mem })
  };
  if (!quiet) {
    console.log(`\n### ${arm.label} | body=${body}B slots=${arm.conn}x${arm.streams} ` +
                `dur=${duration}s`);
    console.log(`    ${result.rps.toFixed(0)} req/s, ${result.cpuPerReq.toFixed(3)} us/req, ` +
                `n=${n}, fail=${fail}, warmup=${warm}`);
  }
  console.log('RESULT ' + JSON.stringify(result));
  for (const sess of new Set(slots.map((s) => s.sess))) {
    if (isFetch) {
      sess.close();
    } else {
      sess.destroy();
    }
  }
  srv.kill();
  process.exit(0);
})().catch((err) => {
  console.error('arm crashed: ' + (err && err.stack || err));
  srv.kill();
  process.exit(1);
});

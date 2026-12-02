// ONE client arm of the EE decision matrix (bench/client/duplex-ee-ab.js), run as
// its own process so process.cpuUsage() is pure client cost -- the load loop lives
// here, the fixture lives in the parent.
//
//   PORT=.. ARM=node|lean|ee UP=.. DOWN=.. DURATION=.. CONN=.. STREAMS=.. VARIANT=.. \
//     node bench/client/duplex-ee-arm.js
//
// node = node:http2's own client, the paired reference
// lean = the shipped Duplex client stream (this tree)
// ee   = the hand-written-EventEmitter variant the parent built out of lib/
//        (bench/client/duplex-ee-variant.patch, vehicle -- see its header comment)
//
// The worker shape is bench/client/run.js's own: conn x streams persistent
// connection groups, one in-flight request per slot, re-issued on response end,
// body consumed through a flowing 'data' listener. The only per-arm difference is
// which connect() the slot loop runs against; every call shape (headers object,
// endStream option, listener set) is identical across arms so V8 inlining
// differences cannot be blamed on the harness.
// On exit prints:  CPU=<us-per-req> REQ=<count> BUSY=<pct> SINK=<octets> FAIL=<n> WARM=<n>
'use strict';

const PORT = Number(process.env.PORT);
const ARM = process.env.ARM || 'lean';
const UP = Number(process.env.UP || 0);
// TICK=batch connects with batchNextTick: true, the way an application that
// passes that option runs. UNIQ=1 gives every request its own path and x-req
// value in an unfrozen headers object, the way a client that never repeats a
// header block runs; without it the shared frozen HEADERS below are used.
const TICK = process.env.TICK === 'batch';
const UNIQ = process.env.UNIQ === '1';
let seq = 0;
const DURATION = Number(process.env.DURATION || 5000);
const CONN = Number(process.env.CONN || 8);
const STREAMS = Number(process.env.STREAMS || 64);

const impl = ARM === 'node' ? require('node:http2')
  : ARM === 'ee' ? require(process.env.VARIANT)
    : require('../../index');

const origin = 'http://127.0.0.1:' + PORT;
const upBody = UP > 0 ? Buffer.alloc(UP, 0x61) : null;
// run.js's minimal header shape: both libraries complete :scheme/:authority from
// the connect origin and encode the same wire block for the same object.
const HEADERS = Object.freeze(upBody
  ? { ':method': 'POST', ':path': '/up', 'content-length': String(UP) }
  : { ':method': 'GET', ':path': '/f/index.html' });
// Explicit on both sides: node's request() defaults endStream to false and
// h2lean's to payloadMeaningless(method) -- pinned, or the arms would not put the
// same frames on the wire (AGENTS.md 7: both arms do the same work).
const OPTIONS = Object.freeze({ endStream: upBody === null });

const slots = [];
let done = 0;
let sink = 0;
let warm = 0;
let cpu0 = null;
let t0 = 0;

function once(sess, slot) {
  slot.pending = true;
  let s;
  try {
    // UNIQ keeps the base keys and the same call shape; only the values that a
    // real client would vary (path, request id) change, and the object is fresh
    // and unfrozen each call.
    const h = UNIQ
      ? { ...HEADERS, ':path': upBody ? '/up/' + (++seq) : '/f/' + (++seq), 'x-req': String(seq) }
      : HEADERS;
    s = sess.request(h, OPTIONS);
  } catch {
    slot.pending = false;
    slot.fail++; slot.active = false;
    return;
  }
  s.on('error', () => {
    slot.pending = false;
    slot.fail++; slot.active = false;
  });
  s.on('data', (d) => {
    sink += d.length;
  });
  s.on('end', () => {
    slot.pending = false;
    if (slot.active) {
      slot.done++; done++; once(sess, slot);
    }
  });
  if (upBody !== null) {
    s.end(upBody);
  }
}

for (let c = 0; c < CONN; c++) {
  const sess = impl.connect(origin, TICK ? { batchNextTick: true } : undefined);
  sess.on('error', () => {});
  for (let i = 0; i < STREAMS; i++) {
    const slot = { active: true, pending: false, done: 0, fail: 0 };
    slots.push(slot);
    // The connect handshake leaves the window here: slots issued before the
    // session is up queue on the session (h2lean) or the first request waits for
    // the 'connect' event's socket work either way.
    once(sess, slot);
  }
}

console.log('listening ' + PORT);
// Warmup: handshake, HPACK dynamic tables and V8 tier-up all land here, the way
// run.js's own warmup does.
setTimeout(() => {
  warm = slots.reduce((n, s) => n + s.done, 0);
  done = 0; sink = 0;
  cpu0 = process.cpuUsage();
  t0 = Number(process.hrtime.bigint());
}, 800);
setTimeout(() => {
  const cpu = process.cpuUsage(cpu0);
  const cpuMs = (cpu.user + cpu.system) / 1000;
  const wallMs = (Number(process.hrtime.bigint()) - t0) / 1e6;
  for (const s of slots) {
    s.active = false;
  }
  // Frozen at the cutoff, before the drain -- the run.js freeze semantics: a
  // request cut off by the window is never counted and never dropped mid-body.
  const req = done;
  const failures = slots.reduce((n, s) => n + s.fail, 0);
  const sinkAt = sink;
  const until = Date.now() + 4000;
  const drain = () => {
    if (!slots.some((s) => s.pending) || Date.now() > until) {
      console.log(`CPU=${(cpuMs * 1000 / (req || 1)).toFixed(3)} REQ=${req} ` +
                  `BUSY=${(cpuMs * 100 / wallMs).toFixed(1)} SINK=${sinkAt} ` +
                  `FAIL=${failures} WARM=${warm}`);
      process.exit(0);
    }
    setTimeout(drain, 20);
  };
  drain();
}, 800 + DURATION);

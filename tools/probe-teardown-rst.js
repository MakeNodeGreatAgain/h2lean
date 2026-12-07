// The teardown-RST question behind the maxSessionMemory pin (test/inbound-limits.test.js):
// a compat handler answers `req.resume(); res.end('ok')` for header-only GETs whose HEADERS
// carry no END_STREAM, so the request body never arrives. Does the server put RST_STREAM on
// the wire for those live streams when the probe socket closes? Measured on a live v26.14.0
// server: node sends none at 5 and at 50 streams, and h2lean matches -- the read half stays
// open until the peer's END_STREAM or reset, and a socket close resets nothing. The 2000-stream
// flood in the test adds node's ENHANCE_YOUR_CALM memory refusals on top; this probe isolates
// the teardown shape without the memory pressure.
//
//   node tools/probe-teardown-rst.js            -> both stacks
//   node tools/probe-teardown-rst.js node       -> node only
//   N=50 node tools/probe-teardown-rst.js       -> stream count per arm
'use strict';
const net = require('node:net');
const f = require('../lib/frames');
const h2lean = require('../index');
const nodeHttp2 = require('node:http2');
const { listen, closeServer } = require('../test/diff-harness');

const N = Number(process.env.N || 5);
const REQ = Buffer.from([0x82, 0x84, 0x86, 0x01, 9, ...Buffer.from('localhost', 'latin1')]);
const EOH = f.F_END_HEADERS;
const CODES = { 0: 'NO_ERROR', 1: 'PROTOCOL_ERROR', 3: 'FLOW_CONTROL_ERROR', 11: 'ENHANCE_YOUR_CALM' };
const name = (n) => CODES[n] !== undefined ? CODES[n] : String(n);

function frame(type, flags, sid, payload) {
  const head = Buffer.alloc(f.HEADER_LEN);
  f.writeHeader(head, 0, payload.length, type, flags, sid);
  return Buffer.concat([head, payload]);
}

async function run(label, impl) {
  const srv = impl.createServer({}, (req, res) => {
    req.resume();
    res.end('ok');
  });
  let accepted = 0;
  srv.on('stream', () => {
    accepted++;
  });
  const errors = [];
  srv.on('sessionError', (e) => errors.push(`${e.code}:${e.message}`));
  srv.on('session', (s) => s.on('error', (e) => errors.push(`${e.code}:${e.message}`)));
  srv.on('error', () => {});
  const port = await listen(srv);
  const rst = [];
  let buf = Buffer.alloc(0);
  await new Promise((resolve) => {
    const sock = net.connect(port, '127.0.0.1');
    sock.on('error', () => {});
    sock.on('data', (d) => {
      buf = Buffer.concat([buf, d]);
      for (;;) {
        if (buf.length < f.HEADER_LEN) {
          return;
        }
        const len = buf.readUIntBE(0, 3);
        if (buf.length < f.HEADER_LEN + len) {
          return;
        }
        if (buf[3] === f.RST_STREAM) {
          rst.push(name(buf.readUInt32BE(f.HEADER_LEN)));
        }
        buf = buf.subarray(f.HEADER_LEN + len);
      }
    });
    sock.on('connect', () => {
      sock.write(Buffer.concat([f.PREFACE, frame(f.SETTINGS, 0, 0, Buffer.alloc(0))]));
    });
    setTimeout(() => {
      const frames = [];
      for (let i = 0; i < N; i++) {
        frames.push(frame(f.HEADERS, EOH, 1 + 2 * i, REQ));
      }
      sock.write(Buffer.concat(frames));
    }, 80);
    // a long quiet wait so every answer and teardown frame has landed before the
    // socket closes
    setTimeout(() => {
      sock.destroy();
      resolve();
    }, 1500);
  });
  await closeServer(srv);
  const tally = {};
  for (const c of rst) {
    tally[c] = (tally[c] || 0) + 1;
  }
  console.log(`${label}: ${JSON.stringify({ accepted, rst: tally, errors })}`);
}

const both = !process.argv[2];
const jobs = [both || process.argv[2] === 'node' ? run('node', nodeHttp2) : null,
  both || process.argv[2] === 'h2lean' ? run('h2lean', h2lean) : null]
  .filter(Boolean);
Promise.all(jobs).catch((e) => {
  console.error(e);
  process.exit(1);
});

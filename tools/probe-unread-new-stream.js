// Scratch probe for DIVERGENCES.md 49: with unread DATA already over maxSessionMemory,
// does a NEW stream get served or refused? Both stacks, same config: budget 1 decimal MB,
// both windows 8 MiB, 3.5 MiB unread upload on sid 1, then HEADERS on sid 3.
// Run: node tools/probe-unread-new-stream.js [lean]
'use strict';
const net = require('node:net');
const lean = process.argv[2] === 'lean';
const http2 = lean ? require('../index.js') : require('node:http2');
const f = require('../lib/frames');

const UPLOAD = 3.5 * 1024 * 1024;
const WIN = 8 * 1024 * 1024;
const CHUNK = 16384;
const REQ = Buffer.from([0x82, 0x84, 0x86, 0x01, 9, ...Buffer.from('localhost', 'latin1')]);

function frame(type, flags, sid, payload) {
  const head = Buffer.alloc(f.HEADER_LEN);
  f.writeHeader(head, 0, payload.length, type, flags, sid);
  return Buffer.concat([head, payload]);
}
const wait = (ms) => new Promise((r) => setTimeout(r, ms));

async function main() {
  const stack = lean ? 'h2lean' : 'node';
  const srv = http2.createServer({
    maxSessionMemory: 1,
    settings: { initialWindowSize: WIN }
  });
  const events = [];
  let accepted = 0;
  srv.on('error', (e) => events.push(`srvError ${e.code}: ${e.message}`));
  srv.on('session', (s) => {
    s.setLocalWindowSize(WIN);
    s.on('error', (e) => events.push(`sessError ${e.code}: ${e.message}`));
  });
  srv.on('sessionError', (e) => events.push(`sessionError ${e.code}: ${e.message}`));
  srv.on('stream', (stream) => {
    accepted++;
    // An open response: an ended one resets the unread request with RST(NO_ERROR)
    // and releases the queue, which would erase the pressure this probe measures.
    stream.respond({ ':status': 200 });
  });
  const port = await new Promise((r) => srv.listen(0, '127.0.0.1', () => r(srv.address().port)));

  const sock = net.connect(port, '127.0.0.1');
  sock.on('error', (e) => events.push(`sock ${e.code}`));
  const seen = [];
  let pending = Buffer.alloc(0);
  sock.on('data', (chunk) => {
    pending = Buffer.concat([pending, chunk]);
    for (;;) {
      if (pending.length < f.HEADER_LEN) {
        return;
      }
      const len = pending.readUIntBE(0, 3);
      if (pending.length < f.HEADER_LEN + len) {
        return;
      }
      const type = pending[3];
      const flags = pending[4];
      const sid = pending.readUInt32BE(5) & 0x7fffffff;
      const body = pending.subarray(f.HEADER_LEN, f.HEADER_LEN + len);
      pending = pending.subarray(f.HEADER_LEN + len);
      if (type === f.SETTINGS && !(flags & f.F_ACK)) {
        sock.write(frame(f.SETTINGS, f.F_ACK, 0, Buffer.alloc(0)));
      } else if (type === f.RST_STREAM) {
        seen.push(`RST ${sid} code=${body.readUInt32BE(0)}`);
      } else if (type === f.GOAWAY) {
        seen.push(`GOAWAY code=${body.readUInt32BE(4)} dbg=${body.subarray(8).toString()}`);
      } else if (type === f.HEADERS) {
        seen.push(`HEADERS sid=${sid}`);
      }
    }
  });
  await new Promise((r) => sock.once('connect', r));
  sock.write(Buffer.concat([f.PREFACE, frame(f.SETTINGS, 0, 0, Buffer.alloc(0))]));
  await wait(200);
  sock.write(frame(f.HEADERS, f.F_END_HEADERS, 1, REQ));
  await wait(120);
  const parts = [];
  for (let n = 0; n < UPLOAD; n += CHUNK) {
    parts.push(frame(f.DATA, 0, 1, Buffer.alloc(CHUNK, 0x61)));
  }
  sock.write(Buffer.concat(parts));
  await wait(300);
  sock.write(frame(f.HEADERS, f.F_END_HEADERS, 3, REQ));
  sock.write(frame(f.HEADERS, f.F_END_HEADERS, 5, REQ));
  await wait(400);
  console.log(`[${stack}] accepted=${accepted} peer-saw: ${seen.join(' | ') || '(nothing)'}`);
  console.log(`[${stack}] server events: ${events.join(' | ') || '(none)'}`);
  sock.destroy();
  srv.close();
}
main();

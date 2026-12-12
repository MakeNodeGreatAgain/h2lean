// Local, untracked measurement of the over-size + undecodable CONTINUATION case
// pinned in test/inbound-limits.test.js. Same frame shape, node:http2 only.
'use strict';
const net = require('node:net');
const h2 = require('node:http2');
const f = require('../lib/frames');

const REQ = Buffer.from([0x82, 0x84, 0x86, 0x01, 9, ...Buffer.from('localhost', 'latin1')]);
const big = (n) => Buffer.alloc(n, 0x61);
function frame(type, flags, sid, payload) {
  const head = Buffer.alloc(f.HEADER_LEN);
  f.writeHeader(head, 0, payload.length, type, flags, sid);
  return Buffer.concat([head, payload]);
}
const CODES = { 0: 'NO_ERROR', 1: 'PROTOCOL_ERROR', 2: 'INTERNAL_ERROR',
  3: 'FLOW_CONTROL_ERROR', 5: 'STREAM_CLOSED', 6: 'FRAME_SIZE_ERROR',
  7: 'REFUSED_STREAM', 9: 'COMPRESSION_ERROR', 11: 'ENHANCE_YOUR_CALM' };

function drive(port) {
  return new Promise((resolve) => {
    const seen = [];
    let acc = Buffer.alloc(0), started = false, settled = false, timer = null;
    const finish = () => {
      if (settled) {
        return;
      }
      settled = true;
      if (timer !== null) {
        clearTimeout(timer);
      }
      sock.destroy();
      resolve(seen.join(' ') || 'nothing');
    };
    const sock = net.connect(port, '127.0.0.1');
    sock.on('error', () => {});
    sock.on('data', (d) => {
      acc = Buffer.concat([acc, d]);
      for (;;) {
        if (settled || acc.length < f.HEADER_LEN) {
          return;
        }
        const len = (acc[0] << 16) | (acc[1] << 8) | acc[2];
        if (acc.length < f.HEADER_LEN + len) {
          return;
        }
        const type = acc[3], flags = acc[4];
        const payload = acc.subarray(f.HEADER_LEN, f.HEADER_LEN + len);
        acc = acc.subarray(f.HEADER_LEN + len);
        if (type === f.SETTINGS && !(flags & f.F_ACK)) {
          sock.write(frame(f.SETTINGS, f.F_ACK, 0, Buffer.alloc(0)));
          if (!started) {
            started = true;
            sock.write(frame(f.HEADERS, 0, 1, REQ));
            sock.write(frame(f.CONTINUATION, f.F_END_HEADERS, 1, big(16385)));
          }
        } else if (type === f.GOAWAY) {
          const code = payload.readUInt32BE(4);
          seen.push(`GOAWAY(${CODES[code] || code},last=${payload.readUInt32BE(0)})`);
          finish();
        } else if (type === f.RST_STREAM) {
          const c = payload.readUInt32BE(0);
          if (c !== 0) {
            seen.push(`RST(${CODES[c] || c})`);
          }
        }
      }
    });
    sock.on('connect', () => {
      sock.write(Buffer.concat([f.PREFACE, frame(f.SETTINGS, 0, 0, Buffer.alloc(0))]));
    });
    timer = setTimeout(finish, 350);
  });
}

(async () => {
  const rounds = [];
  for (let i = 0; i < 5; i++) {
    const srv = h2.createServer();
    srv.on('stream', (s) => s.on('error', () => {}));
    srv.on('error', () => {});
    await new Promise((r) => srv.listen(0, '127.0.0.1', r));
    rounds.push(await drive(srv.address().port));
    await new Promise((r) => srv.close(r));
  }
  console.log(`node ${process.versions.node}: ${rounds.join(' | ')}`);
})().catch((e) => {
  console.error(e); process.exitCode = 1;
});

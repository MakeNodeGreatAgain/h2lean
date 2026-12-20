// Wire probe for B5: an inbound GOAWAY's Last-Stream-ID parity rule. nghttp2
// (node's C layer) refuses an odd Last-Stream-ID on a GOAWAY it receives and
// accepts every even id; h2lean's server mirrors that with a fatal, and
// h2lean's client deliberately has no parity check (a server's last-stream-id
// is odd or zero by role construction). Sends an odd-last and an even-last
// GOAWAY to a live server of each stack on separate connections.
//   node tools/probe-goaway-last-parity.js
'use strict';
const net = require('node:net');
const f = require('../lib/frames');

const arms = [
  ['native', require('node:http2')],
  ['h2lean', require('../index')]
];

function goaway(last, code, reason) {
  const r = reason ? Buffer.from(reason, 'latin1') : Buffer.alloc(0);
  const body = Buffer.alloc(8 + r.length);
  body.writeUInt32BE(last >>> 0, 0);
  body.writeUInt32BE(code >>> 0, 4);
  r.copy(body, 8);
  const head = Buffer.alloc(f.HEADER_LEN);
  f.writeHeader(head, 0, body.length, f.GOAWAY, 0, 0);
  return Buffer.concat([head, body]);
}

function runArm(kind, impl, last) {
  return new Promise((resolve) => {
    const out = [];
    const srv = impl.createServer(() => {});
    srv.on('sessionError', (e) => out.push(`sessionError ${e.code} "${e.message}"`));
    srv.on('session', (s) => {
      s.on('close', () => out.push('session-close'));
    });
    srv.listen(0, '127.0.0.1', () => {
      const emptySettings = Buffer.alloc(f.HEADER_LEN);
      f.writeHeader(emptySettings, 0, 0, f.SETTINGS, 0, 0);
      const sock = net.connect(srv.address().port, '127.0.0.1', () => {
        sock.write(Buffer.concat([f.PREFACE, emptySettings, goaway(last, 0, '')]));
      });
      sock.on('data', (d) => {
        for (let i = 0; i + f.HEADER_LEN <= d.length; i += f.HEADER_LEN) {
          const type = d[i + 3];
          out.push(`frame type=${type}`);
        }
      });
      sock.on('error', (e) => out.push(`socket error ${e.code}`));
      setTimeout(() => {
        sock.destroy();
        srv.close();
        resolve(out);
      }, 800);
    });
  });
}

(async () => {
  for (const last of [3, 4]) {
    for (const [kind, impl] of arms) {
      const lines = await runArm(kind, impl, last);
      console.log(`last=${last} ${kind}: ${lines.join(' | ')}`);
    }
  }
})();

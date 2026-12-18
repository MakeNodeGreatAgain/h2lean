// Scratch probe: does a live node:http2 client credit WINDOW_UPDATE as DATA arrives
// or only as the application reads it? Not shipped, not committed.
'use strict';
const net = require('node:net');
const http2 = require('node:http2');

const READ = process.argv.includes('--read');

function frame(type, flags, sid, payload) {
  const h = Buffer.allocUnsafe(9);
  h.writeUIntBE(payload === null ? 0 : payload.length, 0, 3);
  h[3] = type;
  h[4] = flags;
  h.writeUInt32BE(sid, 5);
  return payload === null ? h : Buffer.concat([h, payload]);
}

const server = net.createServer((sock) => {
  let pending = Buffer.alloc(0);
  let prefaceDone = false;
  let answered = false;
  sock.write(frame(4, 0, 0, Buffer.alloc(0))); // our SETTINGS
  sock.on('data', (d) => {
    pending = pending.length === 0 ? d : Buffer.concat([pending, d]);
    if (pending.length < 24) {
      return;
    }
    if (!prefaceDone) {
      pending = pending.subarray(24);
      prefaceDone = true;
    }
    for (;;) {
      if (pending.length < 9) {
        return;
      }
      const len = pending.readUIntBE(0, 3);
      if (pending.length < 9 + len) {
        return;
      }
      const type = pending[3];
      const sid = pending.readUInt32BE(5) & 0x7fffffff;
      if (type === 8) {
        const delta = pending.readUInt32BE(9);
        console.log(`CLIENT WINDOW_UPDATE sid=${sid} delta=${delta}`);
      }
      pending = pending.subarray(9 + len);
      if (type === 4 && !answered) {
        answered = true;
        sock.write(frame(4, 1, 0, null)); // SETTINGS ACK
        // :status 200, literal without indexing, indexed name 8
        sock.write(frame(1, 4, 1, Buffer.from([0x08, 0x03, 0x32, 0x30, 0x30])));
        for (let i = 0; i < 5; i++) {
          sock.write(frame(0, 0, 1, Buffer.alloc(16384, 0x61)));
        }
      }
    }
  });
  sock.on('error', () => {});
});

server.listen(0, '127.0.0.1', () => {
  const port = server.address().port;
  const client = http2.connect(`http://127.0.0.1:${port}`);
  client.on('error', () => {});
  const req = client.request({ ':path': '/' });
  req.on('response', (headers) => {
    console.log(`response status=${headers[':status']}, reading=${READ}`);
    if (READ) {
      req.on('data', () => {});
    }
    req.on('end', () => console.log('response end'));
  });
  req.on('error', (e) => console.log(`req error ${e.code}`));
  req.end();
  setTimeout(() => {
    console.log('--- done ---');
    client.destroy();
    server.close();
  }, 1500);
});

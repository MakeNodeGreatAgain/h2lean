'use strict';
// The excluded shape: END_STREAM ahead of a NO_ERROR reset with the request writable
// still open. Prints node's and h2lean's transcripts. The code to send is argv[2].
const http2 = require('node:http2');
const h2lean = require('../index');
const net = require('node:net');
const f = require('../lib/frames');

function frame(type, flags, sid, payload) {
  const head = Buffer.alloc(f.HEADER_LEN);
  f.writeHeader(head, 0, payload.length, type, flags, sid);
  return Buffer.concat([head, payload]);
}
const rst = Buffer.alloc(4);
rst.writeUInt32BE(Number(process.argv[2] || 0), 0);
const frames = [
  frame(f.HEADERS, f.F_END_HEADERS, 1, Buffer.from([0x88])),
  frame(f.DATA, f.F_END_STREAM, 1, Buffer.alloc(100, 0x44)),
  frame(f.RST_STREAM, 0, 1, rst)
];
function rawServer() {
  return new Promise((resolve) => {
    const sockets = [];
    const srv = net.createServer((sock) => {
      sockets.push(sock);
      sock.on('error', () => {});
      sock.write(frame(f.SETTINGS, 0, 0, Buffer.alloc(0)));
      let preface = false, rest = Buffer.alloc(0);
      sock.on('data', (d) => {
        rest = Buffer.concat([rest, d]);
        if (!preface) {
          if (rest.length < f.PREFACE_LEN) {
            return;
          }
          preface = true; rest = rest.subarray(f.PREFACE_LEN);
        }
        let off = 0;
        while (off + f.HEADER_LEN <= rest.length) {
          const len = (rest[off] << 16) | (rest[off + 1] << 8) | rest[off + 2];
          const type = rest[off + 3];
          if (off + f.HEADER_LEN + len > rest.length) {
            break;
          }
          off += f.HEADER_LEN + len;
          if (type === f.HEADERS) {
            for (const af of frames) {
              sock.write(af);
            }
          }
        }
        rest = rest.subarray(off);
      });
    });
    srv.listen(0, '127.0.0.1', () => resolve({ srv, sockets }));
  });
}
async function run(impl) {
  const { srv, sockets } = await rawServer();
  try {
    const events = [];
    const sess = impl.connect(`http://127.0.0.1:${srv.address().port}`);
    sess.on('error', () => {});
    const req = sess.request({ ':path': '/', ':method': 'POST' });
    req.on('response', () => events.push('response'));
    let bytes = 0;
    req.on('data', (c) => {
      bytes += c.length;
    });
    req.on('aborted', () => events.push('aborted'));
    req.on('error', (e) => events.push(`error ${e.code}`));
    req.on('end', () => events.push('end'));
    req.on('finish', () => events.push('finish'));
    let closed = false;
    req.on('close', () => {
      closed = true;
      events.push(`data ${bytes}`);
      events.push(`close ${req.rstCode}`);
      events.push(`wEnded ${req.writableEnded}`);
    });
    req.write(Buffer.alloc(50, 0x41)); // deliberately no req.end()
    await new Promise((resolve) => {
      const tick = setInterval(() => {
        if (closed) {
          clearInterval(tick); setTimeout(resolve, 30);
        }
      }, 5);
      setTimeout(() => {
        clearInterval(tick); resolve();
      }, 600);
    });
    sess.destroy();
    return events;
  } finally {
    for (const s of sockets) {
      s.destroy();
    }
    srv.close();
  }
}
(async () => {
  console.log('node  ', JSON.stringify(await run(http2)));
  console.log('h2lean', JSON.stringify(await run(h2lean)));
})();

// Wire probe for the closed-stream DATA branches. Three shapes, both arms,
// live servers, raw socket peer:
//   late     - the stream is fully closed and answered, DATA comes in its own
//              read (entries 13/14: silence on both stacks)
//   batch    - DATA(END_STREAM) and one more DATA are written back to back, so
//              the stream is fully closed inside one read and the extra DATA
//              lands in the same batch (the candidate divergence: h2lean's
//              _ended branch answers GOAWAY(STREAM_CLOSED), node is silent)
//   halfrem  - HEADERS without END_STREAM and DATA(END_STREAM) in one write,
//              server has not answered yet (parity: GOAWAY(STREAM_CLOSED) both)
//   node tools/probe-closed-sid-data.js
'use strict';
const net = require('node:net');
const f = require('../lib/frames');

const arms = [
  ['native', require('node:http2')],
  ['h2lean', require('../index')]
];

const BLOCK = Buffer.from([
  0x82, 0x84, 0x86, // :method GET, :path /, :scheme http from the static table
  0x01, 9, ...Buffer.from('localhost', 'latin1') // :authority, indexed name
]);

function frame(type, flags, sid, payload) {
  const head = Buffer.alloc(f.HEADER_LEN);
  f.writeHeader(head, 0, payload.length, type, flags, sid);
  return Buffer.concat([head, payload]);
}

const DATA_16K = Buffer.alloc(16384);

function runArm(kind, impl, shape) {
  return new Promise((resolve) => {
    const out = [];
    const srv = impl.createServer((req, res) => {
      if (shape === 'reset') {
        // keep the stream open until the peer resets it
        setTimeout(() => {
          res.writeHead(200, { 'x-a': '1' });
          res.end('body');
        }, 1000);
        return;
      }
      res.writeHead(200, { 'x-a': '1' });
      res.end('body');
    });
    srv.on('sessionError', (e) => out.push(`sessionError ${e.code} ${e.message}`));
    srv.listen(0, '127.0.0.1', () => {
      const emptySettings = Buffer.alloc(f.HEADER_LEN);
      f.writeHeader(emptySettings, 0, 0, f.SETTINGS, 0, 0);
      const sock = net.connect(srv.address().port, '127.0.0.1', () => {});
      let buf = Buffer.alloc(0);
      sock.on('connect', () => {
        if (shape === 'reset') {
          sock.write(Buffer.concat([f.PREFACE, emptySettings, frame(f.HEADERS, f.F_END_HEADERS, 1, BLOCK)]));
          setTimeout(() => {
            // client aborts the request mid-upload: RST_STREAM(CANCEL)
            const rst = Buffer.alloc(f.HEADER_LEN + 4);
            f.writeHeader(rst, 0, 4, f.RST_STREAM, 0, 1);
            rst.writeUInt32BE(8, f.HEADER_LEN);
            sock.write(rst);
          }, 200);
          setTimeout(() => {
            for (let i = 0; i < 4; i++) {
              sock.write(frame(f.DATA, 0, 1, DATA_16K));
            }
          }, 500);
          return;
        }
        if (shape === 'late') {
          sock.write(Buffer.concat([f.PREFACE, emptySettings, frame(f.HEADERS, f.F_END_HEADERS | f.F_END_STREAM, 1, BLOCK)]));
        } else if (shape === 'batch') {
          sock.write(Buffer.concat([
            f.PREFACE, emptySettings,
            frame(f.HEADERS, f.F_END_HEADERS, 1, BLOCK),
            frame(f.DATA, 0, 1, DATA_16K),
            frame(f.DATA, f.F_END_STREAM, 1, DATA_16K),
            frame(f.DATA, 0, 1, DATA_16K) // extra: the stream is fully closed
          ]));
        } else { // halfrem
          sock.write(Buffer.concat([
            f.PREFACE, emptySettings,
            frame(f.HEADERS, f.F_END_HEADERS, 1, BLOCK),
            frame(f.DATA, f.F_END_STREAM, 1, DATA_16K) // half-closed(remote), not answered
          ]));
        }
      });
      sock.on('data', (d) => {
        buf = Buffer.concat([buf, d]);
        for (;;) {
          if (buf.length < f.HEADER_LEN) {
            return;
          }
          const len = (buf[0] << 16) | (buf[1] << 8) | buf[2];
          if (buf.length < f.HEADER_LEN + len) {
            return;
          }
          const type = buf[3];
          const flags = buf[4];
          const sid = buf.readUInt32BE(5) & 0x7fffffff;
          const payload = buf.subarray(f.HEADER_LEN, f.HEADER_LEN + len);
          buf = buf.subarray(f.HEADER_LEN + len);
          let detail = '';
          if (type === f.HEADERS) {
            detail = ' answer-HEADERS';
          } else if (type === f.DATA) {
            detail = ` answer-DATA len=${len}`;
          } else if (type === f.RST_STREAM) {
            detail = ` code=${payload.readUInt32BE(0)}`;
          } else if (type === f.GOAWAY) {
            detail = ` lastStream=${payload.readUInt32BE(0)} code=${payload.readUInt32BE(4)}` +
              ` reason="${payload.subarray(8).toString('latin1')}"`;
          } else if (type === f.WINDOW_UPDATE) {
            detail = ` increment=${payload.readUInt32BE(0)}`;
          }
          out.push(`type=${type} flags=0x${flags.toString(16)} len=${len} sid=${sid}${detail}`);
        }
      });
      sock.on('error', (e) => {
        out.push(`socket error ${e.code}`);
        finish();
      });
      function finish() {
        sock.destroy();
        srv.close();
        resolve(out);
      }
      // late needs the round trip before its second write; batch/halfrem are one write
      if (shape === 'late') {
        setTimeout(() => {
          // four frames, enough to cross the half-window credit threshold
          for (let i = 0; i < 4; i++) {
            sock.write(frame(f.DATA, 0, 1, DATA_16K));
          }
          setTimeout(() => finish(), 2500);
        }, 400);
      }
      setTimeout(() => finish(), shape === 'reset' ? 5000 : 3500);
    });
  });
}

(async () => {
  for (const shape of ['late', 'batch', 'halfrem', 'reset']) {
    for (const [kind, impl] of arms) {
      const lines = await runArm(kind, impl, shape);
      console.log(`== ${shape} / ${kind}`);
      for (const line of lines) {
        console.log(kind, line);
      }
    }
  }
  process.exit(0);
})();

// Scratch probe (gitignored): detailed per-frame / per-event transcript for a node http2
// CLIENT receiving DATA on a stream whose response already carried END_STREAM but whose
// request the client never explicitly ended. Confirms whether node keeps the stream in
// its table (half-closed remote) or drops it before the DATA arrives.
'use strict';
const net = require('node:net');
const http2 = require('node:http2');
const T = { DATA:0, HEADERS:1, RST:3, SETTINGS:4, GOAWAY:7, WU:8 };
const STATUS200 = Buffer.from([0x08, 0x03, 0x32, 0x30, 0x30]);
function frame(type, flags, sid, payload) {
  const len = payload ? payload.length : 0;
  const h = Buffer.allocUnsafe(9);
  h.writeUIntBE(len, 0, 3); h[3] = type; h[4] = flags; h.writeUInt32BE(sid, 5);
  return payload ? Buffer.concat([h, payload]) : h;
}
const t0 = Date.now();
const ts = () => String(Date.now() - t0).padStart(5);
const NAME = { 0:'DATA', 1:'HEADERS', 3:'RST', 4:'SETTINGS', 7:'GOAWAY', 8:'WU' };
function dump(type, flags, sid, p) {
  let extra = '';
  if (type === T.WU) {
    extra = ` delta=${p.readUInt32BE(0)}`;
  }
  if (type === T.RST) {
    extra = ` code=${p.readUInt32BE(0)}`;
  }
  if (type === T.GOAWAY) {
    extra = ` last=${p.readUInt32BE(0)} code=${p.readUInt32BE(4)} debug="${p.subarray(8)}"`;
  }
  console.log(`${ts()} RECV ${NAME[type] || type} f=${flags} sid=${sid} len=${p.length}${extra}`);
}
const server = net.createServer((sock) => {
  let pending = Buffer.alloc(0), preface = false, responded = false, dataSent = false;
  sock.on('error', () => {});
  sock.write(frame(T.SETTINGS, 0, 0));
  sock.on('data', (d) => {
    pending = pending.length ? Buffer.concat([pending, d]) : d;
    if (!preface) {
      if (pending.length < 24) {
        return;
      } pending = pending.subarray(24); preface = true;
    }
    for (;;) {
      if (pending.length < 9) {
        return;
      }
      const len = pending.readUIntBE(0, 3);
      if (pending.length < 9 + len) {
        return;
      }
      const type = pending[3], flags = pending[4], sid = pending.readUInt32BE(5) & 0x7fffffff;
      const p = pending.subarray(9, 9 + len); pending = pending.subarray(9 + len);
      dump(type, flags, sid, p);
      if (type === T.SETTINGS && !(flags & 1)) {
        sock.write(frame(T.SETTINGS, 1, 0));
      }
      if (type === T.HEADERS && !responded) {
        responded = true;
        console.log(`${ts()} PEER  -> response HEADERS END_STREAM on sid=${sid}`);
        sock.write(frame(T.HEADERS, 5, sid, STATUS200));
      }
      if (type === T.WU && sid === 0 && !dataSent && responded) {
        // wait until client has credited something, then send MORE DATA on same sid
      }
    }
  });
  setTimeout(() => {
    if (!dataSent) {
      dataSent = true;
      console.log(`${ts()} PEER  -> DATA burst (5x16384) on sid=1 after client 'close'`);
      const b = Buffer.alloc(16384, 0x78);
      for (let i = 0; i < 5; i++) {
        sock.write(frame(T.DATA, 0, 1, b));
      }
    }
  }, 300);
  setTimeout(() => {
    console.log(`${ts()} DONE`); sock.destroy(); server.close();
  }, 1000);
});
server.listen(0, '127.0.0.1', () => {
  const port = server.address().port;
  const client = http2.connect(`http://127.0.0.1:${port}`);
  client.on('error', (e) => console.log(`${ts()} SESSION ERROR ${e.code}: ${e.message}`));
  const req = client.request({ ':path': '/' });
  // deliberately do NOT call req.end()
  req.on('response', () => console.log(`${ts()} EV response`));
  req.on('data', () => {});
  req.on('end', () => console.log(`${ts()} EV stream end`));
  req.on('close', () => console.log(`${ts()} EV stream close`));
  req.on('error', (e) => console.log(`${ts()} EV stream error ${e.code}`));
});

// Scratch probe: how big can the per-session shape cache (_shapes, MAX_SHAPES=128) get
// from peer-driven traffic alone? A raw peer sends 128 distinct HEADERS blocks, each
// padded with long literals spread over CONTINUATION frames, then the session reports
// the cache's retained bytes (block copies + decoded field strings) against maxSessionMemory.
'use strict';
const net = require('node:net');
const http2 = process.argv[2] === 'lean' ? require('../index.js') : require('node:http2');

const PREFACE = 'PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n';
const N_STREAMS = 128;
const VALUE = 'x'.repeat(30000); // per-request filler: block ~30 KiB + literal overhead

function frame(type, flags, sid, payload) {
  const h = Buffer.allocUnsafe(9);
  h.writeUIntBE(payload === null ? 0 : payload.length, 0, 3);
  h[3] = type; h[4] = flags; h.writeUInt32BE(sid, 5);
  return payload === null ? h : Buffer.concat([h, payload]);
}
function varint(len, firstMask) {
  // HPACK integer with a 7-bit prefix: values >= 127 continue with 0x7f, then len-127.
  if (len < 127) {
    return Buffer.from([firstMask | len]);
  }
  const bytes = [firstMask | 0x7f];
  let rest = len - 127;
  while (rest >= 128) {
    bytes.push(rest & 0x7f | 0x80); rest >>= 7;
  }
  bytes.push(rest);
  return Buffer.from(bytes);
}
function literal(name, value) {
  const n = Buffer.from(name), v = Buffer.from(value);
  return Buffer.concat([Buffer.from([0]), varint(n.length, 0),
    n, varint(v.length, 0), v]);
}

const stackName = process.argv[2] === 'lean' ? 'h2lean' : 'node';
const server = http2.createServer({ maxSessionMemory: 1 }); // floor: 1 decimal MB
let sessionRef = null;
server.on('session', (s) => {
  sessionRef = s;
});
server.on('stream', (stream) => {
  stream.resume(); stream.on('close', () => {});
});
server.on('sessionError', (e) => console.log(`sessionError ${e.code}: ${e.message}`));

server.listen(0, '127.0.0.1', () => {
  const port = server.address().port;
  const sock = net.connect(port, '127.0.0.1');
  let pending = Buffer.alloc(0); let settingsSeen = false; let goaway = null;
  sock.on('data', (d) => {
    pending = Buffer.concat([pending, d]);
    for (;;) {
      if (pending.length < 9) {
        return;
      }
      const len = pending.readUIntBE(0, 3);
      if (pending.length < 9 + len) {
        return;
      }
      const type = pending[3]; const flags = pending[4];
      const body = pending.subarray(9, 9 + len);
      pending = pending.subarray(9 + len);
      if (type === 4 && (flags & 1) === 0 && !settingsSeen) {
        settingsSeen = true;
        sock.write(frame(4, 1, 0, null)); // ACK the server's SETTINGS
        // 128 streams, each HEADERS(END_STREAM) with one distinct 30 KiB literal.
        for (let i = 1; i <= N_STREAMS * 2; i += 2) {
          const block = Buffer.concat([
            literal(':method', 'GET'), literal(':scheme', 'http'),
            literal(':path', `/${i}`),
            literal('x-filler', VALUE + i) // distinct per request
          ]);
          // max frame size default 16384: split into HEADERS + CONTINUATIONs.
          const first = block.subarray(0, 16000);
          sock.write(frame(1, 1, i, first)); // END_HEADERS set below via CONTINUATION
          for (let off = 16000; off < block.length; off += 16384) {
            const part = block.subarray(off, Math.min(off + 16384, block.length));
            const last = off + 16384 >= block.length;
            sock.write(frame(9, last ? 4 : 0, i, part));
          }
        }
      } else if (type === 7) {
        goaway = body.readUInt32BE(4);
        console.log(`GOAWAY code=${goaway} last=${body.readUInt32BE(0)}`);
      }
    }
  });
  sock.write(PREFACE + frame(4, 0, 0, null)); // client preface: magic string, then SETTINGS
  sock.on('error', (e) => console.log(`peer sock ${e.code}`));
  setTimeout(() => {
    try {
      const s = sessionRef;
      let blocks = 0; let fields = 0; let n = 0;
      if (s._shapes) {
        for (const e of s._shapes.values()) {
          n++; blocks += e.block.length;
          for (const f of e.flat) {
            fields += f.length;
          }
        }
      }
      console.log(`[${stackName}] shapesEntries=${n} blockCopyBytes=${blocks} fieldStringBytes=${fields}`
        + ` total=$((blocks + fields) / 1048576 | 0)MiB+${(blocks + fields) % 1048576}B`);
    } catch (e) {
      console.log(`introspect: ${e.message}`);
    }
    setTimeout(() => {
      sock.destroy(); server.close();
    }, 300);
  }, 2000);
});

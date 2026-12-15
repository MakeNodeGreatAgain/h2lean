// A peer's RST_STREAM in the same read batch as the answer cancels every frame the
// server had queued for that stream. Measured on v26.15.0 with one raw write carrying
// HEADERS(1) + 30 x 1 KiB DATA(1) + RST_STREAM(1, NO_ERROR) into an echo handler:
// node emitted no stream frames at all (only its connection WINDOW_UPDATE), while
// h2lean emitted HEADERS(1) plus all 30 KiB of echoed DATA. That is the amplification
// this pins: a peer can make the server echo its upload after walking away.
// A sibling stream in the same batch keeps its answer on both stacks.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const net = require('node:net');
const http2 = require('node:http2');
const h2lean = require('../index');
const f = require('../lib/frames');
const { listen, closeServer } = require('./diff-harness');

// :method GET, :path /, :scheme http, :authority localhost
const REQ = Buffer.from([0x82, 0x84, 0x86, 0x01, 9, ...Buffer.from('localhost', 'latin1')]);
const CHUNK = Buffer.alloc(1024, 0x71);
const FRAMES = 30; // stays below h2lean's 32 KiB mid-batch flush

function frame(type, flags, sid, payload) {
  const head = Buffer.alloc(f.HEADER_LEN);
  f.writeHeader(head, 0, payload.length, type, flags, sid);
  return Buffer.concat([head, payload]);
}

// Only the frames a client would see as an answer; session-level WINDOW_UPDATE is
// flow-control credit and is not part of this verdict.
function transcript(chunks) {
  const out = { 1: { headers: 0, data: 0 }, 3: { headers: 0, data: 0 } };
  let pending = Buffer.alloc(0);
  for (const chunk of chunks) {
    pending = Buffer.concat([pending, chunk]);
    while (pending.length >= f.HEADER_LEN) {
      const len = pending.readUIntBE(0, 3);
      if (pending.length < f.HEADER_LEN + len) {
        break;
      }
      const type = pending[3];
      const sid = pending.readUInt32BE(5) & 0x7fffffff;
      if (out[sid] !== undefined) {
        if (type === f.HEADERS) {
          out[sid].headers++;
        } else if (type === f.DATA) {
          out[sid].data += len;
        }
      }
      pending = pending.subarray(f.HEADER_LEN + len);
    }
  }
  return out;
}

// One write on a raw socket. `other` adds an unanswered stream 3 to the same batch.
async function drive(impl, other) {
  const server = impl.createServer();
  server.on('stream', (stream) => {
    stream.on('error', () => {});
    stream.pipe(stream);
  });
  const port = await listen(server);
  const chunks = [];
  let sock;
  try {
    await new Promise((resolve, reject) => {
      sock = net.connect({ host: '127.0.0.1', port });
      let settings = 0;
      let carry = Buffer.alloc(0);
      let sent = false;
      const timer = setTimeout(resolve, 250);
      sock.on('connect', () => sock.write(Buffer.concat([
        Buffer.from('PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n'),
        frame(f.SETTINGS, 0, 0, Buffer.alloc(0))
      ])));
      sock.on('error', (err) => {
        if (!sent) {
          clearTimeout(timer);
          reject(err);
        }
      });
      sock.on('data', (chunk) => {
        const b = Buffer.concat([carry, chunk]);
        let off = 0;
        while (off + f.HEADER_LEN <= b.length) {
          const len = b.readUIntBE(off, 3);
          if (off + f.HEADER_LEN + len > b.length) {
            break;
          }
          if (b[off + 3] === f.SETTINGS) {
            settings++;
          }
          off += f.HEADER_LEN + len;
        }
        carry = b.subarray(off);
        if (sent) {
          chunks.push(chunk);
        } else if (settings >= 2) {
          sent = true;
          const parts = [frame(f.HEADERS, f.F_END_HEADERS, 1, REQ)];
          for (let i = 0; i < FRAMES; i++) {
            parts.push(frame(f.DATA, 0, 1, CHUNK));
          }
          const rst = Buffer.alloc(4);
          rst.writeUInt32BE(0);
          parts.push(frame(f.RST_STREAM, 0, 1, rst));
          if (other) {
            parts.push(frame(f.HEADERS, f.F_END_HEADERS, 3, REQ));
            parts.push(frame(f.DATA, 0, 3, CHUNK));
          }
          sock.write(Buffer.concat(parts));
        }
      });
    });
    return transcript(chunks);
  } finally {
    if (sock) {
      sock.destroy();
    }
    await closeServer(server);
  }
}

test('a peer RST discards that stream\'s answer queued in the same read batch', async () => {
  const node = await drive(http2, false);
  const lean = await drive(h2lean, false);
  // node v26.15.0, measured through the raw peer above: no HEADERS and no DATA
  // for the reset stream. The old h2lean sent HEADERS + 30 KiB in this shape.
  assert.deepStrictEqual(node, { 1: { headers: 0, data: 0 }, 3: { headers: 0, data: 0 } });
  assert.deepStrictEqual(lean, node);
});

test('frames of another stream in the same batch still reach the peer', async () => {
  const node = await drive(http2, true);
  const lean = await drive(h2lean, true);
  assert.deepStrictEqual(lean, node);
  assert.strictEqual(node[1].headers, 0);
  assert.strictEqual(node[1].data, 0);
  assert.strictEqual(node[3].headers, 1);
  assert.strictEqual(node[3].data, CHUNK.length);
});

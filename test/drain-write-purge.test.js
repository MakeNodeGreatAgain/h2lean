// A handler that writes '' (the empty start) and then a body past the 64 KiB writable
// HWM, and writes again from its own 'drain' listener, drives the stream's deferred
// afterWrite pass twice in one chain: the same pass clears the empty-start bit and
// emits 'drain', so the drain-time write lands after that reset. The verdict is what
// a raw peer sees for the destroy that follows inside the drain listener: node keeps
// everything -- HEADERS, the 70000-byte body and the drain-time write as its own DATA
// -- and answers with RST(NO_ERROR); the destroy-side purge keeps no frame. Measured
// on v26.15.0's live server with tools/probe-zero-write.js (the
// write("")+write(70k)+drain-destroy case). The reset timing inside the pass must not
// change what a drain-time write submits or what the purge keeps; h2lean's own shape
// is pinned on every major, while the node arm and the differential equality only run
// from 26: the node verdict below 26 is unmeasured, and this is the same
// write-batch-race class the queued-HEADERS discard gate guards (test/node-version.js
// SAME_TURN_HEADERS_DISCARDED).
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const net = require('node:net');
const http2 = require('node:http2');
const h2lean = require('../index');
const f = require('../lib/frames');
const { listen, closeServer } = require('./diff-harness');
const { NODE_MAJOR } = require('./node-version');

// :method GET, :path /, :scheme http, :authority localhost
const REQ = Buffer.from([0x82, 0x84, 0x86, 0x01, 9, ...Buffer.from('localhost', 'latin1')]);
// A byte past the 64 KiB HWM, plus credit for the whole body and the drain-time write.
const BODY = Buffer.alloc(70000, 0x41);
const SENTINEL = Buffer.from('SENTINEL-BODY');
// The drain here needs more credit than the 64 KiB defaults grant: a stream window in
// SETTINGS and a connection-level WINDOW_UPDATE, both before the request. frames.js
// carries frame types, not SETTINGS ids: the id is the literal 0x4
// (SETTINGS_INITIAL_WINDOW_SIZE, RFC 9113 6.5.2).
const WINDOW_BUMP = (() => {
  const payload = Buffer.alloc(6);
  payload.writeUInt16BE(0x4, 0);
  payload.writeUInt32BE(131072, 2);
  const wu = Buffer.alloc(4);
  wu.writeUInt32BE(65537, 0);
  return Buffer.concat([
    frame(f.SETTINGS, 0, 0, payload),
    frame(f.WINDOW_UPDATE, 0, 0, wu)
  ]);
})();

function frame(type, flags, sid, payload) {
  const head = Buffer.alloc(f.HEADER_LEN);
  f.writeHeader(head, 0, payload.length, type, flags, sid);
  return Buffer.concat([head, payload]);
}

// What stream 1's answer looks like to the peer: HEADERS count, DATA bytes and the
// code of the stream's RST_STREAM. Session-level frames (SETTINGS and its ACK,
// connection WINDOW_UPDATE) are flow-control bookkeeping, not part of this verdict.
function transcript(chunks) {
  const out = { headers: 0, data: 0, rst: undefined };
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
      if (sid === 1) {
        if (type === f.HEADERS) {
          out.headers++;
        } else if (type === f.DATA) {
          out.data += len;
        } else if (type === f.RST_STREAM) {
          out.rst = pending.readUInt32BE(f.HEADER_LEN);
        }
      }
      pending = pending.subarray(f.HEADER_LEN + len);
    }
  }
  return out;
}

async function drive(impl) {
  const server = impl.createServer();
  server.on('stream', (stream) => {
    stream.on('error', () => {});
    stream.write('');
    stream.write(BODY);
    stream.once('drain', () => {
      stream.write(SENTINEL);
      stream.destroy();
    });
  });
  const port = await listen(server);
  const chunks = [];
  let sock;
  try {
    await new Promise((resolve, reject) => {
      sock = net.connect({ host: '127.0.0.1', port });
      let sent = false;
      let carry = Buffer.alloc(0);
      let settings = 0;
      const timer = setTimeout(resolve, 2000);
      sock.on('connect', () => {
        sock.write(Buffer.concat([f.PREFACE, frame(f.SETTINGS, 0, 0, Buffer.alloc(0))]));
      });
      sock.on('error', (err) => {
        if (!sent) {
          clearTimeout(timer);
          reject(err);
        }
      });
      sock.on('data', (chunk) => {
        chunks.push(chunk);
        const b = Buffer.concat([carry, chunk]);
        let off = 0;
        while (off + f.HEADER_LEN <= b.length) {
          const len = b.readUIntBE(off, 3);
          if (off + f.HEADER_LEN + len > b.length) {
            break;
          }
          if (b[off + 3] === f.SETTINGS) {
            settings++;
          } else if (sent && b[off + 3] === f.RST_STREAM &&
              (b.readUInt32BE(off + 5) & 0x7fffffff) === 1) {
            clearTimeout(timer);
            resolve();
          }
          off += f.HEADER_LEN + len;
        }
        carry = b.subarray(off);
        if (!sent && settings >= 2) {
          sent = true;
          sock.write(Buffer.concat([WINDOW_BUMP, frame(f.HEADERS, f.F_END_HEADERS, 1, REQ)]));
        }
      });
    });
  } finally {
    if (sock) {
      sock.destroy();
    }
    await closeServer(server);
  }
  return transcript(chunks);
}

test('a drain-time write after an empty start reaches the peer; the purge keeps nothing', async () => {
  const want = { headers: 1, data: BODY.length + SENTINEL.length, rst: 0 };
  const lean = await drive(h2lean);
  assert.deepStrictEqual(lean, want, `h2lean: ${JSON.stringify(lean)}`);
  if (NODE_MAJOR >= 26) {
    const node = await drive(http2);
    assert.deepStrictEqual(node, want, `node: ${JSON.stringify(node)}`);
  }
});

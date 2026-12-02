// Port of node's `test/parallel/test-http2-buffersize.js` at pinned SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a (CONTRIBUTING.md §1: the upstream file
// is a scenario source, node's measured value is the expectation).
//
// Upstream's block: two POST streams each write ten 30-byte buffers, and after every
// write `stream.bufferSize` must equal 30 times the number of writes, growing to 300.
// The server reads both streams and the countdown closes everything on their 'close'.
//
// Adaptations: `common.mustCall`/Countdown become a server-side close count plus a
// bounded deadline; `Buffer.allocUnsafe(30)` is `Buffer.alloc(30)`; the teardown waits
// for the server-side stream 'close' events before destroying the client (destroying
// as soon as the *client* stream closes races the body away on h2lean, measured:
// 0 bytes received versus 600 on node). Each arm uses its own client because the
// client stream's bufferSize getter is what is under test.
//
// Pinned from the running node v26.12.1 binary: bufferSize after successive 30-byte
// writes is 30, 60, ..., 300 on both streams, it is 0 at 'finish', and the server
// receives 600 bytes across the two streams. h2lean now counts the in-flight chunk
// in its write queue too (lib/client/Http2ClientStream.js's bufferSize getter), so
// the whole record is compared rather than only the shared facts.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

const STREAMS = 2;
const WRITES = 10;
const CHUNK = 30;

async function arm(lib) {
  const srv = lib.createServer();
  let received = 0;
  let closed = 0;
  let serverDone;
  const serverClosed = new Promise((r) => {
    serverDone = r;
  });
  srv.on('stream', (stream) => {
    stream.resume();
    stream.on('data', (chunk) => {
      received += chunk.length;
    });
    stream.on('error', () => {});
    stream.on('close', () => {
      if (++closed === STREAMS) {
        serverDone();
      }
    });
  });

  const port = await listen(srv);
  const client = lib.connect(`http://127.0.0.1:${port}`);
  client.on('error', () => {});
  const result = { sizes: [], finishSizes: [], errors: [] };
  let timer;
  try {
    for (let j = 0; j < STREAMS; j++) {
      const stream = client.request({ ':method': 'POST' });
      stream.on('data', () => {});
      stream.on('error', (err) => result.errors.push(err.code));
      const sizes = [];
      for (let i = 0; i < WRITES; i++) {
        stream.write(Buffer.alloc(CHUNK));
        sizes.push(stream.bufferSize);
      }
      result.sizes.push(sizes);
      stream.on('finish', () => result.finishSizes.push(stream.bufferSize));
      stream.end();
      stream.close();
    }
    await Promise.race([
      serverClosed,
      new Promise((r) => {
        timer = setTimeout(r, 5000);
      })
    ]);
  } finally {
    clearTimeout(timer);
    client.destroy();
    await closeServer(srv);
  }
  result.received = received;
  return result;
}

test('upstream: bufferSize grows with each queued 30-byte write', async () => {
  const native = await arm(http2);
  const ours = await arm(h2lean);

  // Read off the running node v26.12.1 binary.
  const growth = Array.from({ length: WRITES }, (_, i) => CHUNK * (i + 1));
  assert.deepStrictEqual(native, {
    sizes: [growth, growth],
    finishSizes: [0, 0],
    errors: [],
    received: STREAMS * WRITES * CHUNK
  });

  // The whole record now agrees: each write is counted immediately, the writes
  // reach the server, are consumed, and the queue is empty at 'finish'.
  assert.deepStrictEqual(ours, native);
});

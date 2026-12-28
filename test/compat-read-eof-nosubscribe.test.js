// _read() skips the 'data' subscription once the stream has seen EOF with an
// empty buffer: no 'data' can ever fire there, and the owed end rides the
// queued dispatch, not a listener. Measured on a GET: at handler time the
// stream is ended:true with length 0, so the attach was dead weight on every
// read (bench/micro/micro-p7-compat.js, data arms: 88 -> 1.8 ns per _read). Ended WITH
// queued chunks keeps the attach -- the listener is what drains them
// (test/upstream/createwritereq.test.js pins that shape).
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const h2lean = require('../index');
const { listen, closeServer } = require('./diff-harness');

test('a GET read to end leaves no dead data subscription behind', async () => {
  let seen;
  const server = h2lean.createServer(async (req, res) => {
    const st = req.stream;
    // First read lands after EOF: ended with an empty buffer.
    assert.strictEqual(st._readableState.ended, true);
    assert.strictEqual(st._readableState.length, 0);
    let chunks = 0;
    for await (const chunk of req) {
      chunks++;
      assert.ok(Buffer.isBuffer(chunk));
    }
    assert.strictEqual(chunks, 0);
    assert.strictEqual(req.readableEnded, true);
    seen = {
      after: st.listenerCount('data'),
      complete: req.complete
    };
    res.end();
  });
  const port = await listen(server);
  const client = h2lean.connect(`http://127.0.0.1:${port}`);
  await new Promise((resolve, reject) => {
    const req = client.request({ ':path': '/' });
    req.on('close', resolve);
    req.on('error', reject);
    req.resume();
  });
  client.close();
  await closeServer(server);
  assert.deepStrictEqual(seen, { after: 0, complete: true });
});

test('a request with queued chunks keeps its data subscription', async () => {
  let seen;
  const server = h2lean.createServer(async (req, res) => {
    let bytes = 0;
    for await (const chunk of req) {
      bytes += chunk.length;
    }
    seen = {
      bytes,
      // The body flowed through the subscription: first read attached it while
      // chunks were outstanding, and nothing unattaches it.
      after: req.stream.listenerCount('data')
    };
    res.end();
  });
  const port = await listen(server);
  const client = h2lean.connect(`http://127.0.0.1:${port}`);
  await new Promise((resolve, reject) => {
    const req = client.request({ ':path': '/', ':method': 'POST' });
    req.end(Buffer.alloc(64, 0x61));
    req.on('close', resolve);
    req.on('error', reject);
    req.resume();
  });
  client.close();
  await closeServer(server);
  assert.deepStrictEqual(seen, { bytes: 64, after: 1 });
});

// Port of node's `test/parallel/test-http2-bidirectional-write-deadlock.js` at pinned
// SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a (CONTRIBUTING.md §1: the upstream
// file is a scenario source, node's measured value is the expectation).
//
// Upstream's regression: an Http2Session used to stop reading while a socket write
// was in flight, so two peers writing at once could deadlock with no error and no
// timeout. The test replaces one half of that cycle with a Duplex socket over a real
// loopback connection that forwards writes but retains their callbacks; only after
// the client write is stalled does the server send its response body. A session that
// stops reading while writing never sees the body.
//
// Adaptations: `common.mustCall` chain becomes a plain event transcript resolved by a
// promise with a bounded deadline; `common.localhostIPv4` is 127.0.0.1; the server is
// started through `listen()` and released through `closeServer()`; the held callbacks
// are always released in teardown, including on timeout, so no ref'd socket or pending
// write keeps the file alive. Each arm uses its own client, because the stalled-write
// read path of the client is what is under test.
//
// Pinned from the running node v26.12.1 binary: the events are 'srv-stream',
// 'response', 'end'; the received body is exactly 'the response body'; and exactly
// one socket write callback is held at the moment the body arrives. node 20.20.2 and
// 22.23.5 still have the deadlock this upstream test guards against (measured 3/3 HANG
// on each), but 22.24.0 reads the body (5/5), so only node below 22.24 is pinned to the
// hang (test/node-version.js STALLED_WRITE_READS); the old node verdict is recorded
// separately there.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const net = require('node:net');
const { Duplex } = require('node:stream');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');
const { STALLED_WRITE_READS } = require('../node-version');

const BODY = 'the response body';

async function arm(lib) {
  const heldCallbacks = [];
  const result = { events: [], received: '', held: 0 };
  let stallWrites = false;
  let serverStream;
  let client;
  let resolveDone;
  const done = new Promise((r) => {
    resolveDone = r;
  });
  const timer = setTimeout(() => {
    result.events.push('HANG');
    resolveDone();
  }, 6000);

  // Forwards bytes to a real connection but can leave a write's completion callback
  // pending, modelling a transport blocked because the peer is not reading.
  class StalledClientSocket extends Duplex {
    constructor(port) {
      super();
      this.inner = net.connect(port, '127.0.0.1');
      this.inner.on('data', (chunk) => this.push(chunk));
      this.inner.on('end', () => this.push(null));
      this.inner.on('error', () => {});
    }

    _read() {}

    _write(chunk, encoding, callback) {
      this.inner.write(chunk, encoding);
      if (stallWrites) {
        heldCallbacks.push(callback);
        // The callback is already held, so the native write is still in progress
        // when the server body is scheduled on the next turn.
        setImmediate(() => {
          if (serverStream) {
            serverStream.end(BODY);
          }
        });
        return;
      }
      callback();
    }

    _final(callback) {
      this.inner.end(callback);
    }

    _destroy(err, callback) {
      this.inner.destroy();
      callback(err);
    }
  }

  const srv = lib.createServer();
  srv.on('error', () => {});
  srv.on('stream', (stream) => {
    result.events.push('srv-stream');
    stream.respond();
    serverStream = stream;
    stream.on('error', () => {});
  });

  try {
    const port = await listen(srv);
    client = lib.connect(`http://127.0.0.1:${port}`, {
      createConnection: () => new StalledClientSocket(port)
    });
    client.on('error', () => {});
    const req = client.request({ ':method': 'POST' });
    req.on('response', () => {
      result.events.push('response');
      stallWrites = true;
      req.write(Buffer.alloc(256));
    });
    req.on('data', (chunk) => {
      result.received += chunk.toString();
    });
    req.on('error', () => {});
    req.on('end', () => {
      result.events.push('end');
      result.held = heldCallbacks.length;
      clearTimeout(timer);
      resolveDone();
    });
    await done;
  } finally {
    clearTimeout(timer);
    stallWrites = false;
    for (const callback of heldCallbacks) {
      callback();
    }
    if (client) {
      client.destroy();
    }
    await closeServer(srv);
  }
  return result;
}

test('upstream: a stalled client write does not stop the session reading', async () => {
  const native = await arm(http2);
  const ours = await arm(h2lean);
  // Read off the running node v26.12.1 binary. h2lean follows this verdict on every
  // major; only node's side moves at the gate below.
  const expected = {
    events: ['srv-stream', 'response', 'end'],
    received: BODY,
    held: 1
  };
  assert.deepStrictEqual(ours, expected);
  if (STALLED_WRITE_READS) {
    assert.deepStrictEqual(native, expected);
  } else {
    // node 20.20.2 and 22.23.5 still have the deadlock the upstream test is about:
    // 3/3 rounds on each binary ended with HANG and no body. Pin the verdict, not
    // the exact teardown order after it.
    assert.ok(native.events.includes('HANG'),
      `node ${process.versions.node}: the stalled write still deadlocks`);
    assert.strictEqual(native.received, '');
  }

  // The read-while-write property is real only if a write really was held.
  assert.ok(native.held > 0);
  assert.ok(ours.held > 0);
});

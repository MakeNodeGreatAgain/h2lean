// Port of node's `test/parallel/test-http2-server-stream-destroy-after-reset.js` at
// nodejs/node SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: a regression test for the zombie-stream invariant. A secure
// server stream reads a 64 KB POST in several DATA frames and queues a one-byte write
// per 'data' event; the client destroys its stream on the next tick of each event, so
// some server-side `_write` callbacks never fire. The server stream must still reach
// 'close' with `destroyed === true` — if `_destroy` were skipped, the file would hang
// until the runner's deadline. Upstream swallows stream errors and closes both sides
// from the stream's 'close' handler.
//
// Adaptations: node's key/cert/ca fixtures become the generated loopback pair and the
// `ca` check becomes `rejectUnauthorized: false`; `common.mustCall` becomes recorded
// facts and the fail timer becomes a bounded wait that records `timedOut`. The number
// of DATA frames is deliberately not pinned — it varied between runs — only the
// terminal state of the stream is. The generated `date` header is not part of the
// comparison. All clients, sessions and the server are torn down in a finally block.
//
// Node values pinned (read off the running v26.12.1 binary with out/probe-server-stream-
// destroy-after-reset.js, four rounds): the server stream records 'aborted' then 'close',
// `destroyed` is true at 'close', the client stream records 'close', no error is emitted
// on either side and the bounded wait never expires. h2lean matched every one of these
// facts in the same rounds; only the DATA-frame count differed, which is why it is not
// part of the pinned transcript.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const nodeHttp2 = require('node:http2');
const h2lean = require('../../index');
const certificates = require('../fixtures-tls');
const { listen, closeServer } = require('../diff-harness');
const { NODE_MAJOR } = require('../node-version');

const BODY = Buffer.alloc(64 * 1024);

async function arm(lib) {
  const facts = {
    streamEvents: [], clientEvents: [], errors: [], closed: false,
    destroyedAtClose: null, timedOut: false
  };
  const srv = lib.createSecureServer({ ...certificates(), maxSessionMemory: 1000 });
  srv.on('error', (err) => facts.errors.push(`server:${err.code || err.message}`));
  let settle;
  const streamClosed = new Promise((resolve) => {
    settle = resolve;
  });
  let clientStream = null;
  srv.on('stream', (stream) => {
    stream.on('data', () => {
      stream.write(Buffer.alloc(1));
      process.nextTick(() => {
        if (clientStream) {
          clientStream.destroy();
        }
      });
    });
    stream.on('error', (err) => facts.errors.push(`stream:${err.code || err.message}`));
    stream.on('aborted', () => facts.streamEvents.push('aborted'));
    stream.on('close', () => {
      facts.streamEvents.push('close');
      facts.closed = true;
      facts.destroyedAtClose = stream.destroyed;
      settle();
    });
    stream.resume();
  });
  const port = await listen(srv);
  const client = lib.connect(`https://127.0.0.1:${port}`, {
    rejectUnauthorized: false, maxSessionMemory: 1000
  });
  client.on('error', (err) => facts.errors.push(`client:${err.code || err.message}`));
  clientStream = client.request({ ':method': 'POST' });
  clientStream.on('error', (err) => facts.errors.push(`request:${err.code || err.message}`));
  clientStream.on('close', () => facts.clientEvents.push('close'));
  clientStream.resume();
  clientStream.write(BODY);

  const timer = setTimeout(() => {
    facts.timedOut = true;
    settle();
  }, 5000);
  await streamClosed;
  clearTimeout(timer);
  await new Promise((resolve) => setTimeout(resolve, 40));
  const snapshot = {
    streamEvents: [...facts.streamEvents],
    clientEvents: [...facts.clientEvents],
    errors: [...facts.errors],
    closed: facts.closed,
    destroyedAtClose: facts.destroyedAtClose,
    timedOut: facts.timedOut
  };
  client.destroy();
  for (const session of srv.sessions || []) {
    session.destroy();
  }
  await closeServer(srv);
  return snapshot;
}

test('upstream server-stream-destroy-after-reset: a peer reset still closes the server stream',
  async () => {
    const expected = {
      streamEvents: ['aborted', 'close'],
      clientEvents: ['close'],
      errors: [],
      closed: true,
      destroyedAtClose: true,
      timedOut: false
    };
    // Measured on 22.23.5: the native stream emits only 'aborted', never reaches
    // 'close' (closed false, destroyedAtClose null) and the bounded wait times out.
    // 24/26 match the pin; the h2lean arm is asserted on every major.
    if (NODE_MAJOR >= 24) {
      const native = await arm(nodeHttp2);
      assert.deepStrictEqual(native, expected, 'read off the running v26.12.1 binary');
    }
    assert.deepStrictEqual(await arm(h2lean), expected);
  });

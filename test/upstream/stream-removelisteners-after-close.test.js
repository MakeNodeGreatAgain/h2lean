// Port of node's `test/parallel/test-http2-stream-removelisteners-after-close.js`
// at nodejs/node SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: a regression test for listeners on an HTTP/2 stream after
// the session is destroyed. A client request installs an 'error' listener and a
// mustNotCall 'priority' listener, destroys the client, and from 'close'
// removes every listener, adds a new 'priority' listener and closes the server.
// Adding and removing listeners must stay harmless and the new 'priority'
// listener must never be called.
//
// Adaptations: `common`, `common.mustCall`, `common.mustNotCall` and `hasCrypto`
// are replaced by recorded facts and a bounded post-close observation window;
// `localhost` becomes a loopback port and no certificate fixture is needed for
// h2c. The same script runs on both stacks. It records the error and close
// events, the listener count after removeAllListeners(), and whether the new
// 'priority' listener fired during a short wait. The wait is bounded, sessions
// and streams have error sinks, and the client is destroyed and the server
// closed in a finally block. No headers are compared, so the generated `date`
// header is irrelevant.
//
// Node values pinned (read off the running v26.12.1 binary with
// out/probe-port-streamapi.js): the request errors with
// ERR_HTTP2_STREAM_CANCEL, then closes; after removeAllListeners() the
// 'priority' listener count is 1 and that listener is not called during the
// observation window. h2lean reports the same three facts in five of five
// rounds.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

async function arm(impl) {
  const facts = { events: [], errors: [] };
  let finish;
  const done = new Promise((resolve) => {
    const timer = setTimeout(() => {
      facts.events.push('HANG');
      resolve();
    }, 2500);
    finish = () => {
      clearTimeout(timer);
      resolve();
    };
  });
  const server = impl.createServer((req, res) => {
    res.on('error', () => {});
    res.end('Hi!\n');
  });
  server.on('error', (err) => facts.errors.push(`server:${err.code || err.message}`));
  server.on('stream', (stream) => {
    stream.on('error', () => {});
  });
  let client;
  try {
    const port = await listen(server);
    client = impl.connect(`http://127.0.0.1:${port}`);
    client.on('error', (err) => facts.errors.push(`client:${err.code || err.message}`));
    const req = client.request({ ':path': '/' });
    req.resume();
    req.on('data', (chunk) => facts.events.push(`data:${chunk.length}`));
    req.on('error', (err) => facts.events.push(`reqError:${err.code || err.message}`));
    req.on('close', () => {
      facts.events.push('reqClose');
      req.removeAllListeners();
      req.on('priority', () => facts.events.push('LATE_PRIORITY'));
      facts.priorityListenersAfterRemoval = req.listenerCount('priority');
      setTimeout(() => {
        facts.latePriority = facts.events.includes('LATE_PRIORITY');
        finish();
      }, 50);
    });
    client.destroy();
    await done;
  } finally {
    if (client) {
      client.destroy();
    }
    await closeServer(server);
  }
  return facts;
}

test('upstream removeListeners: adding listeners after close is harmless', async () => {
  const native = await arm(http2);
  const ours = await arm(h2lean);
  const expected = {
    events: ['reqError:ERR_HTTP2_STREAM_CANCEL', 'reqClose'],
    errors: [],
    priorityListenersAfterRemoval: 1,
    latePriority: false
  };
  assert.deepStrictEqual(native, expected,
    'the cancellation, close and listener count were read off the running node binary');
  assert.deepStrictEqual(ours, expected);
});

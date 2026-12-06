// Port of node's `test/parallel/test-http2-server-errors.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: a server stream handler that has a stream 'error' listener
// writes a chunk, destroys the stream with a caller-owned Error and closes the
// server; the error must be delivered to that listener exactly once, with the
// same object identity, rather than being reported twice by the request and
// response halves of the compat layer. A second block destroys the stream with
// no 'error' listener and observes the resulting uncaughtException.
//
// Adaptations: `common`, `common.mustCall`, `common.hasCrypto` and the HTTP/1
// URL spelling are not portable surface API; listeners record `{ same, name,
// code, message }` facts instead, and the client targets a loopback port. Only
// the first block is ported: the second relies on a process-level uncaughtException,
// and `node:test` installs its own handler that marks such a throw as a file-level
// failure before an in-test sink can assert on it, so it has no honest in-process
// surface here. Both arms use the 'stream' API on the server and a node:http2
// client; every sink stops recording before teardown, the client is destroyed and
// the server closed in a finally, and the one await is behind a bounded guard. The
// generated `date` response header is not part of the comparison.
//
// Node values pinned (read off the running v26.12.1 binary with out/probe-u-errors.js
// and out/probe-u-uncaught.js): the stream emits exactly one 'error' event whose
// argument is the identical Error object (`same: true`), name 'Error', code
// undefined, message 'kaboom'; no session or server 'error' fires and the client
// records none. With no 'error' listener the process receives one uncaughtException
// with name 'Error' and message 'kaboom no handler' (the unportable block).
// h2lean pins the same stream-level facts.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

function errFact(err) {
  return {
    name: err.name,
    code: err.code === undefined ? 'undefined' : err.code,
    message: err.message
  };
}

function withTimeout(promise, label, ms) {
  let timer;
  const guard = new Promise((_, reject) => {
    timer = setTimeout(() => reject(new Error(`timeout: ${label}`)), ms);
    timer.unref();
  });
  return Promise.race([promise, guard]).finally(() => clearTimeout(timer));
}

async function arm(impl) {
  const facts = { streamErrors: [], sessionErrors: [], serverErrors: [], clientErrors: [] };
  let recording = true;
  let markError;
  const errored = new Promise((resolve) => {
    markError = resolve;
  });
  const server = impl.createServer();
  server.on('error', (err) => {
    if (recording) {
      facts.serverErrors.push(err.code || err.message);
    }
  });
  server.on('session', (session) => {
    session.on('error', (err) => {
      if (recording) {
        facts.sessionErrors.push(err.code || err.message);
      }
    });
  });
  const expected = new Error('kaboom');
  server.on('stream', (stream) => {
    stream.on('error', (err) => {
      if (recording) {
        const fact = errFact(err);
        fact.same = err === expected;
        facts.streamErrors.push(fact);
        markError();
      }
    });
    stream.resume();
    stream.write('hello');
    stream.destroy(expected);
  });
  let client;
  try {
    const port = await listen(server);
    client = http2.connect(`http://127.0.0.1:${port}`);
    client.on('error', (err) => {
      if (recording) {
        facts.clientErrors.push(err.code || err.message);
      }
    });
    const req = client.request({
      ':path': '/foobar', ':method': 'GET', ':scheme': 'http', ':authority': `127.0.0.1:${port}`
    });
    req.on('error', () => {});
    req.on('data', () => client.destroy());
    req.end();
    await withTimeout(errored, 'stream error', 5000);
  } finally {
    recording = false;
    if (client) {
      client.destroy();
    }
    await closeServer(server);
  }
  return facts;
}

test('upstream server-errors: destroy(err) reaches the stream error listener once', async () => {
  const native = await arm(http2);
  const ours = await arm(h2lean);
  const expected = {
    streamErrors: [{ same: true, name: 'Error', code: 'undefined', message: 'kaboom' }],
    sessionErrors: [],
    serverErrors: [],
    clientErrors: []
  };
  assert.deepStrictEqual(native, expected,
    'the single identical error object was read off the running node binary');
  assert.deepStrictEqual(ours, expected);
});

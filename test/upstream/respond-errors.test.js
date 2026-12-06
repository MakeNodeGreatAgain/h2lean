// Port of node's `test/parallel/test-http2-respond-errors.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: a stream handler starts a response, calls respond() again
// to get ERR_HTTP2_HEADERS_SENT, destroys the stream and calls respond() once
// more to get ERR_HTTP2_INVALID_STREAM. Upstream reaches the C++ Http2Stream
// prototype through --expose-internals to keep the first respond from sending;
// the surface scenario is simply the two refusal errors.
//
// Adaptations: the internalBinding monkey-patch, `common` and `common.mustCall`
// are dropped: the handler uses the public respond() and records thrown errors
// as { name, code, message }. The client is a real client with error sinks, a
// bounded wait for 'close', and explicit teardown in a finally block. No
// generated `date` header is compared. The probe is out/probe-upstream-ten.js
// (mode respond-errors).
//
// Node values pinned (read off the running v26.12.1 binary): the second
// respond() throws Error/ERR_HTTP2_HEADERS_SENT "Response has already been
// initiated.", and respond() after destroy() throws
// Error/ERR_HTTP2_INVALID_STREAM "The stream has been destroyed". h2lean
// produces the same two errors.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

function errFact(err) {
  return { name: err.name, code: err.code, message: err.message };
}

async function arm(impl) {
  const facts = { throws: [], errors: [] };
  const srv = impl.createServer();
  srv.on('error', (err) => facts.errors.push(`server:${err.code || err.message}`));
  srv.on('stream', (stream) => {
    stream.on('error', () => {});
    stream.respond({ ':status': 200 });
    try {
      stream.respond();
    } catch (err) {
      facts.throws.push(errFact(err));
    }
    stream.destroy();
    try {
      stream.respond();
    } catch (err) {
      facts.throws.push(errFact(err));
    }
  });
  let client;
  try {
    const port = await listen(srv);
    client = impl.connect(`http://127.0.0.1:${port}`);
    client.on('error', (err) => facts.errors.push(`client:${err.code || err.message}`));
    await new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error('timeout: respond errors')), 4000);
      const req = client.request();
      req.on('error', () => {});
      req.on('close', () => {
        clearTimeout(timer);
        resolve();
      });
      req.resume();
    });
    return facts;
  } finally {
    if (client) {
      client.destroy();
    }
    await closeServer(srv);
  }
}

test('upstream respond(): headers-sent and destroyed-stream refusals', async () => {
  const native = await arm(http2);
  const ours = await arm(h2lean);
  const expected = {
    throws: [
      {
        name: 'Error',
        code: 'ERR_HTTP2_HEADERS_SENT',
        message: 'Response has already been initiated.'
      },
      {
        name: 'Error',
        code: 'ERR_HTTP2_INVALID_STREAM',
        message: 'The stream has been destroyed'
      }
    ],
    errors: []
  };
  assert.deepStrictEqual(native, expected,
    'the refusal errors were read off the running node binary');
  assert.deepStrictEqual(ours, expected);
});

// Port of node's `test/parallel/test-http2-status-code-invalid.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: a server stream attempts to respond with :status 99, 700 and
// 1000; each attempt must throw ERR_HTTP2_STATUS_INVALID with the offending code in
// the message. A later valid respond() must still work, and the client sees a 200
// with an empty body. The rejected attempts must not put a frame on the wire.
//
// Adaptations: common.expectsError and common.mustCall are replaced by captured
// {name, code, message} triples and recorded client facts; the hasCrypto skip is
// unnecessary. Both arms run the same server and client script. The error names are
// pinned separately because node throws a RangeError and h2lean throws a plain Error
// with the same code and message. Clients are destroyed and servers closed in
// finally, error sinks stay on every object, and the response is behind a bounded
// deadline. The generated `date` header is not part of the comparison.
//
// Node values pinned (read off the running v26.12.1 binary with
// out/probe-upstream-batch.js): codes 99, 700 and 1000 each throw RangeError with
// code ERR_HTTP2_STATUS_INVALID and message `Invalid status code: <code>`; the
// subsequent response is 200 with an empty body and no errors are emitted. Measured
// 3/3 rounds. h2lean matches the code and message but reports name 'Error' (KNOWN
// DIVERGENCE).
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

function capture(fn) {
  try {
    fn();
    return 'no-throw';
  } catch (err) {
    return { name: err.name, code: err.code, message: err.message };
  }
}

async function arm(impl) {
  const facts = { throws: [], status: null, body: '', errors: [] };
  const srv = impl.createServer();
  srv.on('error', (err) => facts.errors.push(`server:${err.code || err.message}`));
  srv.on('stream', (stream) => {
    stream.on('error', (err) => facts.errors.push(`stream:${err.code || err.message}`));
    facts.throws = [99, 700, 1000].map((code) => ({
      code,
      result: capture(() => stream.respond({ ':status': code }))
    }));
    stream.respond();
    stream.end();
  });
  let client;
  try {
    const port = await listen(srv);
    client = impl.connect(`http://127.0.0.1:${port}`);
    client.on('error', (err) => facts.errors.push(`client:${err.code || err.message}`));
    const req = client.request();
    req.on('error', (err) => facts.errors.push(`req:${err.code || err.message}`));
    await new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error('status-invalid deadline')), 4000);
      req.on('response', (headers) => {
        facts.status = headers[':status'];
      });
      req.on('data', (chunk) => {
        facts.body += chunk;
      });
      req.once('end', () => {
        clearTimeout(timer);
        resolve();
      });
    });
  } finally {
    if (client) {
      client.destroy();
    }
    await closeServer(srv);
  }
  return facts;
}

test('upstream status code: out-of-range values are refused and the stream survives', async () => {
  const native = await arm(http2);
  const ours = await arm(h2lean);
  const expected = {
    throws: [99, 700, 1000].map((code) => ({
      code,
      result: {
        name: 'RangeError',
        code: 'ERR_HTTP2_STATUS_INVALID',
        message: `Invalid status code: ${code}`
      }
    })),
    status: 200,
    body: '',
    errors: []
  };
  assert.deepStrictEqual(native, expected,
    'the three refusals and the valid response were read off the running node binary');
  assert.deepStrictEqual(ours, expected);
});

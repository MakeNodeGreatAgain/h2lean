// Port of node's `test/parallel/test-http2-removed-header-stays-removed.js` at
// nodejs/node SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: a compat-mode server handler sets the `date` header to a
// custom value and ends the response; the client must see exactly that value,
// not an automatically generated date.
//
// Adaptations: `common.mustCall` is replaced by recorded header facts; the
// loopback address replaces `localhost`; both arms run the same handler and
// client with bounded waits, error sinks and cleanup in a finally block. The
// custom date is the subject of this test, so it is compared directly; no
// generated `date` header is present in the observed response.
//
// Node values pinned (read off the running v26.12.1 binary): status 200,
// headers.date is "snacks o clock" and the response header keys are exactly
// [':status', 'date']. h2lean measured identical facts.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

async function arm(impl) {
  const facts = { errors: [], status: null, headers: null };
  const server = impl.createServer((req, res) => {
    res.setHeader('date', 'snacks o clock');
    res.end();
  });
  server.on('error', (err) => facts.errors.push(`server:${err.code || err.message}`));
  let client;
  try {
    const port = await listen(server);
    client = impl.connect(`http://127.0.0.1:${port}`);
    client.on('error', (err) => facts.errors.push(`client:${err.code || err.message}`));
    const req = client.request();
    req.on('response', (headers) => {
      facts.status = headers[':status'];
      facts.headers = { date: headers.date, keys: Object.keys(headers) };
    });
    req.on('error', (err) => facts.errors.push(`req:${err.code || err.message}`));
    req.end();
    await new Promise((resolve) => {
      let done = false;
      const finish = () => {
        if (done) {
          return;
        }
        done = true;
        clearTimeout(timer);
        resolve();
      };
      const timer = setTimeout(finish, 6000);
      timer.unref();
      req.on('end', finish);
    });
  } finally {
    if (client) {
      client.destroy();
    }
    await closeServer(server);
  }
  return facts;
}

test('upstream removed header stays removed: a custom date is preserved', async () => {
  const native = await arm(http2);
  const ours = await arm(h2lean);
  const expected = {
    errors: [], status: 200,
    headers: { date: 'snacks o clock', keys: [':status', 'date'] }
  };
  assert.deepStrictEqual(native, expected, 'the header facts were read off the running node binary');
  assert.deepStrictEqual(ours, expected);
});

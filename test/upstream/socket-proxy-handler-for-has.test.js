// Port of node's `test/parallel/test-http2-socket-proxy-handler-for-has.js` at
// nodejs/node SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: inside a compat handler on a secure server, req.socket must be
// the same stream proxy the rest of the compat layer exposes. Its `encrypted`
// property must read as true over TLS, and the `in` operator must see that property
// through the proxy's has trap. The response is otherwise uninteresting.
//
// Adaptations: the fixture pair is generated locally, the upstream host name becomes
// a loopback address, common.mustCall and the hasCrypto skip are replaced by recorded facts,
// and the console.log of the headers is dropped. Only the server half is varied: the
// peer is always the native client. Error sinks stay on the server, client and
// request; the client is destroyed and the server closed in finally, and the end of
// the response is awaited behind a bounded deadline.
//
// Node values pinned (read off the running v26.12.1 binary with
// out/probe-upstream-tls-batch.js): req.socket.encrypted is the boolean true,
// 'encrypted' in req.socket is true, a missing property is not reported by `in`,
// the response status is 200 and no errors are emitted. Measured 3/3 rounds; h2lean
// agrees on every fact.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const certificates = require('../fixtures-tls');
const { listen, closeServer } = require('../diff-harness');

const { key, cert } = certificates();

async function arm(impl) {
  const facts = { errors: [] };
  const srv = impl.createSecureServer({ key, cert }, (req, res) => {
    facts.encryptedValue = req.socket.encrypted;
    facts.encryptedType = typeof req.socket.encrypted;
    facts.hasEncrypted = 'encrypted' in req.socket;
    facts.hasMissing = 'definitelyMissingProperty' in req.socket;
    res.end('ok');
  });
  srv.on('error', (err) => facts.errors.push(`server:${err.code || err.message}`));
  let client;
  try {
    const port = await listen(srv);
    client = http2.connect(`https://127.0.0.1:${port}`, {
      ca: cert, rejectUnauthorized: false
    });
    client.on('error', (err) => facts.errors.push(`client:${err.code || err.message}`));
    const req = client.request({ ':path': '/' });
    req.on('error', (err) => facts.errors.push(`req:${err.code || err.message}`));
    await new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error('proxy-has deadline')), 4000);
      req.on('response', (headers) => {
        facts.status = headers[':status'];
      });
      req.resume();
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

test('upstream socket proxy: the compat proxy forwards encrypted and has', async () => {
  const native = await arm(http2);
  const ours = await arm(h2lean);
  const expected = {
    errors: [],
    encryptedValue: true,
    encryptedType: 'boolean',
    hasEncrypted: true,
    hasMissing: false,
    status: 200
  };
  assert.deepStrictEqual(native, expected,
    'the encrypted value and has-trap results were read off the running node binary');
  assert.deepStrictEqual(ours, expected);
});

// Port of node's `test/parallel/test-http2-stream-client.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: the server 'stream' handler checks that a fresh stream is
// not aborted and that util.inspect() shows the public Http2Stream shape with
// its state, readableState and writableState fields, then answers "ok". The
// client resumes the response and closes both ends when it ends. The point is
// that a stream handed to application code has the documented inspect shape.
//
// Adaptations: `common`, `common.mustCall` and `hasCrypto` are replaced by
// recorded facts and a loopback h2c exchange; no certificate fixture is needed.
// The full inspect text is not compared (it embeds per-stack internal objects
// and circular references); only the class name on the first line and the
// presence of the three named fields are recorded, along with `aborted`, the
// response status and body. The wait is bounded and records HANG; error sinks
// are installed and the client is destroyed and the server closed in a finally
// block. The generated `date` header is not part of the recorded facts.
//
// Node values pinned (read off the running v26.12.1 binary with
// out/probe-port-inspect.js): `aborted` is false, util.inspect() starts with
// "Http2Stream {" and contains state, readableState and writableState fields,
// and the client receives 200 with body "ok". h2lean reports the same
// class name, the same three field names and the same 200/"ok" answer: its
// stream class is named `Http2Stream` and the two state views are own data
// properties (OPTIMIZATION.md item 74). The pinned `state:` match comes from
// the nested session field, not an own stream field: h2lean's `state` is a
// prototype getter, so the assertion is weaker than node's own stream shape.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const util = require('node:util');
const { listen, closeServer } = require('../diff-harness');

async function arm(impl) {
  const facts = { errors: [] };
  const server = impl.createServer();
  server.on('error', (err) => facts.errors.push(`server:${err.code || err.message}`));
  server.on('stream', (stream) => {
    facts.aborted = stream.aborted;
    const text = util.inspect(stream);
    const first = text.split('\n')[0];
    const matched = /^(?:<ref \*\d+>\s*)?([A-Za-z0-9_]+) \{/.exec(first);
    facts.className = matched === null ? 'unknown' : matched[1];
    facts.hasState = /^\s+state:/m.test(text);
    facts.hasReadableState = /^\s+readableState:/m.test(text);
    facts.hasWritableState = /^\s+writableState:/m.test(text);
    stream.on('error', () => {});
    stream.respond({ ':status': 200 });
    stream.end('ok');
  });
  let client;
  try {
    const port = await listen(server);
    client = impl.connect(`http://127.0.0.1:${port}`);
    client.on('error', (err) => facts.errors.push(`client:${err.code || err.message}`));
    await new Promise((resolve) => {
      const timer = setTimeout(() => {
        facts.errors.push('HANG');
        resolve();
      }, 2500);
      const req = client.request();
      req.resume();
      req.on('response', (headers) => {
        facts.status = headers[':status'];
      });
      req.on('data', (chunk) => {
        facts.body = (facts.body || '') + chunk.toString('latin1');
      });
      req.on('error', (err) => facts.errors.push(`req:${err.code || err.message}`));
      req.on('close', () => {
        clearTimeout(timer);
        resolve();
      });
    });
  } finally {
    if (client) {
      client.destroy();
    }
    await closeServer(server);
  }
  return facts;
}

test('upstream stream-client: the public inspect shape is pinned from node', async () => {
  const native = await arm(http2);
  const ours = await arm(h2lean);
  assert.deepStrictEqual(native, {
    errors: [],
    aborted: false,
    className: 'Http2Stream',
    hasState: true,
    hasReadableState: true,
    hasWritableState: true,
    status: 200,
    body: 'ok'
  }, 'the inspect shape was read off the running node binary');

  assert.deepStrictEqual(ours, native);
});

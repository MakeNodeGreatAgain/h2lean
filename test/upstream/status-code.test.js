// Port of node's `test/parallel/test-http2-status-code.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: one server session answers seven concurrent requests, each
// with a different legal :status value from 200 through 500. Every client request
// must observe exactly the status the handler chose, and the session must stay up
// until all seven responses have been read.
//
// Adaptations: common.mustCall, its Countdown-style close and the hasCrypto skip are
// replaced by a recorded status array and bounded per-request waits. Both arms run
// the same seven-request script; error sinks stay on the server, client and every
// request, the client is destroyed and the server closed in finally, and the
// generated `date` header is excluded from the recorded headers.
//
// Node values pinned (read off the running v26.12.1 binary with
// out/probe-upstream-batch.js): the observed statuses, in request order, are
// [200, 202, 300, 400, 404, 451, 500] with no errors emitted. Measured 3/3 rounds;
// h2lean agrees on every fact.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

const CODES = [200, 202, 300, 400, 404, 451, 500];

async function arm(impl) {
  const facts = { statuses: [], errors: [] };
  const srv = impl.createServer();
  srv.on('error', (err) => facts.errors.push(`server:${err.code || err.message}`));
  let sent = 0;
  srv.on('stream', (stream) => {
    stream.on('error', (err) => facts.errors.push(`stream:${err.code || err.message}`));
    stream.respond({ ':status': CODES[sent++] }, { endStream: true });
  });
  let client;
  try {
    const port = await listen(srv);
    client = impl.connect(`http://127.0.0.1:${port}`);
    client.on('error', (err) => facts.errors.push(`client:${err.code || err.message}`));
    await Promise.all(CODES.map((_code, index) => new Promise((resolve, reject) => {
      const req = client.request();
      req.on('error', (err) => facts.errors.push(`req${index}:${err.code || err.message}`));
      const timer = setTimeout(() => reject(new Error(`status deadline ${index}`)), 4000);
      req.on('response', (headers) => {
        facts.statuses[index] = headers[':status'];
      });
      req.resume();
      req.once('end', () => {
        clearTimeout(timer);
        resolve();
      });
    })));
  } finally {
    if (client) {
      client.destroy();
    }
    await closeServer(srv);
  }
  return facts;
}

test('upstream status code: seven legal statuses reach the client in order', async () => {
  const native = await arm(http2);
  const ours = await arm(h2lean);
  const expected = { statuses: CODES, errors: [] };
  assert.deepStrictEqual(native, expected,
    'the seven status values were read off the running node binary');
  assert.deepStrictEqual(ours, expected);
});

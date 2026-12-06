// Port of node's `test/parallel/test-http2-server-async-dispose.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: a listening http2 server implements [Symbol.asyncDispose](); calling
// it closes the server, emits 'close' and resolves the returned promise.
//
// Adaptations: common.mustCall becomes recorded facts; the call is raced against a bounded
// deadline so a missing implementation fails as a value instead of hanging the file, and
// the server is handed to closeServer() in a finally block. No client is opened, no
// headers are involved and no timer survives the body.
//
// Node values pinned (read off the running v26.12.1 binary with scratch probe
// out/probe-port-async-dispose.js): typeof server[Symbol.asyncDispose] is 'function', the
// promise fulfils with 'resolved', 'close' is emitted once and no error is emitted.
// h2lean reports the same four facts.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

async function arm(serverLib) {
  const facts = { type: null, closeEvents: 0, outcome: null, errors: [] };
  const srv = serverLib.createServer();
  facts.type = typeof srv[Symbol.asyncDispose];
  srv.on('error', (err) => facts.errors.push(err.code || err.message));
  srv.on('close', () => facts.closeEvents++);
  await listen(srv);
  let timer;
  let snapshot;
  try {
    facts.outcome = await Promise.race([
      srv[Symbol.asyncDispose]().then(() => 'resolved', (err) => `rejected:${err.code || err.message}`),
      new Promise((resolve) => {
        timer = setTimeout(() => resolve('timeout'), 1000);
      })
    ]);
    snapshot = { ...facts, errors: [...facts.errors] };
  } finally {
    clearTimeout(timer);
    await closeServer(srv);
  }
  return snapshot;
}

test('upstream server-async-dispose: async dispose closes a listening server', async () => {
  for (const serverLib of [http2, h2lean]) {
    const measured = await arm(serverLib);
    assert.deepStrictEqual(measured, {
      type: 'function', closeEvents: 1, outcome: 'resolved', errors: []
    }, 'read off the running v26.12.1 binary');
  }
});

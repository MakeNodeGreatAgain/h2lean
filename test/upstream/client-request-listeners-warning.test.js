// Port of node's `test/parallel/test-http2-client-request-listeners-warning.js` at nodejs/node SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream's scenario: start EventEmitter.defaultMaxListeners + 1 requests on a
// client session that has not finished connecting. None of them may trigger a
// MaxListenersExceededWarning and all must get a response. common.hasCrypto/skip,
// mustCall/mustNotCall and the process 'warning' hook become recorded facts and a
// bounded promise; the node-only round trip is run over all four server/client
// pairs so both h2lean halves are exercised.
//
// Node values pinned (read off the running v26.12.1 binary):
// EventEmitter.defaultMaxListeners is 10, so 11 requests are made; every response
// carries :status 200 and no warning is emitted. The warning list is snapshotted
// per arm after a setImmediate so a nextTick warning cannot be missed.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const EventEmitter = require('node:events');
const nodeHttp2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

const warnings = [];
process.on('warning', (warning) => {
  warnings.push({ name: warning.name, code: warning.code, message: warning.message });
});

function withTimeout(promise, ms, label) {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error(`timeout: ${label}`)), ms);
    timer.unref();
    promise.then(resolve, reject);
  });
}

async function listenersArm(serverLib, clientLib, count) {
  const srv = serverLib.createServer();
  srv.on('stream', (stream) => {
    stream.respond();
    stream.end();
  });
  srv.on('error', () => {});
  const port = await listen(srv);
  const client = clientLib.connect(`http://127.0.0.1:${port}`);
  client.on('error', () => {});
  const before = warnings.length;
  try {
    const requests = [];
    for (let i = 0; i < count; i++) {
      requests.push(new Promise((resolve, reject) => {
        const stream = client.request();
        stream.on('error', reject);
        stream.on('response', (headers) => resolve(headers[':status']));
        stream.end();
      }));
    }
    const statuses = await withTimeout(Promise.all(requests), 8000, 'listener requests');
    // process.emitWarning defers the event to nextTick; give it a turn before the snapshot.
    await new Promise((resolve) => setImmediate(resolve));
    return { statuses, warnings: warnings.slice(before) };
  } finally {
    client.destroy();
    for (const session of srv.sessions || []) {
      session.destroy();
    }
    await closeServer(srv);
  }
}

test('upstream: many requests before connect emit no listener warning', async () => {
  const count = EventEmitter.defaultMaxListeners + 1;
  assert.strictEqual(count, 11, 'read off the running v26.12.1 binary');
  const expected = {
    statuses: Array(count).fill(200),
    warnings: []
  };
  const nodeFacts = await listenersArm(nodeHttp2, nodeHttp2, count);
  assert.deepStrictEqual(nodeFacts, expected, 'read off the running v26.12.1 binary');

  for (const [serverLib, clientLib] of [
    [h2lean, nodeHttp2], [nodeHttp2, h2lean], [h2lean, h2lean]
  ]) {
    const facts = await listenersArm(serverLib, clientLib, count);
    assert.deepStrictEqual(facts, expected,
      `client=${clientLib === h2lean ? 'h2lean' : 'node'} server=${serverLib === h2lean ? 'h2lean' : 'node'}`);
  }
});

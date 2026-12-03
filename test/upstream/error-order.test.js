// Port of node's `test/parallel/test-http2-error-order.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream's server calls respondWithFile() on a path that does not exist and
// records the order of the resulting events. The point is not the error code but
// the sequence: the server stream's 'error' must precede its 'close', the client
// request's 'error' must follow them, and no 'response' may reach the client.
// The client closes its session from that error handler, and the final check runs
// on the session's 'close'.
//
// Adaptations: common.mustCall/mustNotCall and the message array become recorded
// facts, `common.hasCrypto` is not applicable (h2c), `localhost` becomes a
// loopback port from the shared harness, and the relative missing path becomes an
// absolute path next to this file so the ENOENT is independent of the working
// directory. All four client/server library pairs run; waits are bounded and the
// transcript is snapshotted before the clients and server are destroyed in
// finally, so teardown cannot append a late line.
//
// Node values pinned (read off the running v26.12.1 binary, two rounds per pair):
// ['Stream:created', 'Stream:error:ENOENT', 'Stream:close',
// 'Request:error:ERR_HTTP2_STREAM_ERROR', 'Request:close',
// 'ClientSess:close'], with no 'Request:response' line. h2lean matches the whole
// transcript on every pair, including both error codes.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const path = require('node:path');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');
const MISSING = path.join(__dirname, 'missing-file-for-error-order');
function withTimeout(promise, ms, label) {
  let timer;
  const deadline = new Promise((_, reject) => {
    timer = setTimeout(() => reject(new Error(`timeout: ${label}`)), ms);
  });
  return Promise.race([promise, deadline]).finally(() => clearTimeout(timer));
}
async function arm(serverLib, clientLib) {
  const messages = [];
  const srv = serverLib.createServer();
  let client;
  let resolveClose;
  let snapshot;
  const closed = new Promise((resolve) => {
    resolveClose = resolve;
  });
  srv.on('error', (err) => messages.push(`Server:${err.code}`));
  srv.on('stream', (stream) => {
    messages.push('Stream:created');
    stream.on('error', (err) => messages.push(`Stream:error:${err.code}`));
    stream.on('close', () => messages.push('Stream:close'));
    stream.respondWithFile(MISSING);
  });
  const port = await listen(srv);
  try {
    client = clientLib.connect(`http://127.0.0.1:${port}`);
    client.on('error', (err) => messages.push(`ClientSess:${err.code}`));
    client.on('close', () => {
      messages.push('ClientSess:close');
      resolveClose();
    });
    const req = client.request();
    req.on('response', () => messages.push('Request:response'));
    req.on('error', (err) => {
      messages.push(`Request:error:${err.code}`);
      client.close();
    });
    req.on('close', () => messages.push('Request:close'));
    req.resume();
    await withTimeout(closed, 5000, 'client session close');
    await new Promise((resolve) => setTimeout(resolve, 100));
    snapshot = [...messages];
  } finally {
    if (client) {
      client.destroy();
    }
    for (const session of srv.sessions || []) {
      session.destroy();
    }
    await closeServer(srv);
  }
  return snapshot;
}
const NODE_TRANSCRIPT = [
  'Stream:created',
  'Stream:error:ENOENT',
  'Stream:close',
  'Request:error:ERR_HTTP2_STREAM_ERROR',
  'Request:close',
  'ClientSess:close'
];
test('upstream error-order: stream error, stream close, then request error', async () => {
  for (const [label, clientLib, serverLib] of [
    ['node client / node server', http2, http2],
    ['node client / h2lean server', http2, h2lean],
    ['h2lean client / node server', h2lean, http2],
    ['h2lean client / h2lean server', h2lean, h2lean]
  ]) {
    const measured = await arm(serverLib, clientLib);
    assert.deepStrictEqual(measured, NODE_TRANSCRIPT, label);
  }
});

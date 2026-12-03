// Port of node's `test/parallel/test-http2-endafterheaders.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream runs two exchanges on fresh sessions: a default GET (HEADERS carrying
// END_STREAM) and an explicit POST whose empty request is ended with end(). At
// the server handler entry endAfterHeaders must be true for the GET and false for
// the POST; on the client request at 'response' it must be false in both cases.
// Upstream also requires the server stream to emit no 'data', since neither
// request sends a body, and both answers have the body 'ok'.
//
// Adaptations: mustCall/mustNotCall and Countdown become recorded facts and two
// bounded awaits, `common.hasCrypto` is not applicable (h2c), and localhost
// becomes a loopback port from the shared harness. All four client/server library
// pairs run; each client is destroyed and the server closed in finally, and the
// facts are snapshotted before teardown.
//
// Node values pinned (read off the running v26.12.1 binary, two rounds per pair):
// server flags at handler entry [true, false] for [GET, POST], client flags at
// 'response' [false, false], both bodies 'ok', and no 'data' on the server stream.
// What is deliberately not pinned: the flag on the client request after an h2lean
// client's empty POST -- h2lean puts END_STREAM on its HEADERS while node's client
// sends an empty DATA frame, so a node server reads endAfterHeaders true at the
// stream's 'end' for that one arm. Upstream reads the flag only at handler entry
// and at the client's 'response', where both stacks agree.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');
function withTimeout(promise, ms, label) {
  let timer;
  const deadline = new Promise((_, reject) => {
    timer = setTimeout(() => reject(new Error(`timeout: ${label}`)), ms);
  });
  return Promise.race([promise, deadline]).finally(() => clearTimeout(timer));
}
async function arm(serverLib, clientLib) {
  const facts = { server: [], client: [], errors: [] };
  const srv = serverLib.createServer();
  let resolveServerEnds;
  let serverEnds = 0;
  let snapshot;
  const serverDone = new Promise((resolve) => {
    resolveServerEnds = resolve;
  });
  srv.on('error', (err) => facts.errors.push(`server:${err.code}`));
  srv.on('stream', (stream, headers) => {
    const method = headers[':method'];
    facts.server.push({ method, endAfterHeaders: stream.endAfterHeaders });
    stream.on('data', () => facts.errors.push(`unexpected-data:${method}`));
    stream.on('error', (err) => facts.errors.push(`stream:${err.code}`));
    stream.on('end', () => {
      serverEnds++;
      if (serverEnds === 2) {
        resolveServerEnds();
      }
    });
    stream.respond();
    stream.end('ok');
  });
  const port = await listen(srv);
  const clients = [];
  try {
    for (const method of ['GET', 'POST']) {
      const client = clientLib.connect(`http://127.0.0.1:${port}`);
      clients.push(client);
      client.on('error', (err) => facts.errors.push(`session:${err.code}`));
      const req = client.request(method === 'GET' ? {} : { ':method': 'POST' });
      if (method === 'POST') {
        req.end();
      }
      req.on('response', () => {
        facts.client.push({
          method,
          endAfterHeaders: req.endAfterHeaders
        });
      });
      req.on('error', (err) => facts.errors.push(`request:${err.code}`));
      req.setEncoding('utf8');
      let body = '';
      req.on('data', (chunk) => {
        body += chunk;
      });
      await withTimeout(new Promise((resolve) => {
        req.on('end', () => {
          facts.client.push({ method, body });
          resolve();
        });
      }), 5000, `request end for ${method}`);
      await new Promise((resolve) => setTimeout(resolve, 80));
      client.close();
    }
    await withTimeout(serverDone, 5000, 'server request ends');
    snapshot = {
      server: [...facts.server],
      client: [...facts.client],
      errors: [...facts.errors]
    };
  } finally {
    for (const client of clients) {
      client.destroy();
    }
    for (const session of srv.sessions || []) {
      session.destroy();
    }
    await closeServer(srv);
  }
  return snapshot;
}
const NODE_FACTS = {
  server: [
    { method: 'GET', endAfterHeaders: true },
    { method: 'POST', endAfterHeaders: false }
  ],
  client: [
    { method: 'GET', endAfterHeaders: false },
    { method: 'GET', body: 'ok' },
    { method: 'POST', endAfterHeaders: false },
    { method: 'POST', body: 'ok' }
  ],
  errors: []
};
test('upstream endafterheaders: inbound flag differs by method, client flag stays false', async () => {
  for (const [label, clientLib, serverLib] of [
    ['node client / node server', http2, http2],
    ['node client / h2lean server', http2, h2lean],
    ['h2lean client / node server', h2lean, http2],
    ['h2lean client / h2lean server', h2lean, h2lean]
  ]) {
    const measured = await arm(serverLib, clientLib);
    assert.deepStrictEqual(measured, NODE_FACTS, label);
  }
});

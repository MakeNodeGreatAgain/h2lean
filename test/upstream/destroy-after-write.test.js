// Port of node's `test/parallel/test-http2-destroy-after-write.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream's single block answers a POST from the server stream's 'end' handler:
// respond(200), write('foo'), destroy(), all in the same turn. The client must see
// the response, drain the three body octets and close cleanly. The scenario is the
// clean-reset read path: node's onStreamClose preserves buffered reads when the
// reset code is NO_ERROR, so an answer already written before destroy is delivered
// instead of being dropped with the reset.
//
// Adaptations: mustCall becomes recorded facts (event order, rstCode, headers and
// body), `common.hasCrypto` is not applicable (h2c), and localhost becomes a
// loopback port from the shared harness. All four client/server library pairs run;
// each client is destroyed and each server closed in finally, every wait is behind
// a ref'd deadline, and the facts are snapshotted before teardown so no late event
// can change a recorded value. The generated `date` header is not compared.
//
// Node values pinned (read off the running v26.12.1 binary, three rounds per pair):
// write() returns true; server ['stream', 'end', 'aborted', 'close'] with rstCode 0
// and no error; client ['response', 'close'] with :status 200, body 'foo',
// rstCode 0 and no error. This shape writes a non-empty body before destroy, so it
// is not the same-turn HEADERS-discard case (test/node-version.js
// SAME_TURN_HEADERS_DISCARDED): the response and its DATA are on the wire before
// the reset on both stacks.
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
  const facts = {
    server: { events: [], errors: [], rst: null },
    client: { events: [], errors: [], status: null, body: '', rst: null }
  };
  const srv = serverLib.createServer();
  let client;
  let resolveClose;
  let snapshot;
  const closed = new Promise((resolve) => {
    resolveClose = resolve;
  });
  srv.on('error', (err) => facts.server.errors.push(`server:${err.code}`));
  srv.on('stream', (stream) => {
    facts.server.events.push('stream');
    stream.on('error', (err) => facts.server.errors.push(err.code));
    stream.on('aborted', () => facts.server.events.push('aborted'));
    stream.on('close', () => {
      facts.server.events.push('close');
      facts.server.rst = stream.rstCode;
    });
    stream.on('end', () => {
      facts.server.events.push('end');
      stream.respond({ ':status': 200 });
      facts.writeReturned = stream.write('foo');
      stream.destroy();
    });
    stream.resume();
  });
  const port = await listen(srv);
  try {
    client = clientLib.connect(`http://127.0.0.1:${port}`);
    client.on('error', (err) => facts.client.errors.push(`session:${err.code}`));
    const req = client.request({ ':method': 'POST' });
    req.on('response', (headers) => {
      facts.client.events.push('response');
      facts.client.status = headers[':status'];
    });
    req.on('error', (err) => facts.client.errors.push(err.code));
    req.on('close', () => {
      facts.client.events.push('close');
      facts.client.rst = req.rstCode;
      resolveClose();
    });
    req.setEncoding('utf8');
    req.on('data', (chunk) => {
      facts.client.body += chunk;
    });
    req.resume();
    req.end();
    await withTimeout(closed, 5000, 'request close');
    await new Promise((resolve) => setTimeout(resolve, 100));
    snapshot = {
      writeReturned: facts.writeReturned,
      server: {
        events: [...facts.server.events],
        errors: [...facts.server.errors],
        rst: facts.server.rst
      },
      client: {
        events: [...facts.client.events],
        errors: [...facts.client.errors],
        status: facts.client.status,
        body: facts.client.body,
        rst: facts.client.rst
      }
    };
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
// No h2lean value is used as an expectation: this is the transcript of the node
// client against the node server, read off the running v26.12.1 binary.
const NODE_FACTS = {
  writeReturned: true,
  server: { events: ['stream', 'end', 'aborted', 'close'], errors: [], rst: 0 },
  client: {
    events: ['response', 'close'],
    errors: [],
    status: 200,
    body: 'foo',
    rst: 0
  }
};
test('upstream destroy-after-write: response and body survive destroy()', async () => {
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

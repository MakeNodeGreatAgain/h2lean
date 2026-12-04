// Port of node's `test/parallel/test-http2-no-wanttrailers-listener.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: the server starts a response with waitForTrailers set, has
// no 'wantTrailers' listener at all, and ends the stream with a body. Node answers
// the deferred END_STREAM itself with an empty trailer block; the test's only
// assertion is that the client closes instead of hanging. Observable liveness is
// the subject, so this port records the client's terminal events and the server's
// sentTrailers value rather than a timeout alone.
//
// Adaptations: `common`, `common.mustCall`, `common.mustNotCall` and
// `common.hasCrypto` become recorded facts; `localhost` becomes a loopback port;
// the generated `date` header is stripped. No 'wantTrailers' listener is installed
// on the server (installing one changes node's behaviour). The client is node's
// `http2.connect` on both arms while the server implementation varies. The wait
// is bounded and the client and server are closed in `finally`.
//
// Node values pinned (read off the running v26.12.1 binary): one 200 response,
// body 'ok', one 'end' and one 'close' on the client, no trailers event, no error
// on either side, the server emits no wantTrailers event, closes once and reports
// sentTrailers as an empty null-prototype object (3/3 rounds). Node's response
// headers also carry Symbol(sensitiveHeaders) = [], left out of the recorded view.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, connect, closeServer } = require('../diff-harness');

function bounded(promise, label) {
  let timer;
  return Promise.race([
    promise,
    new Promise((_, reject) => {
      timer = setTimeout(() => reject(new Error('timeout ' + label)), 6000);
    })
  ]).finally(() => clearTimeout(timer));
}

async function arm(serverLib) {
  const facts = {
    serverThrows: null, wantTrailers: 0, serverStreamClosed: 0, sentTrailers: null,
    response: null, body: '', end: 0, close: 0, trailers: null, errors: []
  };
  const sink = (err) => {
    facts.errors.push({ code: err.code, message: err.message });
  };
  const server = serverLib.createServer();
  let serverStreamClosed;
  const streamDone = new Promise((resolve) => {
    serverStreamClosed = resolve;
  });
  server.on('error', sink);
  server.on('stream', (stream) => {
    try {
      stream.respond(undefined, { waitForTrailers: true });
      stream.end('ok');
    } catch (err) {
      facts.serverThrows = { name: err.name, code: err.code, message: err.message };
    }
    stream.on('error', sink);
    stream.on('close', () => {
      facts.serverStreamClosed++;
      facts.sentTrailers = stream.sentTrailers;
      serverStreamClosed();
    });
  });
  const port = await listen(server);
  const client = connect(port);
  client.on('error', sink);
  try {
    const req = client.request();
    req.on('response', (headers) => {
      facts.response = Object.fromEntries(Object.entries(headers)
        .filter(([name]) => name !== 'date'));
    });
    req.on('trailers', (trailers) => {
      facts.trailers = { ...trailers };
    });
    req.setEncoding('latin1');
    req.on('data', (chunk) => {
      facts.body += chunk;
    });
    req.on('end', () => {
      facts.end++;
    });
    req.on('error', sink);
    const requestDone = new Promise((resolve) => req.on('close', () => {
      facts.close++;
      resolve();
    }));
    await bounded(Promise.all([requestDone, streamDone]), 'no-wanttrailers-listener:close');
  } finally {
    client.destroy();
    await closeServer(server);
  }
  return facts;
}

test('upstream no wantTrailers listener: an empty trailer block closes the stream', async () => {
  const node = await arm(http2);
  const ours = await arm(h2lean);
  assert.deepStrictEqual(ours, node);
  assert.strictEqual(node.serverThrows, null);
  assert.strictEqual(node.wantTrailers, 0);
  assert.deepStrictEqual(node.response, { ':status': 200 });
  assert.strictEqual(node.body, 'ok');
  assert.strictEqual(node.end, 1);
  assert.strictEqual(node.close, 1);
  assert.strictEqual(node.trailers, null);
  assert.strictEqual(node.serverStreamClosed, 1);
  assert.deepStrictEqual(node.sentTrailers, Object.create(null));
  assert.deepStrictEqual(node.errors, []);
});

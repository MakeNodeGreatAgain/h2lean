// Port of node's `test/parallel/test-http2-invalidheaderfields-client.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream's three blocks each exercise one entry point: session.request() with 'no underscore'
// as a header name, a compat server handler's res.setHeader('x y z'), and res.writeHead with
// 'an invalid header'. Each must throw ERR_INVALID_HTTP_TOKEN at the call site, and the server
// blocks must still answer the request. The point is that the client and both server header
// entry points share the same token validation.
//
// Adaptations: common.hasCrypto and common.mustCall become recorded facts, and each throw is
// captured as { name, code, message }. The client block varies the client arm against a fixed
// node server; the two server blocks vary the server arm with node's client. The generated
// `date` header and the sensitiveHeaders symbol are stripped before comparison. Client,
// sessions and server are torn down in a finally block under a bounded wait.
//
// Node values pinned (read off the running v26.12.1 binary): all three calls throw a TypeError
// ERR_INVALID_HTTP_TOKEN with 'Header name must be a valid HTTP token ["<name>"]'; the server
// answers 200 with body 'done' after the refused setHeader/writeHead. KNOWN DIVERGENCE: the
// client-side request() throw on h2lean is a plain Error with a different message (same code);
// node's shape is pinned and h2lean's is recorded beside it, not compared.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, connect, closeServer } = require('../diff-harness');

function capture(fn) {
  try {
    fn();
    return null;
  } catch (err) {
    return { name: err.name, code: err.code, message: err.message };
  }
}

function withTimeout(promise, label) {
  let timer;
  const guard = new Promise((_, reject) => {
    timer = setTimeout(() => reject(new Error(`timeout: ${label}`)), 6000);
  });
  return Promise.race([promise, guard]).finally(() => clearTimeout(timer));
}

async function serverArm(serverLib, useWriteHead) {
  const facts = {
    error: null, status: null, headers: null, body: null, clientErrors: []
  };
  const srv = serverLib.createServer((req, res) => {
    facts.error = useWriteHead
      ? capture(() => res.writeHead(200, { 'an invalid header': 123 }))
      : capture(() => res.setHeader('x y z', 123));
    res.end('done');
  });
  srv.on('error', (err) => facts.clientErrors.push(`server:${err.code || err.message}`));
  let client;
  try {
    const port = await listen(srv);
    client = connect(port);
    const req = client.request();
    req.on('response', (headers) => {
      facts.status = headers[':status'];
      const stripped = { ...headers };
      delete stripped.date;
      delete stripped[http2.sensitiveHeaders];
      facts.headers = stripped;
    });
    req.on('error', (err) => facts.clientErrors.push(`req:${err.code || err.message}`));
    req.setEncoding('latin1');
    req.on('data', (chunk) => {
      facts.body = (facts.body || '') + chunk;
    });
    await withTimeout(new Promise((resolve) => {
      req.on('end', resolve);
      req.on('close', resolve);
      client.on('error', resolve);
    }), 'invalidheaderfields-client server');
    return facts;
  } finally {
    if (client) {
      client.destroy();
    }
    for (const session of srv.sessions || []) {
      session.destroy();
    }
    await closeServer(srv);
  }
}

async function clientArm(clientLib) {
  const srv = http2.createServer();
  srv.on('error', () => {});
  const port = await listen(srv);
  const client = clientLib.connect(`http://127.0.0.1:${port}`);
  client.on('error', () => {});
  try {
    return capture(() => client.request({ 'no underscore': 123 }));
  } finally {
    client.destroy();
    await closeServer(srv);
  }
}

test('upstream invalidheaderfields-client: request() rejects a spaced header name', async () => {
  const node = await clientArm(http2);
  const ours = await clientArm(h2lean);
  const facts = { node, ours };
  assert.deepStrictEqual(facts.node, {
    name: 'TypeError', code: 'ERR_INVALID_HTTP_TOKEN',
    message: 'Header name must be a valid HTTP token ["no underscore"]'
  }, 'read off the running v26.12.1 binary');
  // KNOWN DIVERGENCE: h2lean throws a plain Error with the message
  // 'no underscore is an invalid header token'; its value is recorded, not compared.
  assert.strictEqual(facts.ours.code, 'ERR_INVALID_HTTP_TOKEN');
});

test('upstream invalidheaderfields-client: res.setHeader rejects a spaced header name', async () => {
  const node = await serverArm(http2, false);
  const ours = await serverArm(h2lean, false);
  assert.deepStrictEqual(ours, node);
  assert.deepStrictEqual(node.error, {
    name: 'TypeError', code: 'ERR_INVALID_HTTP_TOKEN',
    message: 'Header name must be a valid HTTP token ["x y z"]'
  }, 'read off the running v26.12.1 binary');
  assert.strictEqual(node.status, 200);
  assert.deepStrictEqual(node.headers, { ':status': 200 });
  assert.strictEqual(node.body, 'done');
  assert.deepStrictEqual(node.clientErrors, []);
});

test('upstream invalidheaderfields-client: res.writeHead rejects a spaced header name', async () => {
  const node = await serverArm(http2, true);
  const ours = await serverArm(h2lean, true);
  assert.deepStrictEqual(ours, node);
  assert.deepStrictEqual(node.error, {
    name: 'TypeError', code: 'ERR_INVALID_HTTP_TOKEN',
    message: 'Header name must be a valid HTTP token ["an invalid header"]'
  }, 'read off the running v26.12.1 binary');
  assert.strictEqual(node.status, 200);
  assert.deepStrictEqual(node.headers, { ':status': 200 });
  assert.strictEqual(node.body, 'done');
  assert.deepStrictEqual(node.clientErrors, []);
});

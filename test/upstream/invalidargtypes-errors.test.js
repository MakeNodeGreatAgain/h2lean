// Port of node's `test/parallel/test-http2-invalidargtypes-errors.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: inside a server 'stream' handler, stream.close() is called with a string,
// a non-integer number, -1 and 2**32. Each call must throw before the handler goes on to
// respond() and end('ok'); the client must still receive the 200 and the body. The scenario
// pins the argument-validation layer of a public stream method and checks that a refused
// close does not damage the stream.
//
// Adaptations: common.hasCrypto and common.mustCall become recorded facts; the four throws are
// captured as { name, code, message } objects instead of assert.throws predicates so both arms
// can be compared. The peer is node's client on both arms because the server handler is what
// varies; the port comes from listen(), and the client, its sessions and the server are torn
// down in a finally block. No generated `date` header takes part in the comparison.
//
// Node values pinned (read off the running v26.12.1 binary): the string raises a TypeError
// ERR_INVALID_ARG_TYPE with 'The "code" argument must be of type number. Received type
// string (\'string\')'; 1.01 raises RangeError ERR_OUT_OF_RANGE with the "must be an integer"
// message; -1 and 4294967296 raise RangeError ERR_OUT_OF_RANGE with the ">= 0 && <= 4294967295"
// message; the response is :status 200 with body 'ok'.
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

const CODES = ['string', 1.01, -1, 2 ** 32];

async function arm(serverLib) {
  const facts = { errors: [], status: null, body: null, clientErrors: [] };
  const srv = serverLib.createServer((req, res) => {
    for (const code of CODES) {
      facts.errors.push([String(code), capture(() => res.stream.close(code))]);
    }
    res.stream.respond();
    res.stream.end('ok');
  });
  srv.on('error', (err) => facts.clientErrors.push(`server:${err.code || err.message}`));
  let client;
  try {
    const port = await listen(srv);
    client = connect(port);
    const req = client.request();
    req.on('response', (headers) => {
      facts.status = headers[':status'];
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
    }), 'invalidargtypes close');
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

test('upstream invalidargtypes-errors: stream.close validates its code argument', async () => {
  const node = await arm(http2);
  const ours = await arm(h2lean);
  assert.deepStrictEqual(ours, node);
  assert.deepStrictEqual(node.errors, [
    ['string', {
      name: 'TypeError', code: 'ERR_INVALID_ARG_TYPE',
      message: 'The "code" argument must be of type number. Received type string (\'string\')'
    }],
    ['1.01', {
      name: 'RangeError', code: 'ERR_OUT_OF_RANGE',
      message: 'The value of "code" is out of range. It must be an integer. Received 1.01'
    }],
    ['-1', {
      name: 'RangeError', code: 'ERR_OUT_OF_RANGE',
      message: 'The value of "code" is out of range. It must be >= 0 && <= 4294967295. Received -1'
    }],
    ['4294967296', {
      name: 'RangeError', code: 'ERR_OUT_OF_RANGE',
      message: 'The value of "code" is out of range. It must be >= 0 && <= 4294967295. ' +
        'Received 4294967296'
    }]
  ], 'read off the running v26.12.1 binary');
  assert.strictEqual(node.status, 200);
  assert.strictEqual(node.body, 'ok');
  assert.deepStrictEqual(node.clientErrors, []);
});

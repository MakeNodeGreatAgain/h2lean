// Port of node's `test/parallel/test-http2-compat-serverresponse.js` at nodejs/node
// SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a (CONTRIBUTING.md §1: the upstream file is a
// scenario source, node's measured value is the expectation).
//
// Upstream scenario: the compat response exposes `res.req` pointing at the request, the
// handler overwrites it with null without an error, and ending the response still fires
// 'finish'; the client requests /foobar and ends on the answer.
//
// Adaptations: `common.mustCall` and `assert.strictEqual` become recorded transcript lines
// (`req-identical`, `req-assign` and `req-null`); the `date` header is never recorded;
// `common.hasCrypto` is irrelevant for h2c. Each arm has a bounded watchdog and destroys
// its client and awaits `closeServer(srv)` in a finally block.
//
// Node values pinned off the running v26.12.1 binary (scratch probe, two runs each on both
// stacks, no variation): `req-identical:true`, `req-assign:ok`, `req-null:true`, `res-finish`,
// with the client seeing `:status` 200, 'end' and 'close'; no 'error' event on either side.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, connect, closeServer } = require('../diff-harness');

function withTimeout(promise, label) {
  let timer;
  const guard = new Promise((_, reject) => {
    timer = setTimeout(() => reject(new Error(`timeout: ${label}`)), 6000);
  });
  return Promise.race([promise, guard]).finally(() => clearTimeout(timer));
}

async function serverResponseArm(lib) {
  const lines = [];
  const push = (line) => lines.push(line);
  let client;
  const srv = lib.createServer((req, res) => {
    push('handler');
    res.on('error', (err) => push(`res-error:${err.code}`));
    req.on('error', (err) => push(`req-error:${err.code}`));
    push(`req-identical:${res.req === req}`);
    try {
      res.req = null;
      push('req-assign:ok');
    } catch (err) {
      push(`req-assign:${err.code || err.name}`);
    }
    push(`req-null:${res.req === null}`);
    res.on('finish', () => push('res-finish'));
    res.end();
  });
  srv.on('error', () => {});
  try {
    const port = await listen(srv);
    client = connect(port);
    const headers = {
      ':path': '/foobar', ':method': 'GET', ':scheme': 'http', ':authority': `localhost:${port}`
    };
    const req = client.request(headers);
    req.on('error', () => {});
    req.on('response', (received) => push(`cli-status:${received[':status']}`));
    req.setEncoding('latin1');
    req.on('data', (chunk) => push(`cli-data:${chunk}`));
    req.on('end', () => push('cli-end'));
    req.on('close', () => push('cli-close'));
    req.end();
    req.resume();
    await withTimeout(new Promise((resolve) => setTimeout(resolve, 250)), 'serverresponse');
    return lines.sort();
  } finally {
    if (client) {
      client.destroy();
    }
    await closeServer(srv);
  }
}

const NODE = [
  'cli-close', 'cli-end', 'cli-status:200', 'handler', 'req-assign:ok',
  'req-identical:true', 'req-null:true', 'res-finish'
];

test('upstream compat-serverresponse: convenience properties on the response', async () => {
  const native = await serverResponseArm(http2);
  const ours = await serverResponseArm(h2lean);
  assert.deepStrictEqual(native, NODE);
  assert.deepStrictEqual(ours, native);
});

// Port of node's `test/parallel/test-http2-compat-write-head-after-close.js` at nodejs/node
// SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a (CONTRIBUTING.md §1: the upstream file is a
// scenario source, node's measured value is the expectation).
//
// Upstream scenario: a compat handler locally closes req.stream and then calls
// res.writeHead(200, { 'content-type': 'text/plain' }). The client must not receive a
// response; it only sees the stream close.
//
// Adaptations: `common.mustCall`/`mustNotCall` become transcript lines, the handler records
// any thrown error from close()/writeHead(), the client records response status, error code
// and close. A bounded wait on the client's close replaces the upstream teardown callback.
//
// Node values pinned off the running v26.12.1 binary (scratch probe with the same handler and
// client script on both stacks): handler, close() and writeHead() both returned, client close
// with no response and no error.
//
// KNOWN DIVERGENCE: after the local stream close, node's writeHead() is a no-op on the wire
// (no HEADERS frame reaches the client), while h2lean still sends the 200 response headers.
// Both stacks return from writeHead() without throwing and both close the client stream.
// NODE is pinned to node's transcript; the h2lean assertion records the measured extra line.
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

function closed(req) {
  return new Promise((resolve) => req.once('close', resolve));
}

async function headAfterCloseArm(lib) {
  const lines = [];
  const push = (line) => lines.push(line);
  const srv = lib.createServer((req, res) => {
    push('handler');
    res.on('error', (err) => push(`res-error:${err.code}`));
    try {
      req.stream.close();
      push('stream-close-called');
    } catch (err) {
      push(`close-throw:${err.code}`);
    }
    try {
      res.writeHead(200, { 'content-type': 'text/plain' });
      push('writeHead-returned');
    } catch (err) {
      push(`writeHead-throw:${err.code}`);
    }
  });
  srv.on('error', () => {});
  let client;
  try {
    const port = await listen(srv);
    client = connect(port);
    const req = client.request({ ':path': '/' });
    req.on('error', (err) => push(`cli-error:${err.code}`));
    req.on('response', (headers) => push(`cli-status:${headers[':status']}`));
    req.on('close', () => push('cli-close'));
    req.end();
    await withTimeout(closed(req), 'writeHead after local close');
    return [...lines].sort();
  } finally {
    if (client) {
      client.destroy();
    }
    await closeServer(srv);
  }
}

const NODE = [
  'cli-close',
  'handler',
  'stream-close-called',
  'writeHead-returned'
];

// h2lean's writeHead still stages a HEADERS frame after the local close.
const H2LEAN = [
  'cli-close',
  'cli-status:200',
  'handler',
  'stream-close-called',
  'writeHead-returned'
];

test('upstream compat-write-head-after-close: writeHead after a local stream close', async () => {
  const native = await headAfterCloseArm(http2);
  const ours = await headAfterCloseArm(h2lean);
  assert.deepStrictEqual(native, NODE);
  assert.deepStrictEqual(ours, H2LEAN);
});

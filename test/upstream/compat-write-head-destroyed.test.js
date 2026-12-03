// Port of node's `test/parallel/test-http2-compat-write-head-destroyed.js` at nodejs/node
// SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a (CONTRIBUTING.md §1: the upstream file is a
// scenario source, node's measured value is the expectation).
//
// Upstream scenario: a compat handler destroys req.stream first, then calls writeHead(),
// write() and end() on res. The API must not crash; the client sees no response, only the
// stream close.
//
// Adaptations: `common.mustCall`/`mustNotCall` become transcript lines, the handler records
// each call's completion or any thrown error, and the client records response status, error
// code and close. A bounded wait on the client's close replaces the upstream teardown.
//
// Node values pinned off the running v26.12.1 binary (scratch probe with the same handler and
// client script on both stacks): handler, destroy/close/writeHead/write/end all returned,
// client close with no response and no error. h2lean matched the transcript.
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

async function headDestroyedArm(lib) {
  const lines = [];
  const push = (line) => lines.push(line);
  const srv = lib.createServer((req, res) => {
    push('handler');
    res.on('error', (err) => push(`res-error:${err.code}`));
    try {
      req.stream.destroy();
      push('stream-destroy-called');
    } catch (err) {
      push(`destroy-throw:${err.code}`);
    }
    try {
      res.writeHead(200);
      push('writeHead-returned');
      res.write('hello ');
      push('write-returned');
      res.end('world');
      push('end-returned');
    } catch (err) {
      push(`write-throw:${err.code}`);
    }
  });
  srv.on('error', () => {});
  let client;
  try {
    const port = await listen(srv);
    client = connect(port);
    const req = client.request();
    req.on('error', (err) => push(`cli-error:${err.code}`));
    req.on('response', (headers) => push(`cli-status:${headers[':status']}`));
    req.on('close', () => push('cli-close'));
    req.resume();
    await withTimeout(closed(req), 'writeHead after destroy');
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
  'end-returned',
  'handler',
  'stream-destroy-called',
  'write-returned',
  'writeHead-returned'
];

test('upstream compat-write-head-destroyed: writeHead, write and end after a destroy', async () => {
  const native = await headDestroyedArm(http2);
  const ours = await headDestroyedArm(h2lean);
  assert.deepStrictEqual(native, NODE);
  assert.deepStrictEqual(ours, native);
});

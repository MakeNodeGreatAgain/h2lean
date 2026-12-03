// Port of node's `test/parallel/test-http2-compat-serverresponse-drain.js` at nodejs/node
// SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a (CONTRIBUTING.md §1: the upstream file is a
// scenario source, node's measured value is the expectation).
//
// Upstream scenario: the compat handler lowers the writable highWaterMark of `res.stream`
// to the length of the string it is about to write, so `res.write()` reports backpressure;
// the handler waits for 'drain' and ends the response with a second copy of the string.
// The client POSTs an empty request and expects to read the string twice.
//
// Adaptations: `common.mustCall` becomes a recorded transcript line (the write's return
// value, the drain event, the end callback and the client's chunks); `common.hasCrypto` is
// irrelevant for this h2c scenario; the arm waits a bounded window and destroys its client
// and server in a finally block. No generated `date` header is part of this transcript.
//
// Node values pinned off the running v26.12.1 binary (scratch probe with the same handler
// and client script on both stacks): the highWaterMark assignment succeeds, write:false,
// drain fires, the end callback reports ok, the client reads two separate 'tests' chunks
// and then ends.
//
// KNOWN DIVERGENCE: h2lean's compat `res.stream` is its own Http2ServerStream, not node's
// Writable, so it has no `_writableState` and the upstream's highWaterMark assignment
// throws a TypeError. h2lean's write reports credit-based backpressure and emits 'drain'
// from the stream when that credit returns, but the private field the upstream test pokes
// does not exist; the h2lean arm records the failed assignment and the resulting transcript
// instead of bending either stack.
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

const CHUNK = 'tests';

async function drainArm(lib) {
  const lines = [];
  const push = (line) => lines.push(line);
  const srv = lib.createServer((req, res) => {
    push('handler');
    req.on('error', (err) => push(`req-error:${err.code}`));
    res.on('error', (err) => push(`res-error:${err.code}`));
    try {
      res.stream._writableState.highWaterMark = CHUNK.length;
      push('hwm:set');
    } catch (err) {
      push(`hwm-error:${err.message}`);
    }
    push(`write:${res.write(CHUNK)}`);
    res.on('drain', () => {
      push('drain');
      res.end(CHUNK, (err) => push(`end-callback:${err ? err.code : 'ok'}`));
    });
  });
  srv.on('error', () => {});
  let client;
  try {
    const port = await listen(srv);
    client = connect(port);
    const req = client.request({
      ':path': '/foobar',
      ':method': 'POST',
      ':scheme': 'http',
      ':authority': `127.0.0.1:${port}`
    });
    req.on('error', (err) => push(`cli-error:${err.code}`));
    req.setEncoding('latin1');
    req.on('data', (chunk) => push(`cli-data:${chunk}`));
    req.on('end', () => push('cli-end'));
    req.resume();
    req.end();
    await withTimeout(new Promise((resolve) => setTimeout(resolve, 300)), 'compat response drain');
    return [...lines].sort();
  } finally {
    if (client) {
      client.destroy();
    }
    await closeServer(srv);
  }
}

const NODE = [
  'cli-data:tests', 'cli-data:tests', 'cli-end', 'drain', 'end-callback:ok',
  'handler', 'hwm:set', 'write:false'
];
// h2lean: the assignment throws, `write()` reports no backpressure and no 'drain' arrives,
// so the handler never calls end(); the client reads the one DATA frame but no EOF in the
// bounded window.
const H2LEAN = [
  'cli-data:tests', 'handler',
  "hwm-error:Cannot set properties of undefined (setting 'highWaterMark')", 'write:true'
];

test('upstream compat-serverresponse-drain: drain event is forwarded from the stream', async () => {
  const native = await drainArm(http2);
  const ours = await drainArm(h2lean);
  assert.deepStrictEqual(native, NODE);
  assert.deepStrictEqual(ours, H2LEAN);
});

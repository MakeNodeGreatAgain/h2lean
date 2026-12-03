// Port of node's `test/parallel/test-http2-compat-serverresponse-close.js` at nodejs/node
// SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a (CONTRIBUTING.md §1: the upstream file is a
// scenario source, node's measured value is the expectation).
//
// Upstream scenario: the compat handler writes a 200 response with one byte of body and
// listens for 'close' on both `req` and `res`, with no 'error' on the request; the client
// destroys its session as soon as that byte arrives, so the connection dies before the
// response is finished.
//
// Adaptations: `common.mustCall`/`mustNotCall` become recorded transcript lines; the client
// also records the status and the body byte it saw; `common.hasCrypto` is irrelevant for
// this h2c scenario; the arm is bounded by a watchdog and destroys its client and server in
// a finally block. No generated `date` header is part of this transcript.
//
// Node values pinned off the running v26.12.1 binary (scratch probe with the same handler
// and client script on both stacks): handler, response status 200, body 'a', client close,
// then request close, response close and response finish on the server; neither side
// reports an 'error'. `res` still emits 'finish' here because its writable side was ended by
// the peer's teardown, unlike the HEAD cases of the companion close-head port.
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

async function closeArm(lib) {
  const lines = [];
  const push = (line) => lines.push(line);
  const srv = lib.createServer((req, res) => {
    push('handler');
    res.writeHead(200);
    res.write('a');
    req.on('close', () => push('req-close'));
    res.on('close', () => push('res-close'));
    req.on('error', (err) => push(`req-error:${err.code}`));
    res.on('error', (err) => push(`res-error:${err.code}`));
    res.on('finish', () => push('res-finish'));
  });
  srv.on('error', () => {});
  let client;
  try {
    const port = await listen(srv);
    client = connect(port);
    const req = client.request();
    let status;
    let body = '';
    req.on('error', () => {});
    req.on('response', (headers) => {
      status = headers[':status'];
    });
    req.setEncoding('latin1');
    req.on('data', (chunk) => {
      body += chunk;
      client.destroy();
    });
    req.on('close', () => push('cli-close'));
    await withTimeout(new Promise((resolve) => setTimeout(resolve, 250)), 'compat response close');
    push(`cli-status:${status}`);
    push(`cli-body:${body}`);
    return lines.sort();
  } finally {
    if (client) {
      client.destroy();
    }
    await closeServer(srv);
  }
}

const NODE = [
  'cli-body:a', 'cli-close', 'cli-status:200', 'handler', 'req-close', 'res-close', 'res-finish'
];

test('upstream compat-serverresponse-close: request and response close on a lost connection', async () => {
  const native = await closeArm(http2);
  const ours = await closeArm(h2lean);
  assert.deepStrictEqual(native, NODE);
  assert.deepStrictEqual(ours, native);
});

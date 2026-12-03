// Port of node's `test/parallel/test-http2-compat-serverresponse-finished.js` at nodejs/node
// SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a (CONTRIBUTING.md §1: the upstream file is a
// scenario source, node's measured value is the expectation).
//
// Upstream scenario: in the compat handler `res.socket` and `res.connection` are the same
// net.Socket before the response ends and both become undefined on 'finish', while
// `res.stream` is still available on the next tick. `finished` and `writableEnded` are
// false before `res.end()` and true immediately afterwards.
//
// Adaptations: every `assert` becomes a recorded boolean line, `common.mustCall` becomes
// an event line, `common.hasCrypto` is irrelevant for this h2c scenario; the arm waits a
// bounded window and destroys its client and server in a finally block. No generated
// `date` header is part of this transcript.
//
// Node values pinned off the running v26.12.1 binary (scratch probe with the same handler
// and client script on both stacks): socket and connection are each a net.Socket and the
// same object; on 'finish' both read as undefined and `res.stream` is still set on the next
// tick; `finished` and `writableEnded` flip from false to true at `end()`, and the client
// reads a status of 200 with an empty body before 'end'.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const net = require('node:net');
const h2lean = require('../../index');
const { listen, connect, closeServer } = require('../diff-harness');

function withTimeout(promise, label) {
  let timer;
  const guard = new Promise((_, reject) => {
    timer = setTimeout(() => reject(new Error(`timeout: ${label}`)), 6000);
  });
  return Promise.race([promise, guard]).finally(() => clearTimeout(timer));
}

async function finishedArm(lib) {
  const lines = [];
  const push = (line) => lines.push(line);
  const srv = lib.createServer((req, res) => {
    push('handler');
    push(`socket-net:${res.socket instanceof net.Socket}`);
    push(`connection-net:${res.connection instanceof net.Socket}`);
    push(`socket-equal:${res.socket === res.connection}`);
    push(`finished-before:${res.finished}`);
    push(`writableEnded-before:${res.writableEnded}`);
    req.on('error', (err) => push(`req-error:${err.code}`));
    res.on('error', (err) => push(`res-error:${err.code}`));
    res.on('finish', () => {
      push(`finish:socket-undefined:${res.socket === undefined}`);
      push(`finish:connection-undefined:${res.connection === undefined}`);
      process.nextTick(() => push(`nexttick-stream:${res.stream !== undefined && res.stream !== null}`));
    });
    res.end();
    push(`finished-after:${res.finished}`);
    push(`writableEnded-after:${res.writableEnded}`);
  });
  srv.on('error', () => {});
  let client;
  try {
    const port = await listen(srv);
    client = connect(port);
    const req = client.request({
      ':path': '/',
      ':method': 'GET',
      ':scheme': 'http',
      ':authority': `127.0.0.1:${port}`
    });
    req.on('error', (err) => push(`cli-error:${err.code}`));
    req.on('response', (headers) => push(`cli-status:${headers[':status']}`));
    req.setEncoding('latin1');
    req.on('data', (chunk) => push(`cli-data:${chunk}`));
    req.on('end', () => push('cli-end'));
    req.end();
    req.resume();
    await withTimeout(new Promise((resolve) => setTimeout(resolve, 300)), 'compat response finished');
    return [...lines].sort();
  } finally {
    if (client) {
      client.destroy();
    }
    await closeServer(srv);
  }
}

const NODE = [
  'cli-end', 'cli-status:200', 'connection-net:true', 'finish:connection-undefined:true',
  'finish:socket-undefined:true', 'finished-after:true', 'finished-before:false',
  'handler', 'nexttick-stream:true', 'socket-equal:true', 'socket-net:true',
  'writableEnded-after:true', 'writableEnded-before:false'
];

test('upstream compat-serverresponse-finished: socket, stream and finished flags', async () => {
  const native = await finishedArm(http2);
  const ours = await finishedArm(h2lean);
  assert.deepStrictEqual(native, NODE);
  assert.deepStrictEqual(ours, native);
});

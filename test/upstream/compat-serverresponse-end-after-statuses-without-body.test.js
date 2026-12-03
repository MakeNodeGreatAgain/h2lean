// Port of node's `test/parallel/test-http2-compat-serverresponse-end-after-statuses-without-body.js`
// at nodejs/node SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a (CONTRIBUTING.md §1: the upstream
// file is a scenario source, node's measured value is the expectation).
//
// Upstream scenario: three handlers answer with the status codes that must not carry a
// body (204, 205, 304) by calling `res.writeHead(status)` followed by `res.end()`. The
// client opens three requests and tears down as soon as the third response arrives.
//
// Adaptations: `common.mustCall` becomes a recorded transcript line; `common.hasCrypto` is
// irrelevant for this h2c scenario; the constants are read from `node:http2` for both arms;
// the client records each status and any body bytes, the arm waits a bounded window and
// destroys its client and server in a finally block. No generated `date` header is part of
// this transcript.
//
// Node values pinned off the running v26.12.1 binary (scratch probe with the same handler
// and client script on both stacks): the three handlers are called with 304, 205 and 204
// in that order (the upstream array is popped); each client sees the same status with an
// empty body, and the third response arrives without a following 'end' because the client
// is destroyed from the response callback.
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

const STATUS = [
  http2.constants.HTTP_STATUS_NO_CONTENT,
  http2.constants.HTTP_STATUS_RESET_CONTENT,
  http2.constants.HTTP_STATUS_NOT_MODIFIED
];

async function statusesArm(lib) {
  const lines = [];
  const push = (line) => lines.push(line);
  let handler = 0;
  const srv = lib.createServer((req, res) => {
    const status = STATUS[STATUS.length - 1 - handler++];
    push(`handler:${status}`);
    req.on('error', (err) => push(`req-error:${status}:${err.code}`));
    res.on('error', (err) => push(`res-error:${status}:${err.code}`));
    res.on('finish', () => push(`finish:${status}`));
    res.writeHead(status);
    res.end();
  });
  srv.on('error', () => {});
  let client;
  try {
    const port = await listen(srv);
    client = connect(port);
    let responses = 0;
    for (let i = 0; i < STATUS.length; i++) {
      const req = client.request();
      req.on('error', (err) => push(`cli-error:${i}:${err.code}`));
      req.on('response', (headers) => {
        push(`cli-status:${i}:${headers[':status']}`);
        if (++responses === STATUS.length) {
          client.destroy();
        }
      });
      req.setEncoding('latin1');
      req.on('data', (chunk) => push(`cli-data:${i}:${chunk}`));
      req.on('end', () => push(`cli-end:${i}`));
      req.end();
    }
    await withTimeout(new Promise((resolve) => setTimeout(resolve, 300)), 'statuses without body');
    return [...lines].sort();
  } finally {
    if (client) {
      client.destroy();
    }
    await closeServer(srv);
  }
}

const NODE = [
  'cli-end:0', 'cli-end:1', 'cli-end:2',
  'cli-status:0:304', 'cli-status:1:205', 'cli-status:2:204',
  'finish:204', 'finish:205', 'finish:304',
  'handler:204', 'handler:205', 'handler:304'
];

test('upstream end-after-statuses-without-body: end() after 204, 205 and 304', async () => {
  const native = await statusesArm(http2);
  const ours = await statusesArm(h2lean);
  assert.deepStrictEqual(native, NODE);
  assert.deepStrictEqual(ours, native);
});

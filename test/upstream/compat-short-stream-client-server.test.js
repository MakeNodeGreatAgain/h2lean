// Port of node's `test/parallel/test-http2-compat-short-stream-client-server.js` at nodejs/node
// SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a (CONTRIBUTING.md §1: the upstream file is a
// scenario source, node's measured value is the expectation).
//
// Upstream scenario: the compat handler sets `content-type: text/html` and pipes a short
// Readable that pushes 'test' and ends into the response. The client waits before attaching
// its data/end/close listeners; 'close' must not fire during that wait, and once attached
// the listeners must see status 200, the content type, the body 'test', 'end' and 'close'.
//
// Adaptations: `common.mustCall`/`mustNotCall`/`mustCallAtLeast` and the asserts become
// recorded transcript lines (an `early-close` line is the mustNotCall check, and its absence
// in the pinned transcript is the assertion); `common.hasCrypto` is irrelevant for h2c and
// `common.platformTimeout(100)` becomes a literal 100 ms delay. No generated `date` header is
// recorded. Each arm has a bounded watchdog and destroys its client and awaits
// `closeServer(srv)` in a finally block.
//
// Node values pinned off the running v26.12.1 binary (scratch probe, three runs each on both
// stacks, no variation): no `early-close`; the client sees `:status` 200, `content-type`
// 'text/html', body 'test', 'end' and 'close'; the server records only 'handler'.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { Readable } = require('node:stream');
const { listen, connect, closeServer } = require('../diff-harness');

function withTimeout(promise, label) {
  let timer;
  const guard = new Promise((_, reject) => {
    timer = setTimeout(() => reject(new Error(`timeout: ${label}`)), 6000);
  });
  return Promise.race([promise, guard]).finally(() => clearTimeout(timer));
}

async function shortStreamArm(lib) {
  const lines = [];
  const push = (line) => lines.push(line);
  let client;
  const srv = lib.createServer((req, res) => {
    push('handler');
    res.on('error', (err) => push(`res-error:${err.code}`));
    req.on('error', (err) => push(`req-error:${err.code}`));
    res.setHeader('content-type', 'text/html');
    const input = new Readable({
      read() {
        this.push('test');
        this.push(null);
      }
    });
    input.pipe(res);
  });
  srv.on('error', () => {});
  try {
    const port = await listen(srv);
    client = connect(port);
    const req = client.request();
    req.on('error', () => {});
    req.on('response', (headers) => {
      push(`cli-status:${headers[':status']}`);
      push(`cli-content-type:${headers['content-type']}`);
    });
    const notCallClose = () => push('early-close');
    req.on('close', notCallClose);
    await new Promise((resolve) => setTimeout(() => {
      req.removeListener('close', notCallClose);
      req.setEncoding('utf8');
      req.on('close', () => push('cli-close'));
      req.on('data', (chunk) => push(`cli-data:${chunk}`));
      req.on('end', () => push('cli-end'));
      resolve();
    }, 100));
    await withTimeout(new Promise((resolve) => setTimeout(resolve, 250)), 'short-stream');
    return lines.sort();
  } finally {
    if (client) {
      client.destroy();
    }
    await closeServer(srv);
  }
}

const NODE = [
  'cli-close', 'cli-content-type:text/html', 'cli-data:test', 'cli-end', 'cli-status:200',
  'handler'
];

test('upstream compat-short-stream-client-server: piped short body', async () => {
  const native = await shortStreamArm(http2);
  const ours = await shortStreamArm(h2lean);
  assert.deepStrictEqual(native, NODE);
  assert.deepStrictEqual(ours, native);
});

// Port of node's `test/parallel/test-http2-compat-serverresponse-writehead.js` at nodejs/node
// SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a (CONTRIBUTING.md §1: the upstream file is a
// scenario source, node's measured value is the expectation).
//
// Upstream scenario: the compat handler sets `foo-bar`, then `writeHead(418, {...})` must
// override it and return the response; a second `writeHead` before the headers are sent must
// throw ERR_HTTP2_HEADERS_SENT; after 'finish' a further `writeHead(300)` on the invalid
// stream must not throw. The client checks the overridden value and the 418 status, then
// ends and closes.
//
// Adaptations: `common.mustCall` and `assert.strictEqual` become recorded transcript lines
// (`writeHead-return:true` for the returned identity, `second-writeHead:<code>` and
// `late-writeHead:ok` for the caught/uncaught calls); the `date` header is never recorded;
// `common.hasCrypto` is irrelevant for h2c. The late call runs on `setImmediate` after
// 'finish', as upstream does on the next tick; each arm has a bounded watchdog and destroys
// its client and awaits `closeServer(srv)` in a finally block.
//
// Node values pinned off the running v26.12.1 binary (scratch probe, three runs each on
// both stacks, no variation): `writeHead-return:true`, `second-writeHead:ERR_HTTP2_HEADERS_SENT`,
// `res-finish`, `late-writeHead:ok`, and on the client `:status` 418, `foo-bar` 'abc123',
// 'end' and 'close'; neither side emits an 'error' event.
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

async function writeHeadArm(lib) {
  const lines = [];
  const push = (line) => lines.push(line);
  let client;
  const srv = lib.createServer((req, res) => {
    push('handler');
    res.on('error', (err) => push(`res-error:${err.code}`));
    req.on('error', (err) => push(`req-error:${err.code}`));
    res.setHeader('foo-bar', 'def456');
    const ret = res.writeHead(418, { 'foo-bar': 'abc123' });
    push(`writeHead-return:${ret === res}`);
    try {
      res.writeHead(300);
      push('second-writeHead:ok');
    } catch (err) {
      push(`second-writeHead:${err.code}`);
    }
    res.on('finish', () => {
      push('res-finish');
      setImmediate(() => {
        try {
          res.writeHead(300);
          push('late-writeHead:ok');
        } catch (err) {
          push(`late-writeHead:${err.code}`);
        }
      });
    });
    res.end();
  });
  srv.on('error', () => {});
  try {
    const port = await listen(srv);
    client = connect(port);
    const headers = {
      ':path': '/', ':method': 'GET', ':scheme': 'http', ':authority': `localhost:${port}`
    };
    const req = client.request(headers);
    req.on('error', () => {});
    req.on('response', (received) => {
      push(`cli-status:${received[':status']}`);
      push(`cli-foo-bar:${received['foo-bar']}`);
    });
    req.setEncoding('latin1');
    req.on('data', (chunk) => push(`cli-data:${chunk}`));
    req.on('end', () => push('cli-end'));
    req.on('close', () => push('cli-close'));
    req.end();
    req.resume();
    await withTimeout(new Promise((resolve) => setTimeout(resolve, 250)), 'writehead');
    return lines.sort();
  } finally {
    if (client) {
      client.destroy();
    }
    await closeServer(srv);
  }
}

const NODE = [
  'cli-close', 'cli-end', 'cli-foo-bar:abc123', 'cli-status:418', 'handler',
  'late-writeHead:ok', 'res-finish', 'second-writeHead:ERR_HTTP2_HEADERS_SENT',
  'writeHead-return:true'
];

test('upstream compat-serverresponse-writehead: override and late writeHead', async () => {
  const native = await writeHeadArm(http2);
  const ours = await writeHeadArm(h2lean);
  assert.deepStrictEqual(native, NODE);
  assert.deepStrictEqual(ours, native);
});

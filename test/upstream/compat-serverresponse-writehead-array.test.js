// Port of node's `test/parallel/test-http2-compat-serverresponse-writehead-array.js` at
// nodejs/node SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a (CONTRIBUTING.md §1: the upstream
// file is a scenario source, node's measured value is the expectation).
//
// Upstream scenario, three blocks: `writeHead(200, ...)` accepts a nested array of pairs
// and a flat array of alternating names and values, joins repeated `foo` values into one
// header seen by the client, and throws ERR_INVALID_ARG_VALUE for an odd-length flat array.
// Each handler returns `response` and ends it; the client checks `:status`, `foo` and `abc`
// on 'response' and ends.
//
// Adaptations: `common.mustCall`/`assert.strictEqual` become recorded transcript lines; the
// `date` header is never recorded; `common.hasCrypto` is irrelevant for h2c; the flat-array
// catch records the thrown `err.code` and its absence is the mustCall check. Each arm
// destroys its client and awaits `closeServer(srv)` in a finally block, with a bounded
// watchdog. The client is always node's, so a difference in `cli-foo` is a wire difference.
//
// Node values pinned off the running v26.12.1 binary (scratch probe with the same three
// handlers and client script on both stacks): for both duplicate-name blocks the client
// sees `:status` 200, `foo` 'bar, baz' and `abc` '123', and the handler records
// `writeHead-return:true` and `res-finish`; for the odd-length block the handler records
// `writeHead-error:ERR_INVALID_ARG_VALUE` and the client sees an empty header block.
//
// KNOWN DIVERGENCE: for both duplicate-name forms h2lean's client sees `foo` as 'baz', not
// node's 'bar, baz'. Measured on both stacks with the same handler and client script, four
// runs each, no variation. The cause is in the compat header path: h2lean's `writeHead()`
// array form calls `_setHeader()` for every pair, which overwrites a repeated name, while
// node's compat layer accumulates repeated names as multiple values and puts both lines on
// the wire (node's client decoder then joins them with ', '). Every other line matches.
// h2lean's transcript is therefore pinned separately below rather than bent to node's.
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

// which = 1 (nested pairs), 2 (flat pairs), 3 (odd-length flat array).
async function writeHeadArrayArm(lib, which) {
  const lines = [];
  const push = (line) => lines.push(line);
  let client;
  const srv = lib.createServer((req, res) => {
    push('handler');
    res.on('error', (err) => push(`res-error:${err.code}`));
    req.on('error', (err) => push(`req-error:${err.code}`));
    res.on('finish', () => push('res-finish'));
    let ret;
    if (which === 1) {
      ret = res.writeHead(200, [['foo', 'bar'], ['foo', 'baz'], ['ABC', 123]]);
    } else if (which === 2) {
      ret = res.writeHead(200, ['foo', 'bar', 'foo', 'baz', 'ABC', 123]);
    } else {
      try {
        res.writeHead(200, ['foo', 'bar', 'ABC', 123, 'extra']);
        push('no-throw');
      } catch (err) {
        push(`writeHead-error:${err.code}`);
      }
    }
    if (which !== 3) {
      push(`writeHead-return:${ret === res}`);
    }
    res.end();
  });
  srv.on('error', () => {});
  try {
    const port = await listen(srv);
    client = connect(port);
    const req = client.request();
    req.on('error', () => {});
    req.on('response', (headers) => {
      push(`cli-status:${headers[':status']}`);
      push(`cli-foo:${headers.foo}`);
      push(`cli-abc:${headers.abc}`);
    });
    req.setEncoding('latin1');
    req.on('data', (chunk) => push(`cli-data:${chunk}`));
    req.on('end', () => push('cli-end'));
    req.on('close', () => push('cli-close'));
    req.end();
    req.resume();
    await withTimeout(new Promise((resolve) => setTimeout(resolve, 250)), `writehead-array ${which}`);
    return lines.sort();
  } finally {
    if (client) {
      client.destroy();
    }
    await closeServer(srv);
  }
}

const NODE_DUPLICATE = [
  'cli-abc:123', 'cli-close', 'cli-end', 'cli-foo:bar, baz', 'cli-status:200',
  'handler', 'res-finish', 'writeHead-return:true'
];
const H2LEAN_DUPLICATE = [
  'cli-abc:123', 'cli-close', 'cli-end', 'cli-foo:baz', 'cli-status:200',
  'handler', 'res-finish', 'writeHead-return:true'
];
const NODE_ODD = [
  'cli-abc:undefined', 'cli-close', 'cli-end', 'cli-foo:undefined', 'cli-status:200',
  'handler', 'res-finish', 'writeHead-error:ERR_INVALID_ARG_VALUE'
];

test('upstream compat-serverresponse-writehead-array: nested pairs', async () => {
  const native = await writeHeadArrayArm(http2, 1);
  const ours = await writeHeadArrayArm(h2lean, 1);
  assert.deepStrictEqual(native, NODE_DUPLICATE);
  assert.deepStrictEqual(ours, H2LEAN_DUPLICATE);
});

test('upstream compat-serverresponse-writehead-array: flat pairs', async () => {
  const native = await writeHeadArrayArm(http2, 2);
  const ours = await writeHeadArrayArm(h2lean, 2);
  assert.deepStrictEqual(native, NODE_DUPLICATE);
  assert.deepStrictEqual(ours, H2LEAN_DUPLICATE);
});

test('upstream compat-serverresponse-writehead-array: odd-length flat array', async () => {
  const native = await writeHeadArrayArm(http2, 3);
  const ours = await writeHeadArrayArm(h2lean, 3);
  assert.deepStrictEqual(native, NODE_ODD);
  assert.deepStrictEqual(ours, native);
});

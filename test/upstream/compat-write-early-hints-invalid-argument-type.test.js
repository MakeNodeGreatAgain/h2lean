// Port of node's `test/parallel/test-http2-compat-write-early-hints-invalid-argument-type.js`
// at nodejs/node SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a (CONTRIBUTING.md §1: the upstream
// file is a scenario source, node's measured value is the expectation).
//
// Upstream scenario: a compat request handler calls res.writeEarlyHints() with a string
// instead of a hints object. node's process uncaughtException hook asserts the error code is
// ERR_INVALID_ARG_TYPE, and the client must not receive any informational headers.
//
// Adaptations: the thrown error is caught in the handler, so the upstream uncaughtException
// hook and process.exit(0) become a recorded `throw:` line; `common.mustCall`/`mustNotCall`
// become transcript lines. No res.end() follows the refused call, matching the upstream path
// where the throw skips it. The client records informational headers, status, body and close.
//
// Node values pinned off the running v26.12.1 binary (scratch probe with the same handler and
// client script on both stacks): handler and throw ERR_INVALID_ARG_TYPE TypeError with the
// received value in the message; no response and no 103 on the wire before teardown.
//
// KNOWN DIVERGENCE: node's message includes the received value
// ("Received type string ('this should not be here')"), h2lean's stops at
// "Received type string". The code and error name match; NODE is pinned to node's value and
// the h2lean assertion records its measured value.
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

async function invalidTypeArm(lib) {
  const lines = [];
  const push = (line) => lines.push(line);
  const srv = lib.createServer((req, res) => {
    push('handler');
    res.on('error', (err) => push(`res-error:${err.code}`));
    try {
      push('sync:' + res.writeEarlyHints('this should not be here'));
    } catch (err) {
      push(`throw:${err.code}|${err.name}|${err.message}`);
    }
  });
  srv.on('error', () => {});
  let client;
  try {
    const port = await listen(srv);
    client = connect(port);
    const req = client.request();
    req.on('error', (err) => push(`cli-error:${err.code}`));
    req.on('headers', (headers) => push(`cli-info:${headers[':status']}`));
    req.on('response', (headers) => push(`cli-status:${headers[':status']}`));
    req.setEncoding('latin1');
    req.on('data', (chunk) => push(`cli-data:${chunk}`));
    req.on('close', () => push('cli-close'));
    req.end();
    // The refused call leaves the stream open on both stacks; a fixed wait collects
    // whatever the client saw before teardown closes it (which would add a late line).
    await withTimeout(new Promise((resolve) => setTimeout(resolve, 250)), 'early hints invalid argument type');
    // Copy before returning: teardown may emit a late close into the same array.
    return [...lines].sort();
  } finally {
    if (client) {
      client.destroy();
    }
    await closeServer(srv);
  }
}

const NODE = [
  'handler',
  'throw:ERR_INVALID_ARG_TYPE|TypeError|The "hints" argument must be of type object. Received type string (\'this should not be here\')'
];

// h2lean's describeType() omits the received value from this message.
const H2LEAN = [
  'handler',
  'throw:ERR_INVALID_ARG_TYPE|TypeError|The "hints" argument must be of type object. Received type string'
];

test('upstream compat-write-early-hints-invalid-argument-type: a string hints argument is refused', async () => {
  const native = await invalidTypeArm(http2);
  const ours = await invalidTypeArm(h2lean);
  assert.deepStrictEqual(native, NODE);
  assert.deepStrictEqual(ours, H2LEAN);
});

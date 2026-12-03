// Port of node's `test/parallel/test-http2-compat-write-information.js` at nodejs/node
// SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a (CONTRIBUTING.md §1: the upstream file is a
// scenario source, node's measured value is the expectation).
//
// Upstream scenario: one compat handler sends two informational responses (110 with
// X-Progress, 199 with X-Custom) before ending with 200 and "done"; a second handler calls
// writeInformation with 101, 200 and '100', each of which node refuses with
// ERR_HTTP2_STATUS_INVALID, then ends with an empty 200.
//
// Adaptations: the assert.throws calls become try/catch blocks recording code, name and
// message; `common.mustCall` becomes transcript lines. The client records every informational
// status and its two custom fields, the final status, the latin1 body, end and close.
//
// Node values pinned off the running v26.12.1 binary (scratch probe with the same handler and
// client script on both stacks): happy path returns true twice, the client sees 110/199 with
// their fields and then 200 with body "done"; the three invalid statuses throw with node's
// RangeError message and the client sees only a 200. The happy path matched h2lean.
//
// KNOWN DIVERGENCE: node's invalid-status errors are RangeErrors with the message
// "Invalid status code: <code>", h2lean throws plain Errors with "invalid informational
// status code: <code>". The code matches; NODE pins node's values and the h2lean assertion
// records the measured ones.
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

async function informationArm(lib, happy) {
  const lines = [];
  const push = (line) => lines.push(line);
  const srv = lib.createServer((req, res) => {
    push('handler');
    res.on('error', (err) => push(`res-error:${err.code}`));
    if (happy) {
      try {
        push('sync1:' + res.writeInformation(110, { 'X-Progress': '50%' }));
        push('sync2:' + res.writeInformation(199, { 'X-Custom': 'one' }));
      } catch (err) {
        push(`throw:${err.code}|${err.name}|${err.message}`);
      }
      res.end('done');
    } else {
      for (const code of [101, 200, '100']) {
        try {
          push(`sync:${String(code)}:${res.writeInformation(code)}`);
        } catch (err) {
          push(`throw:${String(code)}:${err.code}|${err.name}|${err.message}`);
        }
      }
      res.end();
    }
  });
  srv.on('error', () => {});
  let client;
  try {
    const port = await listen(srv);
    client = connect(port);
    const req = client.request();
    req.on('error', (err) => push(`cli-error:${err.code}`));
    req.on('headers', (headers) => push(
      `cli-info:${headers[':status']}:${JSON.stringify(headers['x-progress'])}:${JSON.stringify(headers['x-custom'])}`));
    req.on('response', (headers) => push(`cli-status:${headers[':status']}`));
    req.setEncoding('latin1');
    let body = '';
    req.on('data', (chunk) => {
      body += chunk;
    });
    req.on('end', () => push('cli-end'));
    req.on('close', () => {
      push('cli-body:' + body);
      push('cli-close');
    });
    req.end();
    await withTimeout(closed(req), 'writeInformation');
    return [...lines].sort();
  } finally {
    if (client) {
      client.destroy();
    }
    await closeServer(srv);
  }
}

const NODE_HAPPY = [
  'cli-body:done',
  'cli-close',
  'cli-end',
  'cli-info:110:"50%":undefined',
  'cli-info:199:undefined:"one"',
  'cli-status:200',
  'handler',
  'sync1:true',
  'sync2:true'
];

const NODE_ERRORS = [
  'cli-body:',
  'cli-close',
  'cli-end',
  'cli-status:200',
  'handler',
  'throw:100:ERR_HTTP2_STATUS_INVALID|RangeError|Invalid status code: 100',
  'throw:101:ERR_HTTP2_STATUS_INVALID|RangeError|Invalid status code: 101',
  'throw:200:ERR_HTTP2_STATUS_INVALID|RangeError|Invalid status code: 200'
];

const H2LEAN_ERRORS = [
  'cli-body:',
  'cli-close',
  'cli-end',
  'cli-status:200',
  'handler',
  'throw:100:ERR_HTTP2_STATUS_INVALID|Error|invalid informational status code: 100',
  'throw:101:ERR_HTTP2_STATUS_INVALID|Error|invalid informational status code: 101',
  'throw:200:ERR_HTTP2_STATUS_INVALID|Error|invalid informational status code: 200'
];

test('upstream compat-write-information: two informational responses before the 200', async () => {
  const native = await informationArm(http2, true);
  const ours = await informationArm(h2lean, true);
  assert.deepStrictEqual(native, NODE_HAPPY);
  assert.deepStrictEqual(ours, native);
});

test('upstream compat-write-information: invalid informational statuses are refused', async () => {
  const native = await informationArm(http2, false);
  const ours = await informationArm(h2lean, false);
  assert.deepStrictEqual(native, NODE_ERRORS);
  assert.deepStrictEqual(ours, H2LEAN_ERRORS);
});

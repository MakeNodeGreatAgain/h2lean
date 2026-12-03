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
// Measured on 22.23.5, 24.22.3 and 26.12.1 in the same session: node 22's compat response has
// no writeInformation method at all (typeof undefined in internal/http2/compat.js), so both
// handlers only record the TypeError and no informational block reaches the client. From 24 the
// method exists and the three invalid statuses are refused with ERR_HTTP2_STATUS_INVALID. The
// node arm follows that measured 22->24 boundary; h2lean keeps the v26 verdict on every major.
// Three runs per binary produced identical transcripts, so the node 22 verdict is pinned rather
// than skipped.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, connect, closeServer } = require('../diff-harness');
const { NODE_MAJOR } = require('../node-version');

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

// node 22.23.5: no writeInformation method, so only the TypeErrors are recorded.
const NODE_HAPPY_BEFORE_24 = [
  'cli-body:done',
  'cli-close',
  'cli-end',
  'cli-status:200',
  'handler',
  'throw:undefined|TypeError|res.writeInformation is not a function'
];
const NODE_ERRORS_BEFORE_24 = [
  'cli-body:',
  'cli-close',
  'cli-end',
  'cli-status:200',
  'handler',
  'throw:100:undefined|TypeError|res.writeInformation is not a function',
  'throw:101:undefined|TypeError|res.writeInformation is not a function',
  'throw:200:undefined|TypeError|res.writeInformation is not a function'
];
const NODE_HAPPY_EXPECTED = NODE_MAJOR >= 24 ? NODE_HAPPY : NODE_HAPPY_BEFORE_24;
const NODE_ERRORS_EXPECTED = NODE_MAJOR >= 24 ? NODE_ERRORS : NODE_ERRORS_BEFORE_24;

test('upstream compat-write-information: two informational responses before the 200', async () => {
  const native = await informationArm(http2, true);
  const ours = await informationArm(h2lean, true);
  assert.deepStrictEqual(native, NODE_HAPPY_EXPECTED,
    'read off the running binary; node 22 has no writeInformation method');
  assert.deepStrictEqual(ours, NODE_HAPPY, 'h2lean follows v26.12.1 on every major');
  if (NODE_MAJOR >= 24) {
    assert.deepStrictEqual(ours, native);
  } else {
    assert.notDeepStrictEqual(ours, native,
      'node 22 sends no informational blocks; h2lean keeps the v26 verdict');
  }
});

test('upstream compat-write-information: invalid informational statuses are refused', async () => {
  const native = await informationArm(http2, false);
  const ours = await informationArm(h2lean, false);
  assert.deepStrictEqual(native, NODE_ERRORS_EXPECTED,
    'read off the running binary; node 22 has no writeInformation method');
  assert.deepStrictEqual(ours, NODE_ERRORS, 'h2lean follows v26.12.1 on every major');
  if (NODE_MAJOR >= 24) {
    assert.deepStrictEqual(ours, native);
  } else {
    assert.notDeepStrictEqual(ours, native,
      'node 22 reports a missing method instead of the status error; h2lean keeps the v26 verdict');
  }
});

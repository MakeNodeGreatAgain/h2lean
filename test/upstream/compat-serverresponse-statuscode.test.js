// Port of node's `test/parallel/test-http2-compat-serverresponse-statuscode.js` at nodejs/node
// SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a (CONTRIBUTING.md §1: the upstream file is a
// scenario source, node's measured value is the expectation).
//
// Upstream scenario: a compat handler checks that response.statusCode starts at 200,
// assigns 200/300/400/500 successfully, and asserts that assigning 100, 99 and 600 throws;
// the client reads the response and closes the session on 'end'.
//
// Adaptations: `common.hasCrypto`/`skip` are dropped and `common.mustCall` becomes recorded
// transcript lines. Every assignment is wrapped so its throw (or an unexpected success) is
// recorded, and the value after each assignment is recorded too, so a failed assignment
// that changes state cannot pass silently. The round trip uses listen() port 0, a bounded
// watchdog and teardown in finally, with error sinks on both sides.
//
// Node values pinned off the running v26.12.1 binary (scratch probe with the same handler
// and client script on both stacks): default 200; 200/300/400/500 assign without throwing;
// 100 throws ERR_HTTP2_INFO_STATUS_NOT_ALLOWED/RangeError, 99 and 600 throw
// ERR_HTTP2_STATUS_INVALID/RangeError; the value stays 500 after each failed assignment;
// the client sees :status 500, 'end' and 'close', and the response emits 'finish'.
//
// KNOWN DIVERGENCE: node throws RangeError with capitalised messages ("Informational
// status codes cannot be used", "Invalid status code: N"); h2lean's shared `err()` helper
// throws a plain Error with lowercase messages and the same `code`. The H2LEAN constant
// below pins the measured h2lean transcript. The status codes, the error codes, the state
// after a failed assignment and the wire-visible :status agree on both stacks.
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

function attempt(fn, label, push) {
  try {
    fn();
    push(`${label}:NO-THROW`);
  } catch (err) {
    push(`${label}:${err.code}:${err.name}:${err.message}`);
  }
}

async function statusCodeArm(lib) {
  const lines = [];
  const push = (line) => lines.push(line);
  const srv = lib.createServer((req, res) => {
    push(`default:${res.statusCode}`);
    for (const code of [200, 300, 400, 500]) {
      attempt(() => {
        res.statusCode = code;
      }, `ok:${code}`, push);
      push(`value:${res.statusCode}`);
    }
    for (const code of [100, 99, 600]) {
      attempt(() => {
        res.statusCode = code;
      }, `throw:${code}`, push);
      push(`value:${res.statusCode}`);
    }
    res.on('finish', () => push('res-finish'));
    res.on('error', (err) => push(`res-error:${err.code}`));
    res.end();
  });
  srv.on('error', () => {});
  let client;
  try {
    const port = await listen(srv);
    client = connect(port);
    const req = client.request();
    req.on('response', (headers) => push(`cli-status:${headers[':status']}`));
    req.on('end', () => {
      push('cli-end');
      client.close();
    });
    req.on('close', () => push('cli-close'));
    req.on('error', (err) => push(`cli-error:${err.code}`));
    req.resume();
    req.end();
    await withTimeout(new Promise((resolve) => setTimeout(resolve, 250)), 'compat statuscode');
    return lines.sort();
  } finally {
    if (client) {
      client.destroy();
    }
    await closeServer(srv);
  }
}

const NODE = [
  'cli-close', 'cli-end', 'cli-status:500', 'default:200',
  'ok:200:NO-THROW', 'ok:300:NO-THROW', 'ok:400:NO-THROW', 'ok:500:NO-THROW',
  'res-finish',
  'throw:100:ERR_HTTP2_INFO_STATUS_NOT_ALLOWED:RangeError:Informational status codes cannot be used',
  'throw:600:ERR_HTTP2_STATUS_INVALID:RangeError:Invalid status code: 600',
  'throw:99:ERR_HTTP2_STATUS_INVALID:RangeError:Invalid status code: 99',
  'value:200', 'value:300', 'value:400', 'value:500', 'value:500', 'value:500', 'value:500'
];

const H2LEAN = [
  'cli-close', 'cli-end', 'cli-status:500', 'default:200',
  'ok:200:NO-THROW', 'ok:300:NO-THROW', 'ok:400:NO-THROW', 'ok:500:NO-THROW',
  'res-finish',
  'throw:100:ERR_HTTP2_INFO_STATUS_NOT_ALLOWED:Error:informational status codes cannot be set on statusCode',
  'throw:600:ERR_HTTP2_STATUS_INVALID:Error:invalid status code: 600',
  'throw:99:ERR_HTTP2_STATUS_INVALID:Error:invalid status code: 99',
  'value:200', 'value:300', 'value:400', 'value:500', 'value:500', 'value:500', 'value:500'
];

test('upstream compat-serverresponse-statuscode: statusCode assignment rules', async () => {
  const native = await statusCodeArm(http2);
  const ours = await statusCodeArm(h2lean);
  assert.deepStrictEqual(native, NODE);
  assert.deepStrictEqual(ours, H2LEAN);
});

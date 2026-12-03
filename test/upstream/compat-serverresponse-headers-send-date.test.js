// Port of node's `test/parallel/test-http2-compat-serverresponse-headers-send-date.js` at
// nodejs/node SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a (CONTRIBUTING.md §1: the upstream
// file is a scenario source, node's measured value is the expectation).
//
// Upstream scenario: a compat handler sets sendDate=false, writes a 200 response and ends it;
// the client checks that neither a 'Date' nor a 'date' header is present on the response,
// then closes the session and the server when the stream ends.
//
// Adaptations: common.mustCall() assertions become recorded transcript lines; only the
// presence booleans are recorded, never a generated date value; the session close is left to
// teardown in finally; the arm has a watchdog, error sinks and one cleanup path.
//
// Node values pinned off the running v26.12.1 binary (scratch probe with the same handler
// and client script on both stacks): handler, sendDate false in the handler, response status
// 200, neither 'Date' nor 'date' in the received headers, and the client's 'end'; no error.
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

async function sendDateArm(lib) {
  const lines = [];
  const push = (line) => lines.push(line);
  const srv = lib.createServer((req, res) => {
    push('handler');
    res.sendDate = false;
    push(`sendDate:${res.sendDate}`);
    res.writeHead(200);
    res.end();
    res.on('error', (err) => push(`res-error:${err.code || err.name}`));
    req.on('error', (err) => push(`req-error:${err.code || err.name}`));
  });
  srv.on('error', () => {});
  let client;
  try {
    const port = await listen(srv);
    client = connect(port);
    const req = client.request();
    req.on('error', () => push('cli-error'));
    req.on('response', (headers) => {
      push(`cli-status:${headers[':status']}`);
      push(`Date-in:${'Date' in headers}`);
      push(`date-in:${'date' in headers}`);
    });
    req.on('end', () => push('cli-end'));
    req.setEncoding('latin1');
    req.resume();
    req.end();
    await withTimeout(new Promise((resolve) => setTimeout(resolve, 200)), 'send date');
    return lines.sort();
  } finally {
    if (client) {
      client.destroy();
    }
    await closeServer(srv);
  }
}

const NODE = [
  'Date-in:false', 'cli-end', 'cli-status:200', 'date-in:false', 'handler', 'sendDate:false'
];

test('upstream compat-serverresponse-headers-send-date: sendDate=false suppresses the generated header', async () => {
  const native = await sendDateArm(http2);
  const ours = await sendDateArm(h2lean);
  assert.deepStrictEqual(native, NODE);
  assert.deepStrictEqual(ours, native);
});

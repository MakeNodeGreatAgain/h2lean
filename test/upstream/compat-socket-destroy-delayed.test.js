// Port of node's `test/parallel/test-http2-compat-socket-destroy-delayed.js`
// at nodejs/node SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a (CONTRIBUTING.md §1: the
// upstream file is a scenario source, node's measured value is the expectation).
//
// Upstream scenario: a compat server ends the response with a body and destroys `req.socket`
// from a setImmediate; the client accepts either the body reaching it or a reset, and checks
// that the delayed destroy does not crash the process.
//
// Adaptations: `common.mustCall` becomes recorded transcript lines; the client records the status,
// body, error code and rstCode it actually observed rather than ignoring them; every arm is
// bounded by a watchdog and destroys its client and server in a finally block.
//
// Node values pinned off the running v26.12.1 binary (scratch probe with the same handler and
// client script on both stacks): the response byte reaches the client with status 200 and no
// reset before the proxy socket emits 'close'; the delayed destroy reports `destroyed === true`.
// The upstream comment allows either body or a reset, but five consecutive probes on this binary
// all took the body-delivered path, so that measured outcome is what is pinned here.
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

async function delayedDestroyArm(lib) {
  const lines = [];
  const push = (line) => lines.push(line);
  let finish;
  const done = new Promise((resolve) => {
    finish = resolve;
  });
  const srv = lib.createServer((req, res) => {
    push('handler');
    res.on('error', (e) => push(`res-error:${e.code}`));
    req.on('error', (e) => push(`req-error:${e.code}`));
    req.socket.on('close', () => push('socket-close'));
    res.end('hello');
    setImmediate(() => {
      push('socket-destroy-called');
      req.socket.destroy();
      push(`socket-destroyed:${req.socket.destroyed}`);
    });
  });
  srv.on('error', () => {});
  srv.on('session', (session) => session.on('error', () => {}));
  let client;
  try {
    const port = await listen(srv);
    client = connect(port);
    const req = client.request({ ':path': '/', ':method': 'get' });
    let status = 'none';
    let body = '';
    let err = 'none';
    req.once('response', (headers) => {
      status = headers[':status'];
      req.setEncoding('latin1');
      req.on('data', (chunk) => {
        body += chunk;
      });
    });
    req.on('error', (e) => {
      err = e.code || e.name;
    });
    req.on('close', () => {
      push(`cli-close:status=${status}:body=${body}:err=${err}:rst=${req.rstCode}`);
      finish();
    });
    req.end();
    await withTimeout(done, 'delayed socket destroy');
    await new Promise((resolve) => setTimeout(resolve, 100));
    return lines.sort();
  } finally {
    if (client) {
      client.destroy();
    }
    await closeServer(srv);
  }
}

const NODE = [
  'cli-close:status=200:body=hello:err=none:rst=0', 'handler', 'socket-close',
  'socket-destroy-called', 'socket-destroyed:true'
];

test('upstream compat socket destroy via setImmediate: no crash', async () => {
  const native = await delayedDestroyArm(http2);
  const ours = await delayedDestroyArm(h2lean);
  assert.deepStrictEqual(native, NODE);
  assert.deepStrictEqual(ours, native);
});

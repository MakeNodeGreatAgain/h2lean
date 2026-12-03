// Port of node's `test/parallel/test-http2-compat-serverresponse-headers-after-destroy.js` at
// nodejs/node SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a (CONTRIBUTING.md §1: the upstream
// file is a scenario source, node's measured value is the expectation).
//
// Upstream scenario: a compat handler destroys the response before any headers are sent; on
// the response's 'close' it checks headersSent is false and calls setHeader()/removeHeader(),
// then repeats both calls on the next tick and closes the server. The client keeps an error
// sink, closes on the request's 'close', ends and resumes the request.
//
// Adaptations: common.mustCall() becomes recorded transcript lines; a helper records whether
// setHeader()/removeHeader() throw; the server close in the next tick is left to closeServer()
// in finally; error sinks record any error code. The arm has a watchdog and one cleanup path.
// No generated date header is part of the transcript.
//
// Node values pinned off the running v26.12.1 binary (scratch probe with the same handler
// and client script on both stacks): handler, response 'close' with headersSent=false,
// setHeader()/removeHeader() succeeding both on 'close' and on the next tick, and a client
// request 'close'. Neither side emits an 'error'.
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

function attempt(fn) {
  try {
    fn();
    return 'ok';
  } catch (err) {
    return err.code || err.name;
  }
}

function setAndRemove(res) {
  res.setHeader('test', 'value');
  res.removeHeader('test', 'value');
}

async function headersAfterDestroyArm(lib) {
  const lines = [];
  const push = (line) => lines.push(line);
  const srv = lib.createServer((req, res) => {
    push('handler');
    res.on('close', () => {
      push('res-close');
      push(`close-hs:${res.headersSent}`);
      push(`close-set:${attempt(() => setAndRemove(res))}`);
      process.nextTick(() => {
        push(`tick-set:${attempt(() => setAndRemove(res))}`);
      });
    });
    res.on('error', (err) => push(`res-error:${err.code || err.name}`));
    req.on('error', (err) => push(`req-error:${err.code || err.name}`));
    res.destroy();
  });
  srv.on('error', () => {});
  let client;
  try {
    const port = await listen(srv);
    client = connect(port);
    const req = client.request();
    req.on('error', () => push('cli-error'));
    req.on('close', () => push('cli-close'));
    req.setEncoding('latin1');
    req.resume();
    req.end();
    await withTimeout(new Promise((resolve) => setTimeout(resolve, 200)), 'headers after destroy');
    return lines.sort();
  } finally {
    if (client) {
      client.destroy();
    }
    await closeServer(srv);
  }
}

const NODE = [
  'cli-close', 'close-hs:false', 'close-set:ok', 'handler', 'res-close', 'tick-set:ok'
];

test('upstream compat-serverresponse-headers-after-destroy: header methods after a destroyed response', async () => {
  const native = await headersAfterDestroyArm(http2);
  const ours = await headersAfterDestroyArm(h2lean);
  assert.deepStrictEqual(native, NODE);
  assert.deepStrictEqual(ours, native);
});

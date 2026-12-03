// Port of node's `test/parallel/test-http2-compat-serverresponse-flushheaders.js` at nodejs/node
// SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a (CONTRIBUTING.md §1: the upstream file is a
// scenario source, node's measured value is the expectation).
//
// Upstream scenario: the compat handler checks headersSent and its _header alias are false,
// calls flushHeaders() twice, then asserts writeHead() throws ERR_HTTP2_HEADERS_SENT; on
// 'finish' it closes the server and calls flushHeaders() again on the next tick. The client
// checks no foo-bar header arrived, that the status is 200, ends the response from its
// 'response' event and closes on 'end'.
//
// Adaptations: common.mustCall() assertions become recorded transcript lines; assert.throws()
// becomes an attempt() helper that records the thrown code; the server close in 'finish'
// is left to closeServer() in finally; the arm has a watchdog, error sinks and one cleanup
// path. Generated date headers are never part of the transcript.
//
// Node values pinned off the running v26.12.1 binary (scratch probe with the same handler
// and client script on both stacks): hs-before=false and alias-before=false; after flushHeaders
// both are true; a second flushHeaders and a post-finish flushHeaders are both no-ops;
// writeHead(400) throws ERR_HTTP2_HEADERS_SENT; finish is seen with headersSent=true; the
// client sees status 200, no foo-bar header and 'end', with no error on either side.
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

async function flushHeadersArm(lib) {
  const lines = [];
  const push = (line) => lines.push(line);
  let serverResponse;
  const srv = lib.createServer((req, res) => {
    push('handler');
    serverResponse = res;
    push(`hs-before:${res.headersSent}`);
    push(`alias-before:${res._header}`);
    attempt(() => res.flushHeaders());
    push(`hs-after:${res.headersSent}`);
    push(`alias-after:${res._header}`);
    push(`flush-again:${attempt(() => res.flushHeaders())}`);
    push(`writeHead:${attempt(() => res.writeHead(400, { 'foo-bar': 'abc123' }))}`);
    res.on('finish', () => {
      push('finish');
      push(`hs-finish:${res.headersSent}`);
      process.nextTick(() => {
        push(`flush-after-finish:${attempt(() => serverResponse.flushHeaders())}`);
      });
    });
    res.on('error', (err) => push(`res-error:${err.code || err.name}`));
    req.on('error', (err) => push(`req-error:${err.code || err.name}`));
  });
  srv.on('error', () => {});
  let client;
  try {
    const port = await listen(srv);
    client = connect(port);
    const req = client.request();
    req.on('error', () => {});
    req.on('response', (headers) => {
      push(`cli-status:${headers[':status']}`);
      push(`cli-foo:${headers['foo-bar']}`);
      serverResponse.end();
    });
    req.on('end', () => push('cli-end'));
    req.setEncoding('latin1');
    req.resume();
    req.end();
    await withTimeout(new Promise((resolve) => setTimeout(resolve, 200)), 'flush headers');
    return lines.sort();
  } finally {
    if (client) {
      client.destroy();
    }
    await closeServer(srv);
  }
}

const NODE = [
  'alias-after:true', 'alias-before:false', 'cli-end', 'cli-foo:undefined', 'cli-status:200',
  'finish', 'flush-after-finish:ok', 'flush-again:ok', 'handler', 'hs-after:true',
  'hs-before:false', 'hs-finish:true', 'writeHead:ERR_HTTP2_HEADERS_SENT'
];

test('upstream compat-serverresponse-flushheaders: flushHeaders before and after headers are sent', async () => {
  const native = await flushHeadersArm(http2);
  const ours = await flushHeadersArm(h2lean);
  assert.deepStrictEqual(native, NODE);
  assert.deepStrictEqual(ours, native);
});

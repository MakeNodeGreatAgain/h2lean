// Port of node's `test/parallel/test-http2-compat-serverresponse-write.js` at nodejs/node
// SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a (CONTRIBUTING.md §1: the upstream file is a
// scenario source, node's measured value is the expectation).
//
// Upstream scenario, three blocks: (a) a compat response writes a body, the underlying
// stream is locally closed with code 0, and further writes must call back with
// ERR_HTTP2_INVALID_STREAM and return false; (b) writing after `res.end()` must call back
// with ERR_STREAM_WRITE_AFTER_END; (c) writing after `res.destroy()` must return false and
// never invoke the callback.
//
// Adaptations: `common.mustCall`/`mustNotCall` and the error-code asserts become recorded
// transcript lines (`writeN-cb:<code>` records the error handed to the callback, and an
// absent `unexpected-cb` line is the mustNotCall check); `common.hasCrypto` is irrelevant
// for these h2c scenarios; each arm destroys its client and awaits `closeServer(srv)` in a
// finally block, with a bounded watchdog. No generated `date` header is compared.
//
// Node values pinned off the running v26.12.1 binary (scratch probe with the same three
// handlers and client script on both stacks): block (a) records a successful first write
// and callback, the stream-close callback, then ERR_HTTP2_INVALID_STREAM for both later
// callbacks and false for the last return value; block (b) records
// ERR_STREAM_WRITE_AFTER_END; block (c) records only a false return and no callback.
// Neither side reports an 'error' event in any of the three blocks.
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

// which = 1 (stream closed), 2 (ended), 3 (destroyed).
async function writeArm(lib, which) {
  const lines = [];
  const push = (line) => lines.push(line);
  let client;
  const srv = lib.createServer((req, res) => {
    push('handler');
    res.on('error', (err) => push(`res-error:${err.code}`));
    req.on('error', (err) => push(`req-error:${err.code}`));
    if (which === 1) {
      const ret = res.write('muahaha', 'utf8', (err) => push(`write0-cb:${err ? err.code : 'ok'}`));
      push(`write0-ret:${ret}`);
      res.stream.close(0, () => {
        push('stream-close-cb');
        res.write('muahaha', (err) => {
          push(`write1-cb:${err ? err.code : 'ok'}`);
          const next = res.write('muahaha', (err2) => push(`write2-cb:${err2 ? err2.code : 'ok'}`));
          push(`write2-ret:${next}`);
          client.destroy();
        });
      });
    } else if (which === 2) {
      res.end();
      res.write('asd', (err) => {
        push(`write-after-end:${err ? err.code : 'ok'}`);
        client.destroy();
      });
    } else {
      res.destroy();
      const ret = res.write('asd', () => push('unexpected-cb'));
      push(`write-after-destroy-ret:${ret}`);
      client.destroy();
    }
  });
  srv.on('error', () => {});
  try {
    const port = await listen(srv);
    client = connect(port);
    const req = client.request();
    req.on('error', () => {});
    req.on('response', (headers) => push(`cli-status:${headers[':status']}`));
    req.setEncoding('latin1');
    req.on('data', (chunk) => push(`cli-data:${chunk}`));
    req.on('end', () => push('cli-end'));
    req.on('close', () => push('cli-close'));
    await withTimeout(new Promise((resolve) => setTimeout(resolve, 250)), `write ${which}`);
    return lines.sort();
  } finally {
    if (client) {
      client.destroy();
    }
    await closeServer(srv);
  }
}

const AFTER_CLOSE = [
  'cli-close', 'cli-end', 'handler', 'stream-close-cb', 'write0-cb:ok', 'write0-ret:true',
  'write1-cb:ERR_HTTP2_INVALID_STREAM', 'write2-cb:ERR_HTTP2_INVALID_STREAM', 'write2-ret:false'
];
const AFTER_END = ['cli-close', 'cli-end', 'handler', 'write-after-end:ERR_STREAM_WRITE_AFTER_END'];
const AFTER_DESTROY = ['cli-close', 'cli-end', 'handler', 'write-after-destroy-ret:false'];

test('upstream compat-serverresponse-write: writing after the stream is closed', async () => {
  const native = await writeArm(http2, 1);
  const ours = await writeArm(h2lean, 1);
  assert.deepStrictEqual(native, AFTER_CLOSE);
  assert.deepStrictEqual(ours, native);
});

test('upstream compat-serverresponse-write: writing after the response is ended', async () => {
  const native = await writeArm(http2, 2);
  const ours = await writeArm(h2lean, 2);
  assert.deepStrictEqual(native, AFTER_END);
  assert.deepStrictEqual(ours, native);
});

test('upstream compat-serverresponse-write: writing after the response is destroyed', async () => {
  const native = await writeArm(http2, 3);
  const ours = await writeArm(h2lean, 3);
  assert.deepStrictEqual(native, AFTER_DESTROY);
  assert.deepStrictEqual(ours, native);
});

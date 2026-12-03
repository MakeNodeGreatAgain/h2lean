// Port of node's `test/parallel/test-http2-compat-serverresponse-destroy.js` at nodejs/node
// SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a (CONTRIBUTING.md §1: the upstream file is a
// scenario source, node's measured value is the expectation).
//
// Upstream scenario: three requests hit a compat handler that calls `res.destroy()` before
// answering, then calls it again from the response's 'close' event and once more on the
// next tick. The first request has no error argument; the other two pass a string and an
// Error, and the client is expected to see RST(NO_ERROR) for the first stream and an
// internal-error reset for the other two, while the server response itself reports no
// 'error'.
//
// Adaptations: `common.mustCall`/`mustNotCall`/`expectsError` become recorded transcript
// lines (including the client's error code and message); `common.hasCrypto` is irrelevant
// for these h2c scenarios; `Countdown` becomes a fixed bounded wait; the arm destroys its
// client and server in a finally block. No generated `date` header is part of this
// transcript.
//
// Node values pinned off the running v26.12.1 binary (scratch probe with the same handler
// and client script on both stacks): all three handlers run and their responses emit only
// 'close'; the client sees no 'response' at all. The root stream reports an 'end' rather
// than the ERR_HTTP2_STREAM_ABORTED that the upstream source expects, and the two /error
// streams report ERR_HTTP2_STREAM_ERROR with 'Stream closed with error code
// NGHTTP2_INTERNAL_ERROR'. Every stream then reports 'close'. h2lean matches this exactly.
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

async function destroyArm(lib) {
  const lines = [];
  const push = (line) => lines.push(line);
  const errors = ['test-error', new Error('test')];
  let handler = 0;
  const srv = lib.createServer((req, res) => {
    const label = handler === 0 ? 'root' : `error${handler}`;
    handler++;
    push(`handler:${label}:${req.url}`);
    let nextError;
    if (req.url !== '/') {
      nextError = errors.shift();
    }
    req.on('error', (err) => push(`req-error:${label}:${err.code}`));
    res.on('error', (err) => push(`res-error:${label}:${err.code}`));
    res.on('close', () => {
      push(`res-close:${label}`);
      res.destroy(nextError);
      process.nextTick(() => res.destroy(nextError));
    });
    res.destroy(nextError);
  });
  srv.on('error', () => {});
  let client;
  try {
    const port = await listen(srv);
    client = connect(port);
    const paths = [undefined, '/error', '/error'];
    paths.forEach((path, i) => {
      const label = i === 0 ? 'root' : `error${i}`;
      const req = path === undefined ? client.request() : client.request({ ':path': path });
      req.on('error', (err) => {
        push(`cli-error:${label}:${err.code}`);
        push(`cli-error-msg:${label}:${err.message}`);
      });
      req.on('response', (headers) => push(`cli-status:${label}:${headers[':status']}`));
      req.on('end', () => push(`cli-end:${label}`));
      req.on('close', () => push(`cli-close:${label}`));
      req.resume();
    });
    await withTimeout(new Promise((resolve) => setTimeout(resolve, 300)), 'compat response destroy');
    return [...lines].sort();
  } finally {
    if (client) {
      client.destroy();
    }
    await closeServer(srv);
  }
}

const NODE = [
  'cli-close:error1', 'cli-close:error2', 'cli-close:root', 'cli-end:root',
  'cli-error-msg:error1:Stream closed with error code NGHTTP2_INTERNAL_ERROR',
  'cli-error-msg:error2:Stream closed with error code NGHTTP2_INTERNAL_ERROR',
  'cli-error:error1:ERR_HTTP2_STREAM_ERROR', 'cli-error:error2:ERR_HTTP2_STREAM_ERROR',
  'handler:error1:/error', 'handler:error2:/error', 'handler:root:/',
  'res-close:error1', 'res-close:error2', 'res-close:root'
];

test('upstream compat-serverresponse-destroy: destroying the response resets the streams', async () => {
  const native = await destroyArm(http2);
  const ours = await destroyArm(h2lean);
  assert.deepStrictEqual(native, NODE);
  assert.deepStrictEqual(ours, native);
});

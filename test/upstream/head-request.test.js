// Port of node's `test/parallel/test-http2-head-request.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: the client sends a HEAD request; the server checks the :method it
// received, responds 200 and then writes a body. Because the request method is HEAD node has
// already closed the writable side of the stream, so `write()` emits
// ERR_STREAM_WRITE_AFTER_END on the server stream. The client sees the response HEADERS with
// the END_STREAM flag set (flags 5), no data and a normal 'end'.
//
// Adaptations: `common.expectsError` becomes a recorded { name, code, message } fact,
// `common.mustCall`/`mustNotCall` become recorded facts and assertions, `common.hasCrypto` is
// irrelevant for h2c, and `localhost` becomes the harness's fixed 127.0.0.1 loopback port.
// The same script runs against node:http2 and against h2lean with each stack's own client;
// the constants are read from that stack's own `constants` re-export. The generated `date`
// header is not read. Stream/server/client errors are sunk, the client is destroyed and the
// server closed in a finally block, and every wait is bounded.
//
// Node values pinned (read off the running v26.12.1 binary): method HEAD, status 200, flags
// 5 (END_STREAM), the stream error is { name: 'Error', code: 'ERR_STREAM_WRITE_AFTER_END',
// message: 'write after end' }, the client reads zero data chunks and 'end' fires, with no
// session or client error.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

function withTimeout(promise, label) {
  let timer;
  const guard = new Promise((_, reject) => {
    timer = setTimeout(() => reject(new Error(`timeout: ${label}`)), 6000);
    timer.unref();
  });
  return Promise.race([promise, guard]).finally(() => clearTimeout(timer));
}

async function headRequestArm(lib) {
  const {
    HTTP2_HEADER_PATH, HTTP2_HEADER_METHOD, HTTP2_HEADER_STATUS, HTTP2_METHOD_HEAD
  } = lib.constants;
  const facts = {
    method: null, status: null, flags: null, streamError: null,
    chunks: null, ended: false, error: null
  };
  const fail = (err) => {
    if (facts.error === null) {
      facts.error = err.code || err.message;
    }
  };
  const srv = lib.createServer();
  let markStreamError;
  const streamError = new Promise((resolve) => {
    markStreamError = resolve;
  });
  srv.on('stream', (stream, headers) => {
    facts.method = headers[HTTP2_HEADER_METHOD];
    stream.on('error', (err) => {
      facts.streamError = { name: err.name, code: err.code, message: err.message };
      markStreamError();
    });
    stream.respond({ [HTTP2_HEADER_STATUS]: 200 });
    stream.write('data');
  });
  srv.on('error', fail);
  const port = await listen(srv);
  const client = lib.connect(`http://127.0.0.1:${port}`);
  client.on('error', fail);
  try {
    const req = client.request({
      [HTTP2_HEADER_METHOD]: HTTP2_METHOD_HEAD,
      [HTTP2_HEADER_PATH]: '/'
    });
    req.on('error', fail);
    req.on('response', (h, flags) => {
      facts.status = h[HTTP2_HEADER_STATUS];
      facts.flags = flags;
    });
    const chunks = [];
    req.on('data', (chunk) => chunks.push(chunk));
    req.on('end', () => {
      facts.ended = true;
      facts.chunks = chunks;
    });
    await withTimeout(Promise.all([
      streamError,
      new Promise((resolve) => req.once('close', resolve))
    ]), 'head-request close');
    if (facts.chunks === null) {
      facts.chunks = chunks;
    }
  } finally {
    client.destroy();
    await closeServer(srv);
  }
  return facts;
}

test('upstream head-request: HEAD ends the stream and a later write errors', async () => {
  const node = await headRequestArm(http2);
  const ours = await headRequestArm(h2lean);
  assert.deepStrictEqual(node, {
    method: 'HEAD',
    status: 200,
    flags: 5,
    streamError: {
      name: 'Error',
      code: 'ERR_STREAM_WRITE_AFTER_END',
      message: 'write after end'
    },
    chunks: [],
    ended: true,
    error: null
  }, 'all values were read off the running v26.12.1 binary');
  assert.deepStrictEqual(ours, node);
});

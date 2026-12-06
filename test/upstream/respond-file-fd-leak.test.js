// Port of node's `test/parallel/test-http2-respond-file-fd-leak.js` at
// nodejs/node SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: respondWithFile() is called with an invalid ':method'
// pseudoheader. Header preparation fails before any bytes are sent, so the
// stack must close the descriptor it opened for the file; upstream instruments
// fs.close and asserts it ran once before the stream closed, while the client
// sees the stream error. The second case here sends many such requests on one
// session so the close-per-failed-response rule is observable without relying
// on memory accounting or a process-wide file-descriptor limit.
//
// Adaptations: `common.mustCall`, expectsError and fixtures/ are replaced by
// recorded facts and a generated file; `localhost` becomes a loopback port.
// The fs.close instrumentation is installed around each arm and restored in
// finally, so it cannot leak into another test. Each request wait is bounded,
// clients are destroyed and servers closed in finally, and error sinks are
// installed on both sides. Generated `date` headers never appear in a failed
// response and are not part of the comparison.
//
// Node values pinned (read off the running v26.12.1 binary with
// out/probe-respond-file.js): the stream error is TypeError/
// ERR_HTTP2_INVALID_PSEUDOHEADER '":method" is an invalid pseudoheader or is
// used incorrectly'; the client error is Error/ERR_HTTP2_STREAM_ERROR
// "Stream closed with error code NGHTTP2_INTERNAL_ERROR"; fs.close is called
// exactly once per failed response (one call for one request, 40 for 40), with
// 40 ERR_HTTP2_INVALID_PSEUDOHEADER stream errors and no session errors in the
// repeat case. h2lean recorded the same facts in the same session.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

const DATA = Buffer.from('a file with enough bytes to be sent\n');
const INVALID_HEADERS = {
  ':method': 'GET', 'content-type': 'text/plain'
};
const STREAM_ERROR = {
  name: 'TypeError',
  code: 'ERR_HTTP2_INVALID_PSEUDOHEADER',
  message: '":method" is an invalid pseudoheader or is used incorrectly'
};
const CLIENT_ERROR = {
  name: 'Error',
  code: 'ERR_HTTP2_STREAM_ERROR',
  message: 'Stream closed with error code NGHTTP2_INTERNAL_ERROR'
};

function errorFact(err) {
  return err === null || err === undefined ? null : {
    name: err.name, code: err.code, message: err.message
  };
}

function observe(client) {
  return new Promise((resolve, reject) => {
    const facts = { error: null, close: false };
    const req = client.request();
    const timer = setTimeout(() => reject(new Error('timeout: fd-leak request')), 6000);
    req.on('error', (err) => {
      facts.error = errorFact(err);
    });
    req.on('close', () => {
      facts.close = true;
      clearTimeout(timer);
      resolve(facts);
    });
    req.end();
  });
}

async function arm(impl, count) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'h2-up-rfdleak-'));
  const file = path.join(dir, 'file');
  fs.writeFileSync(file, DATA);
  const facts = { streamErrors: [], closeCalls: 0, errors: [] };
  const originalClose = fs.close;
  fs.close = function countedClose(...args) {
    facts.closeCalls++;
    return originalClose.apply(this, args);
  };
  const srv = impl.createServer();
  srv.on('error', (err) => facts.errors.push(`server:${errorFact(err)}`));
  srv.on('stream', (stream) => {
    stream.on('error', (err) => facts.streamErrors.push(errorFact(err)));
    stream.respondWithFile(file, INVALID_HEADERS);
  });
  let client;
  try {
    const port = await listen(srv);
    client = impl.connect(`http://127.0.0.1:${port}`);
    client.on('error', (err) => facts.errors.push(`client:${errorFact(err)}`));
    for (let i = 0; i < count; i++) {
      const observed = await observe(client);
      facts.clientError = observed.error;
    }
    return JSON.parse(JSON.stringify({
      streamErrors: facts.streamErrors,
      uniqueCodes: [...new Set(facts.streamErrors.map((e) => e.code))],
      closeCalls: facts.closeCalls,
      clientError: facts.clientError,
      errors: facts.errors
    }));
  } finally {
    fs.close = originalClose;
    if (client) {
      client.destroy();
    }
    await closeServer(srv);
    fs.rmSync(dir, { recursive: true, force: true });
  }
}

test('upstream respondWithFile: a header error closes the opened fd once', async () => {
  const native = await arm(http2, 1);
  const ours = await arm(h2lean, 1);
  const expected = {
    streamErrors: [STREAM_ERROR],
    uniqueCodes: ['ERR_HTTP2_INVALID_PSEUDOHEADER'],
    closeCalls: 1,
    clientError: CLIENT_ERROR,
    errors: []
  };
  assert.deepStrictEqual(native, expected,
    'the single failed response and its fs.close call were read off node');
  assert.deepStrictEqual(ours, native);
});

test('upstream respondWithFile: every failed response closes its fd', async () => {
  const native = await arm(http2, 40);
  const ours = await arm(h2lean, 40);
  const expected = {
    streamErrors: Array(40).fill(STREAM_ERROR),
    uniqueCodes: ['ERR_HTTP2_INVALID_PSEUDOHEADER'],
    closeCalls: 40,
    clientError: CLIENT_ERROR,
    errors: []
  };
  assert.deepStrictEqual(native, expected,
    'one close per failed response was read off the running node binary');
  assert.deepStrictEqual(ours, native);
});

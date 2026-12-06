// Port of node's `test/parallel/test-http2-server-push-stream-errors-args.js`
// at nodejs/node SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: a server stream handler calls pushStream() twice with bad
// arguments -- once with a non-function callback and once with an HTTP/1
// Connection-specific header -- and checks that both calls throw synchronously
// with the expected error codes. The handler then ends the stream and the client
// must still receive the body.
//
// Adaptations: `common`, `common.mustCall`, `common.hasCrypto` and the HTTP/1-style
// URL are replaced by recorded facts on a loopback port; each throw is captured
// as `{ name, code, message }`. The client is fixed to node:http2 and the server
// implementation is varied. The request await is behind a bounded guard, sinks
// stop recording before teardown, the client is destroyed and the server closed
// in a finally. The generated `date` header is not part of the comparison.
//
// Node values pinned (read off the running v26.12.1 binary with
// out/probe-u-pushargs.js): the first call throws TypeError /
// ERR_INVALID_ARG_TYPE "The \"callback\" argument must be of type function.
// Received type string ('callback')"; the second throws TypeError /
// ERR_HTTP2_INVALID_CONNECTION_HEADERS "HTTP/1 Connection specific headers are
// forbidden: \"connection\""; the client receives body 'test' and neither side
// records an asynchronous error. h2lean pins the same values.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer, connect } = require('../diff-harness');

function errFact(err) {
  return {
    name: err.name,
    code: err.code === undefined ? 'undefined' : err.code,
    message: err.message
  };
}

function withTimeout(promise, label, ms) {
  let timer;
  const guard = new Promise((_, reject) => {
    timer = setTimeout(() => reject(new Error(`timeout: ${label}`)), ms);
    timer.unref();
  });
  return Promise.race([promise, guard]).finally(() => clearTimeout(timer));
}

async function arm(impl) {
  const facts = { throws: [], body: '', serverErrors: [], clientErrors: [] };
  let recording = true;
  const server = impl.createServer();
  server.on('error', (err) => {
    if (recording) {
      facts.serverErrors.push(err.code || err.message);
    }
  });
  server.on('stream', (stream) => {
    const port = server.address().port;
    if (recording) {
      try {
        stream.pushStream({
          ':scheme': 'http', ':path': '/foobar', ':authority': `127.0.0.1:${port}`
        }, {}, 'callback');
        facts.throws.push(null);
      } catch (err) {
        facts.throws.push(errFact(err));
      }
      try {
        stream.pushStream({ connection: 'test' }, {}, () => {});
        facts.throws.push(null);
      } catch (err) {
        facts.throws.push(errFact(err));
      }
    }
    stream.end('test');
  });
  let client;
  try {
    const port = await listen(server);
    client = connect(port);
    client.on('error', (err) => {
      if (recording) {
        facts.clientErrors.push(err.code || err.message);
      }
    });
    const req = client.request({ ':path': '/' });
    req.on('error', () => {});
    req.setEncoding('latin1');
    req.on('data', (chunk) => {
      if (recording) {
        facts.body += chunk;
      }
    });
    await withTimeout(new Promise((resolve, reject) => {
      req.on('end', resolve);
      req.on('error', reject);
      req.end();
    }), 'push-args response', 5000);
  } finally {
    recording = false;
    if (client) {
      client.destroy();
    }
    await closeServer(server);
  }
  return facts;
}

test('upstream server-push-stream-errors-args: bad arguments throw synchronously', async () => {
  const native = await arm(http2);
  const ours = await arm(h2lean);
  const expected = {
    throws: [
      {
        name: 'TypeError',
        code: 'ERR_INVALID_ARG_TYPE',
        message: 'The "callback" argument must be of type function. Received type string (\'callback\')'
      },
      {
        name: 'TypeError',
        code: 'ERR_HTTP2_INVALID_CONNECTION_HEADERS',
        message: 'HTTP/1 Connection specific headers are forbidden: "connection"'
      }
    ],
    body: 'test',
    serverErrors: [],
    clientErrors: []
  };
  assert.deepStrictEqual(native, expected,
    'the synchronous pushStream validation throws were read off the running node binary');
  assert.deepStrictEqual(ours, expected);
});

// Port of node's `test/parallel/test-http2-server-http1-client.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: an HTTP/1 client is pointed at an HTTP/2 server. nghttp2
// rejects the bad client magic; the server must create a session, emit one
// session 'error' and one session 'close', never reach a stream handler, and
// the request listener of the h2 server itself must stay quiet.
//
// Adaptations: `common`, `common.mustCall`, `common.mustNotCall`,
// `common.hasCrypto`, the `internal/http2/util` NghttpError import and the
// `localhost` URL are not portable surface API. The error is recorded as
// `{ name, constructorName, code, message }`, the session 'close' is counted,
// and the client targets a loopback port with `http.get`. A short bounded quiet
// window lets the session 'close' land (it arrives a tick after the 'error');
// the client request is bounded and its socket destroyed in the finally, and
// the server is closed with `closeServer`. Sinks stop recording before teardown.
//
// Node values pinned (read off the running v26.12.1 binary with
// out/probe-u-http1.js): the session emits one error, name 'Error', constructor
// 'NghttpError', code 'ERR_HTTP2_ERROR', message 'Received bad client magic byte
// string', followed by one session 'close'; no stream handler and no server
// 'error' fire. The HTTP/1 client sees HPE_INVALID_CONSTANT. h2lean now emits
// the same NghttpError (errno -903) and closes the session once.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http = require('node:http');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

function errFact(err) {
  return {
    name: err.name,
    constructorName: err.constructor && err.constructor.name,
    code: err.code === undefined ? 'undefined' : err.code,
    message: err.message
  };
}

function quiet(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms).unref());
}

async function arm(impl) {
  const facts = { streamCalls: 0, serverErrors: [], sessionErrors: [], sessionClose: 0, clientErrors: [] };
  let recording = true;
  const server = impl.createServer();
  server.on('stream', () => {
    if (recording) {
      facts.streamCalls++;
    }
  });
  server.on('error', (err) => {
    if (recording) {
      facts.serverErrors.push(err.code || err.message);
    }
  });
  server.on('session', (session) => {
    session.on('error', (err) => {
      if (recording) {
        facts.sessionErrors.push(errFact(err));
      }
    });
    session.on('close', () => {
      if (recording) {
        facts.sessionClose++;
      }
    });
  });
  try {
    const port = await listen(server);
    await new Promise((resolve) => {
      const req = http.get(`http://127.0.0.1:${port}`, () => {});
      req.on('error', (err) => {
        if (recording) {
          facts.clientErrors.push(err.code || err.message);
        }
        setImmediate(resolve);
      });
      setTimeout(() => {
        req.destroy();
        resolve();
      }, 500).unref();
    });
    await quiet(150);
  } finally {
    recording = false;
    await closeServer(server);
  }
  return facts;
}

test('upstream server-http1-client: bad client magic is one session error and close', async () => {
  const native = await arm(http2);
  const ours = await arm(h2lean);
  const expected = {
    streamCalls: 0,
    serverErrors: [],
    sessionErrors: [{
      name: 'Error',
      constructorName: 'NghttpError',
      code: 'ERR_HTTP2_ERROR',
      message: 'Received bad client magic byte string'
    }],
    sessionClose: 1,
    clientErrors: ['HPE_INVALID_CONSTANT']
  };
  assert.deepStrictEqual(native, expected,
    'the NghttpError transcript was read off the running node binary');
  assert.deepStrictEqual(ours, expected);
});

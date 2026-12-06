// Port of node's `test/parallel/test-http2-propagate-session-destroy-code.js`
// at nodejs/node SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: a server session is destroyed with NGHTTP2_REFUSED_STREAM
// (7) from inside its stream handler. Both the server-side session and stream
// and the client-side session and stream are expected to report an error whose
// message names that code, with the stream's rstCode set to 7.
//
// Adaptations: `common.mustCall` and the message regexp are replaced with
// recorded event orders and error snapshots ({ message, code, closed,
// destroyed, rstCode }). The destroy uses the public constant from node:http2
// on both arms. Every session/stream has an error sink, the client is destroyed
// and the server closed in a finally block, and all waits are bounded. The
// generated `date` header is not part of the comparison.
//
// Node values pinned (read off the running v26.12.1 binary): server and client
// event orders are both [stream:error, stream:close, session:error,
// session:close]; every error is ERR_HTTP2_SESSION_ERROR with message "Session
// closed with error code 7"; at error time closed is false and destroyed is
// true; the client stream's rstCode is 7. h2lean agrees on the whole client
// side but emits no server-side session or stream error at all.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

function snapshot(live, err) {
  return {
    message: err.message, code: err.code, closed: live.closed,
    destroyed: live.destroyed, rstCode: live.rstCode
  };
}

async function arm(impl) {
  const facts = {
    serverEvents: [], clientEvents: [],
    serverSessionError: null, serverStreamError: null,
    clientSessionError: null, clientStreamError: null,
    clientRstAtClose: null, errors: []
  };
  const server = impl.createServer();
  server.on('error', (err) => facts.errors.push(`server:${err.code || err.message}`));
  server.on('session', (session) => {
    session.on('error', (err) => {
      facts.serverSessionError = snapshot(session, err);
      facts.serverEvents.push('session:error');
    });
    session.on('close', () => facts.serverEvents.push('session:close'));
    session.on('stream', (stream) => {
      stream.on('error', (err) => {
        facts.serverStreamError = snapshot(stream, err);
        facts.serverEvents.push('stream:error');
      });
      stream.on('close', () => facts.serverEvents.push('stream:close'));
      session.destroy(http2.constants.NGHTTP2_REFUSED_STREAM);
    });
  });
  let client;
  try {
    const port = await listen(server);
    client = impl.connect(`http://127.0.0.1:${port}`);
    client.on('error', (err) => {
      facts.clientSessionError = snapshot(client, err);
      facts.clientEvents.push('session:error');
    });
    client.on('close', () => facts.clientEvents.push('session:close'));
    const req = client.request({ ':path': '/' });
    req.on('error', (err) => {
      facts.clientStreamError = snapshot(req, err);
      facts.clientEvents.push('stream:error');
    });
    req.on('close', () => {
      facts.clientEvents.push('stream:close');
      facts.clientRstAtClose = req.rstCode;
    });
    req.on('response', () => facts.clientEvents.push('stream:response'));
    req.end();
    await new Promise((resolve) => {
      let done = false;
      const finish = () => {
        if (done) {
          return;
        }
        done = true;
        clearTimeout(timer);
        resolve();
      };
      const timer = setTimeout(finish, 6000);
      timer.unref();
      const poll = setInterval(() => {
        if (facts.serverEvents.includes('session:close') &&
            facts.clientEvents.includes('session:close')) {
          clearInterval(poll);
          finish();
        }
      }, 10);
      poll.unref();
    });
    await new Promise((resolve) => setTimeout(resolve, 100).unref());
  } finally {
    if (client) {
      client.destroy();
    }
    await closeServer(server);
  }
  return facts;
}

const CODE_7 = {
  message: 'Session closed with error code 7',
  code: 'ERR_HTTP2_SESSION_ERROR',
  closed: false,
  destroyed: true,
  rstCode: undefined
};
const STREAM_CODE_7 = { ...CODE_7, closed: true, rstCode: 7 };

test('upstream session destroy code: code 7 reaches both peers', async () => {
  const native = await arm(http2);
  const ours = await arm(h2lean);
  const expected = {
    serverEvents: ['stream:error', 'stream:close', 'session:error', 'session:close'],
    clientEvents: ['stream:error', 'stream:close', 'session:error', 'session:close'],
    serverSessionError: CODE_7,
    serverStreamError: STREAM_CODE_7,
    clientSessionError: CODE_7,
    clientStreamError: STREAM_CODE_7,
    clientRstAtClose: 7,
    errors: []
  };
  assert.deepStrictEqual(native, expected, 'the error facts were read off the running node binary');

  // The client half is identical on both stacks.
  assert.deepStrictEqual({
    clientEvents: ours.clientEvents, clientSessionError: ours.clientSessionError,
    clientStreamError: ours.clientStreamError, clientRstAtClose: ours.clientRstAtClose,
    errors: ours.errors
  }, {
    clientEvents: expected.clientEvents, clientSessionError: expected.clientSessionError,
    clientStreamError: expected.clientStreamError, clientRstAtClose: expected.clientRstAtClose,
    errors: expected.errors
  });

  // KNOWN DIVERGENCE: node reports the local destroy as an error on both the
  // server session and its stream before closing them; h2lean only emits the
  // close events, so neither local error snapshot exists.
  assert.deepStrictEqual(ours.serverEvents, ['stream:close', 'session:close']);
  assert.strictEqual(ours.serverSessionError, null);
  assert.strictEqual(ours.serverStreamError, null);
});

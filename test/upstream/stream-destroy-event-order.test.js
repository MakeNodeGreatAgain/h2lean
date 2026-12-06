// Port of node's `test/parallel/test-http2-stream-destroy-event-order.js` at
// nodejs/node SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: the server's 'stream' handler closes the client request
// with RST_STREAM(NO_ERROR's successor code 2) by calling req.close(2) on the
// request object it captured from the outer scope. It then adds a 'close'
// listener *from inside the 'error' listener* and closes the server there. The
// client adds its own 'close' listener from inside its 'error' listener. The
// scenario pins that error precedes close on both halves and that a listener
// added after 'error' still sees the subsequent 'close'.
//
// Adaptations: `common`, `common.mustCall` and `hasCrypto` are replaced by
// recorded facts and loopback h2c instead of a certificate fixture. The same
// script runs on both stacks and records the ordered event lines on each half,
// whether the client request was already destroyed when the server saw its
// error, and the request's rstCode. The wait is bounded and records HANG; every
// client is destroyed, every server closed in a finally block, and error sinks
// are installed on the session and both streams. No response headers are
// compared, so the generated `date` header is irrelevant.
//
// Node values pinned (read off the running v26.12.1 binary with
// out/probe-port-destroyorder.js, five of five rounds): the transcript is
// serverStream, reqError:ERR_HTTP2_STREAM_ERROR, reqClose,
// reqCloseAfterError, serverError:ERR_HTTP2_STREAM_ERROR, serverClose,
// serverCloseAfterErrorSent; the client request is already destroyed when the
// server's error fires and req.rstCode is 2. h2lean reproduces the same
// transcript and the same reset code.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

async function arm(impl) {
  const facts = { events: [], errors: [] };
  let finish;
  const done = new Promise((resolve) => {
    const timer = setTimeout(() => {
      facts.events.push('HANG');
      resolve();
    }, 2500);
    finish = () => {
      clearTimeout(timer);
      resolve();
    };
  });
  let req;
  const server = impl.createServer();
  server.on('error', (err) => facts.errors.push(`server:${err.code || err.message}`));
  server.on('stream', (stream) => {
    facts.events.push('serverStream');
    stream.on('error', (err) => {
      facts.events.push(`serverError:${err.code || err.message}`);
      facts.clientDestroyedAtServerError = req.destroyed;
      stream.on('close', () => {
        facts.events.push('serverCloseAfterErrorSent');
        finish();
      });
    });
    stream.on('close', () => facts.events.push('serverClose'));
    req.close(2);
  });
  let client;
  try {
    const port = await listen(server);
    client = impl.connect(`http://127.0.0.1:${port}`);
    client.on('error', (err) => facts.errors.push(`client:${err.code || err.message}`));
    req = client.request();
    req.resume();
    req.on('error', (err) => {
      facts.events.push(`reqError:${err.code || err.message}`);
      req.on('close', () => facts.events.push('reqCloseAfterError'));
    });
    req.on('close', () => facts.events.push('reqClose'));
    await done;
  } finally {
    if (client) {
      client.destroy();
    }
    await closeServer(server);
  }
  facts.rstCode = req.rstCode;
  return facts;
}

test('upstream stream destroy: error precedes close on both halves', async () => {
  const native = await arm(http2);
  const ours = await arm(h2lean);
  const expected = {
    events: [
      'serverStream',
      'reqError:ERR_HTTP2_STREAM_ERROR',
      'reqClose',
      'reqCloseAfterError',
      'serverError:ERR_HTTP2_STREAM_ERROR',
      'serverClose',
      'serverCloseAfterErrorSent'
    ],
    errors: [],
    clientDestroyedAtServerError: true,
    rstCode: 2
  };
  assert.deepStrictEqual(native, expected,
    'the event order was read off the running node binary');
  assert.deepStrictEqual(ours, expected);
});

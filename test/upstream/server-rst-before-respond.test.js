// Port of node's `test/parallel/test-http2-server-rst-before-respond.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: a server's 'stream' handler closes the stream before responding,
// then calls additionalHeaders() and expects ERR_HTTP2_INVALID_STREAM; the client is
// expected to see no informational or final headers, ERR_HTTP2_STREAM_ABORTED on the
// request and rstCode NGHTTP2_NO_ERROR on 'close'.
//
// Adaptations: `common.mustCall`/`mustNotCall` and `common.hasCrypto` are replaced by
// recorded facts; the scenario runs over h2c on a loopback port. The client is fixed to
// node:http2 and only the server is varied, because the question is what a server that
// closes before responding puts on the wire. The value returned by additionalHeaders()
// is recorded as its type, not as an object graph. Both stacks are torn down in a
// finally block and the one wait is behind a bounded timer. The generated `date`
// header is never part of the comparison.
//
// Node values pinned (read off the running v26.12.1 binary with out/probe-upstream-
// batch7.js and out/probe-pair-check.js): additionalHeaders() on the live stream
// returns undefined and sends nothing the client surfaces; the same call after close
// throws Error/ERR_HTTP2_INVALID_STREAM "The stream has been destroyed". The client
// records ['end', 'close'], no 'headers', 'information', 'response' or error event, and
// rstCode 0. The originating stream's 'aborted' event is a race with the peer's reset
// and is not pinned. h2lean agrees on the after-close throw, the client transcript and
// the rstCode; its additionalHeaders() still returns an object where node returns
// undefined, which is the one difference recorded below.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');
const { NODE_MAJOR } = require('../node-version');

function verdict(err) {
  return err === null || err === undefined ? null : {
    name: err.name, code: err.code, message: err.message
  };
}

function capture(fn) {
  try {
    const value = fn();
    return value === undefined ? 'undefined' : `type:${typeof value}`;
  } catch (err) {
    return verdict(err);
  }
}

async function arm(serverLib) {
  const facts = {
    beforeClose: null, afterClose: null,
    serverEvents: [], serverErrors: [],
    clientEvents: [], clientErrors: [], information: [],
    rstCode: null, timedOut: false
  };
  const srv = serverLib.createServer();
  srv.on('error', (err) => facts.serverErrors.push(verdict(err)));
  srv.on('stream', (stream) => {
    facts.beforeClose = capture(() => stream.additionalHeaders({
      ':status': 123, abc: 123
    }));
    stream.close();
    facts.afterClose = capture(() => stream.additionalHeaders({
      ':status': 123, abc: 123
    }));
    stream.on('aborted', () => facts.serverEvents.push('aborted'));
    stream.on('close', () => facts.serverEvents.push('close'));
    stream.on('error', (err) => facts.serverErrors.push(verdict(err)));
  });
  let client;
  try {
    const port = await listen(srv);
    client = http2.connect(`http://127.0.0.1:${port}`);
    client.on('error', (err) => facts.clientErrors.push(verdict(err)));
    const req = client.request();
    for (const name of ['headers', 'response', 'aborted', 'end', 'close']) {
      req.on(name, (headers) => {
        facts.clientEvents.push(name === 'headers' || name === 'response'
          ? `${name}:${headers[':status']}` : name);
      });
    }
    req.on('information', (headers) => facts.information.push(headers[':status']));
    req.on('error', (err) => facts.clientErrors.push(verdict(err)));
    req.resume();
    await new Promise((resolve) => {
      const timer = setTimeout(() => {
        facts.timedOut = true;
        resolve();
      }, 6000);
      req.on('close', () => {
        clearTimeout(timer);
        resolve();
      });
    });
    await new Promise((resolve) => setTimeout(resolve, 20));
    facts.rstCode = req.rstCode;
  } finally {
    if (client) {
      client.destroy();
    }
    await closeServer(srv);
  }
  return facts;
}

const INVALID_STREAM = {
  name: 'Error', code: 'ERR_HTTP2_INVALID_STREAM', message: 'The stream has been destroyed'
};

test('upstream server-rst-before-respond: additionalHeaders throws after close', async () => {
  const native = await arm(http2);
  assert.deepStrictEqual(native.beforeClose, 'undefined');
  assert.deepStrictEqual(native.afterClose, INVALID_STREAM);
  // 'aborted' on the originating server stream is a race with the peer's reset;
  // the stable fact is that the stream closes without a server-side error.
  assert.ok(native.serverEvents.includes('close'));
  assert.deepStrictEqual(native.serverErrors, []);
  assert.strictEqual(native.timedOut, false);

  const ours = await arm(h2lean);
  assert.deepStrictEqual(ours.beforeClose, native.beforeClose);
  assert.deepStrictEqual(ours.afterClose, INVALID_STREAM);
  assert.ok(ours.serverEvents.includes('close'));
  assert.deepStrictEqual(ours.serverErrors, []);
  assert.strictEqual(ours.timedOut, false);
});

test('upstream server-rst-before-respond: the client sees only a NO_ERROR reset', async () => {
  const native = await arm(http2);
  // node 24 surfaces the :status 123 block from additionalHeaders() as a client
  // 'headers:123' event before 'end'/'close', where 22.23.5 and 26.14.0 emit only
  // ['end', 'close'] (measured on all three). Gate only that native pin at 24; the
  // h2lean assertion below is unchanged on every version.
  if (NODE_MAJOR !== 24) {
    assert.deepStrictEqual({
      events: native.clientEvents, errors: native.clientErrors,
      information: native.information, rstCode: native.rstCode
    }, {
      events: ['end', 'close'], errors: [], information: [], rstCode: 0
    }, 'the clean-reset transcript was read off the running node binary');
  }

  // The :status 123 block h2lean framed in additionalHeaders() used to survive the
  // close; the destroy-side purge now discards it, so the client sees the clean-reset
  // transcript on both stacks.
  const ours = await arm(h2lean);
  assert.deepStrictEqual({
    events: ours.clientEvents, errors: ours.clientErrors,
    information: ours.information, rstCode: ours.rstCode
  }, {
    events: ['end', 'close'], errors: [], information: [], rstCode: 0
  });
});

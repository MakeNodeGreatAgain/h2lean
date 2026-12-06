// Port of node's `test/parallel/test-http2-unbound-socket-proxy.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: a client finishes a request, closes the session and keeps
// the object it got from client.socket. Once the session is gone that object is
// no longer bound: every property read, property write and `instanceof` check
// must fail with ERR_HTTP2_SOCKET_UNBOUND instead of silently reading or
// mutating a stale socket. The port records all three verbs before and after
// close on both stacks.
//
// Adaptations: `common`, `common.mustCall` and `common.hasCrypto` are not
// portable; completion is recorded as facts and the request is drained with
// `resume()`. The `net.Socket` identity check uses the public net module. Both
// arms run the same client/server script. Every client is destroyed and every
// server closed in a finally block; the wait for the session's 'close' event is
// bounded and all session/server/socket errors have sinks. The generated
// `date` response header is not part of the comparison. LIMITATION: the proxy's
// arbitrary-symbol behaviour is not probed, only the three verbs upstream used.
//
// Node values pinned (read off the running v26.12.1 binary with scratch probe
// out/probe-up-unbound.js): before close the socket is a bound Socket whose
// unknown property reads and writes succeed and which satisfies
// `instanceof net.Socket`; after client.close() and the session's 'close' event,
// a read, a write, an `instanceof` check and String() each throw
// Error/ERR_HTTP2_SOCKET_UNBOUND with message 'The socket has been disconnected
// from the Http2Session'. h2lean's saved proxy now gives the same verdict.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const net = require('node:net');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

function capture(fn) {
  try {
    const value = fn();
    return value === undefined ? 'ok' : value;
  } catch (err) {
    return { name: err.name, code: err.code, message: err.message };
  }
}

async function arm(impl) {
  const facts = { errors: [] };
  const srv = impl.createServer((req, res) => res.end('ok'));
  srv.on('error', (err) => facts.errors.push(`server:${err.code || err.message}`));
  const port = await listen(srv);
  const client = impl.connect(`http://127.0.0.1:${port}`);
  client.on('error', (err) => facts.errors.push(`client:${err.code || err.message}`));
  try {
    await new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error('timeout: connect')), 6000);
      client.once('connect', () => {
        clearTimeout(timer);
        resolve();
      });
    });
    const socket = client.socket;
    socket.on('error', () => {});
    facts.beforeClose = {
      bound: socket.constructor.name,
      read: capture(() => socket.example),
      write: capture(() => {
        socket.example = 1;
      }),
      instance: capture(() => socket instanceof net.Socket)
    };
    const finished = new Promise((resolve) => {
      const timer = setTimeout(() => resolve(false), 3000);
      client.once('close', () => {
        clearTimeout(timer);
        resolve(true);
      });
    });
    const req = client.request();
    req.on('error', () => {});
    req.resume();
    req.once('close', () => client.close());
    facts.closed = await finished;
    facts.afterClose = {
      read: capture(() => socket.example),
      write: capture(() => {
        socket.example = 2;
      }),
      instance: capture(() => socket instanceof net.Socket),
      string: capture(() => String(socket))
    };
    return facts;
  } finally {
    client.destroy();
    await closeServer(srv);
  }
}

test('upstream unbound socket proxy: every use of the saved socket refuses after close', async () => {
  const native = await arm(http2);
  const ours = await arm(h2lean);
  const refusal = {
    name: 'Error',
    code: 'ERR_HTTP2_SOCKET_UNBOUND',
    message: 'The socket has been disconnected from the Http2Session'
  };
  const expected = {
    errors: [],
    beforeClose: { bound: 'bound Socket', read: 'ok', write: 'ok', instance: true },
    closed: true,
    afterClose: { read: refusal, write: refusal, instance: refusal, string: refusal }
  };
  assert.deepStrictEqual(native, expected,
    'the refusal was read off the running node binary');
  assert.deepStrictEqual(ours.errors, native.errors);
  assert.deepStrictEqual(ours.beforeClose, native.beforeClose);
  assert.strictEqual(ours.closed, true);

  assert.deepStrictEqual(ours.afterClose, native.afterClose);
});

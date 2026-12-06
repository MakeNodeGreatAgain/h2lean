// Port of node's `test/parallel/test-http2-socket-proxy-destroy.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: on a client session, socket.destroy() must not throw (it used
// to raise ERR_HTTP2_NO_SOCKET_MANIPULATION); it destroys the session immediately,
// leaves the client destroyed, clears session.socket by the time 'close' fires, and a
// stale proxy reference may be destroyed again without throwing. A second client
// repeats the call with an Error('boom') and must report that message on 'error'.
//
// Adaptations: common.mustCall/mustNotCall and Countdown are replaced by recorded
// facts, the hasCrypto skip is unnecessary, and the server is always native so only
// the client under test varies. Each awaited close is behind a bounded deadline,
// error sinks stay on both clients and on the server, and every client is destroyed
// with the server closed in finally. Because node 20/22 reject a read of
// socket.destroy, the case is gated with SOCKET_DESTROY_ROUTED from node-version.js.
//
// Node values pinned (read off the running v26.12.1 binary with
// out/probe-upstream-batch.js): in both the plain and the error case the proxy is
// present, destroy() does not throw, client.destroyed is true immediately,
// session.socket is undefined after 'close', the stale destroy does not throw, and
// the error case reports the message 'boom' and no other errors. Measured 3/3 rounds;
// h2lean now matches every fact, including session.socket after close.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');
const { SOCKET_DESTROY_ROUTED } = require('../node-version');

function capture(fn) {
  try {
    fn();
    return 'no-throw';
  } catch (err) {
    return err.code || err.name;
  }
}

async function one(impl, port, withError) {
  const out = { withError, errors: [] };
  const client = impl.connect(`http://127.0.0.1:${port}`);
  client.on('error', (err) => out.errors.push(err.message));
  try {
    const req = client.request();
    req.on('error', () => {});
    req.resume();
    await new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error('proxy-destroy stream deadline')), 4000);
      req.once('close', () => {
        clearTimeout(timer);
        resolve();
      });
    });
    const socket = client.socket;
    out.present = socket !== undefined && socket !== null;
    out.destroyResult = capture(() => {
      if (withError) {
        socket.destroy(new Error('boom'));
      } else {
        socket.destroy();
      }
    });
    out.destroyedImmediate = client.destroyed;
    await new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error('proxy-destroy close deadline')), 4000);
      client.once('close', () => {
        clearTimeout(timer);
        resolve();
      });
    });
    out.socketAfterClose = client.socket === undefined ? 'undefined' : typeof client.socket;
    out.staleDestroy = capture(() => socket.destroy());
  } finally {
    client.destroy();
  }
  return out;
}

async function arm(impl) {
  const facts = { cases: [], errors: [] };
  const srv = http2.createServer((req, res) => {
    res.end('ok');
  });
  srv.on('error', (err) => facts.errors.push(`server:${err.code || err.message}`));
  try {
    const port = await listen(srv);
    facts.cases.push(await one(impl, port, false));
    facts.cases.push(await one(impl, port, true));
  } finally {
    await closeServer(srv);
  }
  return facts;
}

test('upstream socket proxy: destroy() tears down the client session, twice and with error',
  { skip: SOCKET_DESTROY_ROUTED ? false : 'socket.destroy routed only from node 24 (test/node-version.js)' },
  async () => {
    const native = await arm(http2);
    const ours = await arm(h2lean);
    const expected = {
      cases: [
        {
          withError: false, errors: [], present: true, destroyResult: 'no-throw',
          destroyedImmediate: true, socketAfterClose: 'undefined', staleDestroy: 'no-throw'
        },
        {
          withError: true, errors: ['boom'], present: true, destroyResult: 'no-throw',
          destroyedImmediate: true, socketAfterClose: 'undefined', staleDestroy: 'no-throw'
        }
      ],
      errors: []
    };
    assert.deepStrictEqual(native, expected,
      'the destroy verdicts were read off the running node binary');
    assert.deepStrictEqual(ours, expected);
    assert.deepStrictEqual(ours.errors, []);
  });

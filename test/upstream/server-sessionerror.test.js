// Port of node's `test/parallel/test-http2-server-sessionerror.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: a server session whose socket emits an 'error' surfaces that
// error on the session ('error') and on the server ('sessionError'), and the peer
// receives GOAWAY with error code 2. Upstream runs two connections, one with a socket
// error listener and one without, and checks that the client sees
// ERR_HTTP2_SESSION_ERROR "Session closed with error code 2" (or ECONNRESET).
//
// Adaptations: `--expose-internals`, `internal/http2/util`'s kSocket and
// `internal/http2/core`'s ServerHttp2Session are not public surface API, so the socket
// error is replaced by the surface equivalent `serverSession.destroy(new Error('test'))`.
// That produces the same observable transcript on both stacks; the second upstream
// case (a socket error swallowed when no session listener exists) cannot be expressed
// without the internals and is not ported. The client is fixed to node:http2 and only
// the server is varied. `common.mustCall`/`expectsError` become recorded facts, the
// loopback address is explicit, every emitter has a sink, and the waits are bounded.
//
// Node values pinned (read off the running v26.12.1 binary with out/probe-fixed-client.js):
// the server's 'sessionError' receives { name: 'Error', message: 'test' } with a
// destroyed session; the session emits one identical 'error' and one 'close'; the
// client records ['goaway:2/0', 'close'] with Error/ERR_HTTP2_SESSION_ERROR
// "Session closed with error code 2" on both the session and the request, and the
// request records ['close']. h2lean matches this transcript field for field.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

function verdict(err) {
  return err === null || err === undefined ? null : {
    name: err.name, code: err.code, message: err.message
  };
}

async function arm(serverLib) {
  const facts = {
    sessionErrors: [], sessionDestroyed: [], sessionEvents: [], sessionErrorsOnSession: [],
    serverErrors: [],
    clientEvents: [], clientErrors: [], reqEvents: [], reqErrors: [], timedOut: false
  };
  const srv = serverLib.createServer();
  srv.on('error', (err) => facts.serverErrors.push(verdict(err)));
  srv.on('sessionError', (err, session) => {
    facts.sessionErrors.push(verdict(err));
    facts.sessionDestroyed.push(session.destroyed);
  });
  srv.on('session', (session) => {
    session.on('error', (err) => facts.sessionErrorsOnSession.push(verdict(err)));
    session.on('close', () => facts.sessionEvents.push('close'));
    setImmediate(() => session.destroy(new Error('test')));
  });
  let client;
  try {
    const port = await listen(srv);
    client = http2.connect(`http://127.0.0.1:${port}`);
    client.on('error', (err) => facts.clientErrors.push(verdict(err)));
    client.on('close', () => facts.clientEvents.push('close'));
    client.on('goaway', (code, last) => facts.clientEvents.push(`goaway:${code}/${last}`));
    const req = client.request();
    for (const ev of ['aborted', 'close', 'end', 'response']) {
      req.on(ev, () => facts.reqEvents.push(ev));
    }
    req.on('error', (err) => facts.reqErrors.push(verdict(err)));
    req.resume();
    await new Promise((resolve) => {
      const timer = setTimeout(() => {
        facts.timedOut = true;
        resolve();
      }, 6000);
      client.on('close', () => {
        clearTimeout(timer);
        resolve();
      });
    });
    await new Promise((resolve) => setTimeout(resolve, 25));
  } finally {
    if (client) {
      client.destroy();
    }
    await closeServer(srv);
  }
  return facts;
}

const TEST_ERROR = { name: 'Error', code: undefined, message: 'test' };
const SESSION_ERROR = {
  name: 'Error', code: 'ERR_HTTP2_SESSION_ERROR', message: 'Session closed with error code 2'
};

test('upstream server-sessionerror: the session error reaches the server', async () => {
  const native = await arm(http2);
  assert.deepStrictEqual(native.sessionErrors, [TEST_ERROR]);
  assert.deepStrictEqual(native.sessionErrorsOnSession, [TEST_ERROR]);
  assert.deepStrictEqual(native.sessionDestroyed, [true]);
  assert.deepStrictEqual(native.sessionEvents, ['close']);
  assert.deepStrictEqual(native.serverErrors, []);
  assert.strictEqual(native.timedOut, false);
  assert.deepStrictEqual(await arm(h2lean), native);
});

test('upstream server-sessionerror: the peer sees GOAWAY(error code 2)', async () => {
  const native = await arm(http2);
  assert.deepStrictEqual({
    events: native.clientEvents, errors: native.clientErrors,
    reqEvents: native.reqEvents, reqErrors: native.reqErrors
  }, {
    events: ['goaway:2/0', 'close'], errors: [SESSION_ERROR],
    reqEvents: ['close'], reqErrors: [SESSION_ERROR]
  }, 'the client transcript was read off the running node binary');
  const ours = await arm(h2lean);
  assert.deepStrictEqual({
    events: ours.clientEvents, errors: ours.clientErrors,
    reqEvents: ours.reqEvents, reqErrors: ours.reqErrors
  }, {
    events: ['goaway:2/0', 'close'], errors: [SESSION_ERROR],
    reqEvents: ['close'], reqErrors: [SESSION_ERROR]
  });
});

// Port of node's `test/parallel/test-http2-server-shutdown-redundant.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: a server stream calls goaway(1) and then goaway(2) while the
// session is alive; a third goaway(3) from the session's 'close' handler must throw
// ERR_HTTP2_INVALID_SESSION. The client is expected to see one GOAWAY, a
// ERR_HTTP2_SESSION_ERROR on both session and request, and no response body.
//
// Adaptations: `common.mustCall`/`expectsError` become recorded facts; the client is
// fixed to node:http2 and only the server is varied; the return value of each goaway()
// is recorded as its type rather than as an object graph. The wait is bounded and the
// client and server are torn down in a finally block. The generated `date` header is
// not part of the comparison.
//
// Node values pinned (read off the running v26.12.1 binary with out/probe-batch7-shutdown.out,
// three of three rounds): both live goaway() calls return undefined and neither throws;
// the post-close call throws Error/ERR_HTTP2_INVALID_SESSION "The session has been
// destroyed". The server stream records ['stream', 'close'] with no error; the client
// records ['goaway:1/1', 'close'], Error/ERR_HTTP2_SESSION_ERROR "Session closed with
// error code 1" on both session and request, and request ['close'] with no data.
// h2lean matches every one of these facts.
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
    events: [], errors: [], calls: [], afterClose: null,
    clientEvents: [], clientErrors: [], reqEvents: [], reqErrors: [],
    data: [], timedOut: false
  };
  const srv = serverLib.createServer();
  srv.on('error', (err) => facts.errors.push(verdict(err)));
  srv.on('stream', (stream) => {
    const session = stream.session;
    facts.events.push('stream');
    facts.calls.push(capture(() => session.goaway(1)));
    facts.calls.push(capture(() => session.goaway(2)));
    session.on('error', (err) => facts.errors.push(verdict(err)));
    session.on('close', () => {
      facts.events.push('close');
      facts.afterClose = capture(() => session.goaway(3));
    });
    stream.on('error', (err) => facts.errors.push(verdict(err)));
  });
  let client;
  try {
    const port = await listen(srv);
    client = http2.connect(`http://127.0.0.1:${port}`);
    client.on('error', (err) => facts.clientErrors.push(verdict(err)));
    client.on('close', () => facts.clientEvents.push('close'));
    client.on('goaway', (code, last) => facts.clientEvents.push(`goaway:${code}/${last}`));
    const req = client.request();
    for (const ev of ['aborted', 'end', 'response']) {
      req.on(ev, () => facts.reqEvents.push(ev));
    }
    req.on('error', (err) => facts.reqErrors.push(verdict(err)));
    req.on('data', (chunk) => facts.data.push(chunk.toString('latin1')));
    req.on('close', () => facts.reqEvents.push('close'));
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
  } finally {
    if (client) {
      client.destroy();
    }
    await closeServer(srv);
  }
  return facts;
}

const SESSION_ERROR = {
  name: 'Error', code: 'ERR_HTTP2_SESSION_ERROR', message: 'Session closed with error code 1'
};
const INVALID_SESSION = {
  name: 'Error', code: 'ERR_HTTP2_INVALID_SESSION', message: 'The session has been destroyed'
};

test('upstream server-shutdown-redundant: a third goaway after close throws', async () => {
  const native = await arm(http2);
  assert.deepStrictEqual({
    events: native.events, errors: native.errors,
    calls: native.calls, afterClose: native.afterClose, timedOut: native.timedOut
  }, {
    events: ['stream', 'close'], errors: [],
    calls: ['undefined', 'undefined'], afterClose: INVALID_SESSION, timedOut: false
  }, 'the server facts were read off the running node binary');

  const ours = await arm(h2lean);
  assert.deepStrictEqual({
    events: ours.events, errors: ours.errors,
    calls: ours.calls, afterClose: ours.afterClose, timedOut: ours.timedOut
  }, {
    events: ['stream', 'close'], errors: [],
    calls: ['undefined', 'undefined'], afterClose: INVALID_SESSION, timedOut: false
  });
});

test('upstream server-shutdown-redundant: the peer sees a single GOAWAY', async () => {
  const native = await arm(http2);
  assert.deepStrictEqual({
    events: native.clientEvents, errors: native.clientErrors,
    reqEvents: native.reqEvents, reqErrors: native.reqErrors,
    data: native.data
  }, {
    events: ['goaway:1/1', 'close'], errors: [SESSION_ERROR],
    reqEvents: ['close'], reqErrors: [SESSION_ERROR], data: []
  }, 'the client transcript was read off the running node binary');
  const ours = await arm(h2lean);
  assert.deepStrictEqual({
    events: ours.clientEvents, errors: ours.clientErrors,
    reqEvents: ours.reqEvents, reqErrors: ours.reqErrors,
    data: ours.data
  }, {
    events: ['goaway:1/1', 'close'], errors: [SESSION_ERROR],
    reqEvents: ['close'], reqErrors: [SESSION_ERROR], data: []
  });
});

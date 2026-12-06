// Port of node's `test/parallel/test-http2-server-shutdown-before-respond.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: the server's 'stream' handler calls session.goaway(1) and then
// responds with 'data'. The client is expected to see a GOAWAY, ERR_HTTP2_SESSION_ERROR
// on both the session and the request, and no DATA at all.
//
// Adaptations: `common.expectsError`/`mustCall`/`mustNotCall` become recorded facts;
// `localhost` becomes a loopback port; the client is fixed to node:http2 and only the
// server is varied. The GOAWAY's opaqueData argument is recorded by length (undefined
// on both stacks) and no generated `date` header enters the comparison. The wait is
// bounded, the client is destroyed and the server closed in a finally block.
//
// Node values pinned (read off the running v26.12.1 binary with out/probe-upstream-
// batch7.js, three of three rounds): the client records
// ['goaway:1/1/undefined', 'close'], the session error is Error/ERR_HTTP2_SESSION_ERROR
// "Session closed with error code 1", the request records ['close'] with the same
// error, collects no data chunks and never emits 'response' or 'end'; the server
// stream records ['stream', 'close'] with no error. The GOAWAY's last stream id is 1
// because node's submitGoaway substitutes lastProcStreamID when lastStreamID <= 0
// (internal/http2/core.js). h2lean matches the whole transcript.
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
    serverEvents: [], serverErrors: [], goawayReturn: null,
    clientEvents: [], clientErrors: [], reqEvents: [], reqErrors: [],
    data: [], timedOut: false
  };
  const srv = serverLib.createServer();
  srv.on('error', (err) => facts.serverErrors.push(verdict(err)));
  srv.on('stream', (stream) => {
    facts.serverEvents.push('stream');
    try {
      const value = stream.session.goaway(1);
      facts.goawayReturn = value === undefined ? 'undefined' : `type:${typeof value}`;
    } catch (err) {
      facts.goawayReturn = verdict(err);
    }
    stream.respond();
    stream.end('data');
    stream.on('error', (err) => facts.serverErrors.push(verdict(err)));
    stream.on('close', () => facts.serverEvents.push('close'));
  });
  let client;
  try {
    const port = await listen(srv);
    client = http2.connect(`http://127.0.0.1:${port}`);
    client.on('error', (err) => facts.clientErrors.push(verdict(err)));
    client.on('close', () => facts.clientEvents.push('close'));
    client.on('goaway', (code, last, opaque) => {
      facts.clientEvents.push(
        `goaway:${code}/${last}/${opaque === undefined ? 'undefined' : opaque.length}`);
    });
    const req = client.request();
    for (const ev of ['response', 'aborted', 'end']) {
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

test('upstream server-shutdown-before-respond: GOAWAY and session error', async () => {
  const native = await arm(http2);
  assert.deepStrictEqual({
    events: native.clientEvents, errors: native.clientErrors,
    reqEvents: native.reqEvents, reqErrors: native.reqErrors,
    data: native.data, timedOut: native.timedOut
  }, {
    events: ['goaway:1/1/undefined', 'close'], errors: [SESSION_ERROR],
    reqEvents: ['close'], reqErrors: [SESSION_ERROR], data: [], timedOut: false
  }, 'the shutdown transcript was read off the running node binary');

  const ours = await arm(h2lean);
  assert.deepStrictEqual({
    events: ours.clientEvents, errors: ours.clientErrors,
    reqEvents: ours.reqEvents, reqErrors: ours.reqErrors,
    data: ours.data, timedOut: ours.timedOut
  }, {
    events: ['goaway:1/1/undefined', 'close'], errors: [SESSION_ERROR],
    reqEvents: ['close'], reqErrors: [SESSION_ERROR], data: [], timedOut: false
  });
});

test('upstream server-shutdown-before-respond: the server stream closes quietly', async () => {
  const native = await arm(http2);
  assert.deepStrictEqual({
    events: native.serverEvents, errors: native.serverErrors, goawayReturn: native.goawayReturn
  }, {
    events: ['stream', 'close'], errors: [], goawayReturn: 'undefined'
  }, 'the server facts were read off the running node binary');

  const ours = await arm(h2lean);
  assert.deepStrictEqual({
    events: ours.serverEvents, errors: ours.serverErrors, goawayReturn: ours.goawayReturn
  }, {
    events: ['stream', 'close'], errors: [], goawayReturn: 'undefined'
  });
});

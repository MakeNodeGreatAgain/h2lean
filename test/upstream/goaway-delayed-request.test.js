// Port of node's `test/parallel/test-http2-goaway-delayed-request.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream's scenario: a client asks for a stream and closes the session before the
// socket can carry the request; the stream must be refused with
// ERR_HTTP2_GOAWAY_SESSION, and the client's 'close' ends the test and closes the
// server. The point is that a request queued behind a pending GOAWAY is failed rather
// than silently dropped or sent.
//
// Adaptations: upstream defers `client.close()` with `setImmediate`; measured on the
// running v26.12.1 binary that races the loopback connect -- in one of three rounds the
// HEADERS reached the server first and the client saw a 'goaway' event instead of the
// stream error. Calling `close()` synchronously after `request()` is the same
// "close before the socket can make the request" scenario without the race, and was
// stable in four of four rounds on all four pairs. `common.mustCall`/`expectsError`
// become recorded facts, `localhost` becomes a loopback port, and teardown uses
// `closeServer` plus an explicit client destroy.
//
// Node values pinned (read off the running v26.12.1 binary): no server stream, client
// events ['connect', 'close'], no client or request-creation error, request events
// ['close'] and one request error ERR_HTTP2_GOAWAY_SESSION. All four pairs agreed.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const nodeHttp2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

async function arm(serverLib, clientLib) {
  const facts = {
    serverStreams: 0,
    clientEvents: [],
    clientErrors: [],
    reqEvents: [],
    reqErrors: [],
    requestThrew: null,
    closeThrew: null,
    timedOut: false
  };
  const srv = serverLib.createServer();
  srv.on('error', () => {});
  srv.on('stream', () => facts.serverStreams++);
  const port = await listen(srv);
  let client;
  let settle;
  const done = new Promise((resolve) => {
    settle = resolve;
  });
  const timer = setTimeout(() => {
    facts.timedOut = true;
    settle();
  }, 5000);
  try {
    client = clientLib.connect(`http://127.0.0.1:${port}`);
    client.on('error', (err) => {
      facts.clientErrors.push(err.code || err.name);
      settle();
    });
    for (const name of ['connect', 'goaway', 'close']) {
      client.on(name, () => facts.clientEvents.push(name));
    }
    let req;
    try {
      req = client.request();
    } catch (err) {
      facts.requestThrew = err.code || err.name;
      settle();
    }
    if (req) {
      req.on('error', (err) => {
        facts.reqErrors.push(err.code || err.name);
        settle();
      });
      for (const name of ['response', 'aborted', 'close']) {
        req.on(name, () => {
          facts.reqEvents.push(name);
          if (name === 'close') {
            settle();
          }
        });
      }
      req.resume();
      req.end();
    }
    try {
      client.close();
    } catch (err) {
      facts.closeThrew = err.code || err.name;
    }
    await done;
    await new Promise((resolve) => setTimeout(resolve, 20));
  } finally {
    clearTimeout(timer);
    if (client) {
      client.destroy();
    }
    for (const session of srv.sessions || []) {
      session.destroy();
    }
    await closeServer(srv);
  }
  return facts;
}

const nodeFacts = {
  serverStreams: 0,
  clientEvents: ['connect', 'close'],
  clientErrors: [],
  reqEvents: ['close'],
  reqErrors: ['ERR_HTTP2_GOAWAY_SESSION'],
  requestThrew: null,
  closeThrew: null,
  timedOut: false
};

test('upstream: a request queued behind a client close fails with GOAWAY', async () => {
  const native = await arm(nodeHttp2, nodeHttp2);
  assert.deepStrictEqual(native, nodeFacts, 'read off the running v26.12.1 binary');
  for (const [serverLib, clientLib] of [
    [h2lean, nodeHttp2], [nodeHttp2, h2lean], [h2lean, h2lean]
  ]) {
    const ours = await arm(serverLib, clientLib);
    assert.deepStrictEqual(ours, nodeFacts,
      `client=${clientLib === h2lean ? 'h2lean' : 'node'} server=${serverLib === h2lean ? 'h2lean' : 'node'}`);
  }
});

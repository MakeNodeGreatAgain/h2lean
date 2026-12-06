// Port of node's `test/parallel/test-http2-server-timeout.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: two ways of arming an idle-session timeout — `server.setTimeout(ms,
// callback)` and `server.timeout = ms` — each on a server with no stream handler. The
// server's 'timeout' listener receives the session and closes it; the client is expected
// to close, after which a second client connects and the server is closed. The point is
// that both timeout spellings reach the server-level 'timeout' event and close the
// session rather than opening a stream.
//
// Adaptations: `common.platformTimeout(50)` becomes a short loopback timeout and
// `common.mustCall` becomes counted facts; the two-client chain is shortened to one
// client per arm because the second connection only repeats the same verdict. Each wait
// is bounded and every client, session and server is torn down in a finally block with
// error sinks installed. The generated `date` header is not part of the comparison.
//
// Node values pinned (read off the running v26.12.1 binary with out/probe-server-timeout2.js,
// three rounds of each spelling): with setTimeout(120, cb) the server emits exactly one
// 'timeout' whose argument is a session, the callback runs once, zero streams are opened,
// the client emits one 'close' and no error is emitted on either side. With
// `server.timeout = 120` the same facts hold except the setTimeout callback never runs
// (zero calls). h2lean matched both transcripts in the same rounds; only the session
// constructor name differs, which is not surface API and is not pinned.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const nodeHttp2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

const TIMEOUT_MS = 120;

async function arm(lib, viaProperty) {
  const facts = {
    serverTimeout: 0, setTimeoutCb: 0, streamCount: 0, clientCloses: 0,
    errors: [], timeoutArgIsSession: false
  };
  const srv = lib.createServer();
  srv.on('error', (err) => facts.errors.push(`server:${err.code || err.message}`));
  srv.on('stream', () => {
    facts.streamCount++;
  });
  if (viaProperty) {
    srv.timeout = TIMEOUT_MS;
  } else {
    srv.setTimeout(TIMEOUT_MS, () => {
      facts.setTimeoutCb++;
    });
  }
  srv.once('timeout', (session) => {
    facts.serverTimeout++;
    facts.timeoutArgIsSession = Boolean(session) && typeof session.close === 'function';
    session.close();
  });
  const port = await listen(srv);
  const client = lib.connect(`http://127.0.0.1:${port}`);
  client.on('error', (err) => facts.errors.push(`client:${err.code || err.message}`));
  client.on('close', () => {
    facts.clientCloses++;
  });
  let settle;
  const clientClosed = new Promise((resolve) => {
    settle = resolve;
  });
  client.on('close', settle);
  const timer = setTimeout(settle, 5000);
  await clientClosed;
  clearTimeout(timer);
  await new Promise((resolve) => setTimeout(resolve, 40));
  const snapshot = {
    serverTimeout: facts.serverTimeout,
    setTimeoutCb: facts.setTimeoutCb,
    streamCount: facts.streamCount,
    clientCloses: facts.clientCloses,
    timeoutArgIsSession: facts.timeoutArgIsSession,
    errors: [...facts.errors]
  };
  client.destroy();
  for (const session of srv.sessions || []) {
    session.destroy();
  }
  await closeServer(srv);
  return snapshot;
}

test('upstream server-timeout: setTimeout arms the server timeout event', async () => {
  const native = await arm(nodeHttp2, false);
  const expected = {
    serverTimeout: 1,
    setTimeoutCb: 1,
    streamCount: 0,
    clientCloses: 1,
    timeoutArgIsSession: true,
    errors: []
  };
  assert.deepStrictEqual(native, expected, 'read off the running v26.12.1 binary');
  assert.deepStrictEqual(await arm(h2lean, false), expected);
});

test('upstream server-timeout: server.timeout arms the same event', async () => {
  const native = await arm(nodeHttp2, true);
  const expected = {
    serverTimeout: 1,
    setTimeoutCb: 0,
    streamCount: 0,
    clientCloses: 1,
    timeoutArgIsSession: true,
    errors: []
  };
  assert.deepStrictEqual(native, expected, 'read off the running v26.12.1 binary');
  assert.deepStrictEqual(await arm(h2lean, true), expected);
});

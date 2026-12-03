// Port of node's `test/parallel/test-http2-close-aborted-destroy.js` at nodejs/node SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: the server answers a POST stream; on 'response' the client
// calls req.close(NGHTTP2_CANCEL), which emits 'aborted', whose handler calls
// req.destroy(); 'close' closes the client session. Upstream expects the server
// stream to error with ERR_HTTP2_STREAM_ABORTED and close with rstCode 8.
//
// Adaptations: mustCall/expectsError become recorded facts and one bounded
// promise; the server-side state is snapshotted before teardown, because the
// finally block's session.destroy() can emit late events; no req.resume(), as
// upstream. All four server/client library pairs are run.
//
// Node values pinned (read off the running v26.12.1 binary, 10/10 rounds per
// pair): client ['response', 'aborted', 'close'], status 200, rstCode 8, no
// error. With a node client the stream records only ['stream'] and rstCode
// null: the RST_STREAM is never submitted. closeStream (core.js:2071-2102)
// emits 'aborted' before finishCloseStream, so the handler's destroy() has
// already removed kHandle (core.js:2494-2534) when submitRstStream's
// `kHandle !== undefined` guard (:512-516) runs.
//
// h2lean's client now applies the same guard after closeStream's 'aborted'
// emission, so it submits no RST_STREAM either (measured frame by frame). The
// h2lean server's session socket closes inside
// this test's snapshot window (the graceful-close decision recorded in
// DIVERGENCES.md), so its stream is swept there with rstCode 0 from the
// NO_ERROR destroy or 8 from the socket-close CANCEL sweep, whichever wins the
// turn; neither code is a client reset. No stack emits the upstream
// ERR_HTTP2_STREAM_ABORTED here: CANCEL is not surfaced as a stream error
// (core.js:2543).
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const nodeHttp2 = require('node:http2');
const h2lean = require('../../index');
const { NGHTTP2_CANCEL } = nodeHttp2.constants;
const { listen, closeServer } = require('../diff-harness');

function withTimeout(promise, ms, label) {
  let timer;
  const deadline = new Promise((_, reject) => {
    timer = setTimeout(() => reject(new Error(`timeout: ${label}`)), ms);
  });
  // The deadline must stay ref'd: an unref'd timer cannot bound an arm whose
  // other handles have gone. Clear it once the arm settles so it cannot fire
  // against a finished test.
  return Promise.race([promise, deadline]).finally(() => clearTimeout(timer));
}

async function closeAbortedDestroyArm(serverLib, clientLib) {
  const facts = {
    server: { events: [], errors: [], rst: null },
    client: { events: [], errors: [], rst: null, status: null }
  };
  const srv = serverLib.createServer();
  let client;
  let snapshot;
  let resolveClose;
  const closed = new Promise((resolve) => {
    resolveClose = resolve;
  });
  srv.on('error', () => {});
  srv.on('stream', (stream) => {
    facts.server.events.push('stream');
    stream.respond();
    stream.on('error', (err) => facts.server.errors.push(err.code));
    stream.on('aborted', () => facts.server.events.push('aborted'));
    stream.on('close', () => {
      facts.server.events.push('close');
      facts.server.rst = stream.rstCode;
    });
  });
  const port = await listen(srv);
  try {
    client = clientLib.connect(`http://localhost:${port}`);
    client.on('error', () => {});
    const req = client.request({ ':method': 'POST' });
    req.on('response', (headers) => {
      facts.client.events.push('response');
      facts.client.status = headers[':status'];
      req.close(NGHTTP2_CANCEL);
    });
    req.on('aborted', () => {
      facts.client.events.push('aborted');
      req.destroy();
    });
    req.on('close', () => {
      facts.client.events.push('close');
      facts.client.rst = req.rstCode;
      client.close();
      resolveClose();
    });
    req.on('error', (err) => facts.client.errors.push(err.code));
    await withTimeout(closed, 5000, 'request close');
    await new Promise((resolve) => setTimeout(resolve, 300));
    snapshot = {
      server: {
        events: [...facts.server.events],
        errors: [...facts.server.errors],
        rst: facts.server.rst
      },
      client: {
        events: [...facts.client.events],
        errors: [...facts.client.errors],
        rst: facts.client.rst,
        status: facts.client.status
      }
    };
  } catch (err) {
    facts.failure = err.message;
  } finally {
    if (client) {
      client.destroy();
    }
    for (const session of srv.sessions || []) {
      session.destroy();
    }
    await closeServer(srv);
  }
  // The snapshot is taken before teardown: late events from finally must not
  // rewrite a fact already observed by the test body.
  return {
    ...(snapshot || {
      server: { events: [], errors: [], rst: null },
      client: { events: [], errors: [], rst: null, status: null }
    }),
    ...(facts.failure ? { failure: facts.failure } : {})
  };
}

const CLIENT = {
  events: ['response', 'aborted', 'close'],
  errors: [],
  rst: 8,
  status: 200
};
const NODE_SERVER = { events: ['stream'], errors: [], rst: null };
// An h2lean client submits no RST_STREAM now. Both servers close the stream
// during session teardown inside this test's snapshot window when h2lean is the
// client; the code is 0 from the NO_ERROR destroy or 8 from the socket-close
// CANCEL sweep, depending on which path wins the turn.
const TEARDOWN_SERVER = { events: ['stream', 'aborted', 'close'], errors: [] };
const TEARDOWN_SERVER_RST = [0, 8];

const PAIRS = [
  ['node client / node server', nodeHttp2, nodeHttp2, NODE_SERVER],
  ['h2lean client / node server', h2lean, nodeHttp2, TEARDOWN_SERVER],
  ['node client / h2lean server', nodeHttp2, h2lean, NODE_SERVER],
  ['h2lean client / h2lean server', h2lean, h2lean, TEARDOWN_SERVER]
];

test('upstream close-aborted-destroy: close(CANCEL) then destroy', async () => {
  for (const [label, clientLib, serverLib, serverFacts] of PAIRS) {
    const measured = await closeAbortedDestroyArm(serverLib, clientLib);
    assert.ifError(measured.failure, label);
    assert.deepStrictEqual(measured.client, CLIENT,
      `${label}: client facts, read off the running v26.12.1 binary`);
    if (clientLib === h2lean) {
      const { rst, ...rest } = measured.server;
      assert.deepStrictEqual(rest, serverFacts, `${label}: server facts`);
      assert.ok(TEARDOWN_SERVER_RST.includes(rst),
        `${label}: server rstCode was ${rst}, expected 0 or 8`);
    } else {
      assert.deepStrictEqual(measured.server, serverFacts, `${label}: server facts`);
    }
  }
});

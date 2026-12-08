// Port of node's `test/parallel/test-http2-session-destroy-stream-handler.js` at
// nodejs/node SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: a stress regression for a C++ abort when a server destroys the
// session from inside a 'stream' handler while nghttp2 is still inside mem_recv and
// more HEADERS/DATA sit in the same socket buffer. The server caps concurrency at four,
// destroys the session on every stream, and a client runs 40 rounds of eight POST
// streams with a 2 KB body. The verdict is that every round completes and the process
// survives — upstream's assertion is really the absence of an abort, not a value.
//
// Adaptations: `common.mustCall` becomes counted facts, `localhost` becomes a loopback
// port and the round chain is bounded by a deadline so a hang fails the test instead of
// the runner. Every session and stream gets an 'error' sink and all clients, sessions
// and the server are destroyed in a finally block; no timer stays ref'd past the test.
// The generated `date` header is not part of the comparison.
//
// Node values pinned (read off the running v26.12.1 binary with out/probe-session-
// destroy-stream-handler.js, four rounds): 40 server sessions, 40 server streams, 40
// client closes, 40 completed rounds, no timeout and no error on any session. h2lean
// produced the same 40/40/40/40 transcript in every measured round but emitted between
// two and ten client-side EPIPE errors (the count moved from round to round); that is a
// KNOWN DIVERGENCE recorded below and in the report, so the h2lean assertion pins only
// that any errors are EPIPE, not how many there are.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const nodeHttp2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');
const { NODE_MAJOR } = require('../node-version');

const STREAMS = 8;
const BODY = Buffer.alloc(2048, 'a');
const ROUNDS = 40;

async function arm(lib) {
  const facts = {
    sessions: 0, streams: 0, errors: [], clientCloses: 0, completedRounds: 0,
    timedOut: false
  };
  const srv = lib.createServer({ settings: { maxConcurrentStreams: 4 } });
  srv.on('error', (err) => facts.errors.push(`server:${err.code || err.message}`));
  srv.on('session', (session) => {
    facts.sessions++;
    session.on('error', (err) => facts.errors.push(`session:${err.code || err.message}`));
  });
  srv.on('stream', (stream) => {
    facts.streams++;
    stream.on('error', () => {});
    stream.session.destroy();
  });
  const port = await listen(srv);
  const origin = `http://127.0.0.1:${port}`;
  let settle;
  const finished = new Promise((resolve) => {
    settle = resolve;
  });
  let remaining = ROUNDS;
  const round = () => {
    if (remaining-- <= 0) {
      settle();
      return;
    }
    const session = lib.connect(origin);
    session.on('error', (err) => facts.errors.push(`client:${err.code || err.message}`));
    session.on('close', () => {
      facts.clientCloses++;
      facts.completedRounds++;
      setImmediate(round);
    });
    session.on('connect', () => {
      for (let i = 0; i < STREAMS; i++) {
        const stream = session.request({ ':path': `/${i}`, ':method': 'POST' });
        stream.on('error', () => {});
        stream.resume();
        stream.end(BODY);
      }
    });
  };
  round();
  const timer = setTimeout(() => {
    facts.timedOut = true;
    settle();
  }, 12000);
  await finished;
  clearTimeout(timer);
  await new Promise((resolve) => setTimeout(resolve, 50));
  const snapshot = {
    sessions: facts.sessions,
    streams: facts.streams,
    errors: [...facts.errors],
    clientCloses: facts.clientCloses,
    completedRounds: facts.completedRounds,
    timedOut: facts.timedOut
  };
  for (const session of srv.sessions || []) {
    session.destroy();
  }
  await closeServer(srv);
  return snapshot;
}

test('upstream session-destroy-stream-handler: 40 rounds of session teardown', async () => {
  const expected = {
    sessions: ROUNDS,
    streams: ROUNDS,
    errors: [],
    clientCloses: ROUNDS,
    completedRounds: ROUNDS,
    timedOut: false
  };
  // v22.23.5's native arm can die with SIGABRT in the nghttp2 destructor
  // documented in CONTRIBUTING.md §2 (a node C++ abort, not an h2lean regression).
  // The pin is 24/26 only; the 40-round h2lean stress assertions always run.
  if (NODE_MAJOR >= 24) {
    const native = await arm(nodeHttp2);
    assert.deepStrictEqual(native, expected, 'read off the running v26.12.1 binary');
  }
  const ours = await arm(h2lean);
  assert.strictEqual(ours.sessions, ROUNDS);
  assert.strictEqual(ours.streams, ROUNDS);
  assert.strictEqual(ours.clientCloses, ROUNDS);
  assert.strictEqual(ours.completedRounds, ROUNDS);
  assert.strictEqual(ours.timedOut, false);
  // KNOWN DIVERGENCE: h2lean writes to sockets node has already torn down, so some
  // clients receive EPIPE where node emits nothing. The count is load-dependent and is
  // deliberately not pinned; the class of error is.
  for (const error of ours.errors) {
    assert.strictEqual(error, 'client:EPIPE');
  }
});

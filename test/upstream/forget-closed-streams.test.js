// Port of node's `test/parallel/test-http2-forget-closed-streams.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream's scenario: a server with `maxSessionMemory: 1` handles 10000 sequential
// POST requests; each stream is resumed, responds from its 'end' and closes before the
// next request starts. The point is the nghttp2 fix that forgets closed streams instead
// of retaining them for the priority tree: without it the accumulated stream records
// exhaust the 1 MB accounting budget around 40k requests and the client sees
// NGHTTP2_ENHANCE_YOUR_CALM. This port keeps the 10000-request shape, which is enough
// to prove a session survives a long sequence of closed streams on both stacks.
//
// Adaptations: node's `common` helpers become recorded facts; `localhost` becomes a
// loopback port from the shared harness. The client is node's on every arm except the
// one that varies it, and every client, session and server is cleaned up in `finally`.
// A bounded per-arm deadline keeps a hung request chain from holding the test file.
//
// Node values pinned (read off the running v26.12.1 binary): one server session,
// 10000 server streams, 10000 responses with status 200, 10000 completed client
// streams and no client or request error. All four server/client pairs produced the
// same transcript in the same session.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const nodeHttp2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

const REQUESTS = 10000;

async function arm(serverLib, clientLib) {
  const facts = {
    sessions: 0,
    serverStreams: 0,
    statuses: {},
    completed: 0,
    requestErrors: [],
    clientErrors: [],
    timedOut: false
  };
  const srv = serverLib.createServer({ maxSessionMemory: 1 });
  srv.on('error', () => {});
  srv.on('session', () => facts.sessions++);
  srv.on('stream', (stream) => {
    facts.serverStreams++;
    stream.on('end', () => stream.respond({ ':status': 200 }, { endStream: true }));
    stream.on('error', () => {});
    stream.resume();
  });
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
    client.on('error', (err) => facts.clientErrors.push(err.code || err.name));
    const next = (i) => {
      if (i === REQUESTS) {
        settle();
        return;
      }
      const stream = client.request({ ':method': 'POST' });
      stream.on('response', (headers) => {
        const status = headers[':status'];
        facts.statuses[status] = (facts.statuses[status] || 0) + 1;
      });
      stream.on('error', (err) => {
        facts.requestErrors.push(err.code || err.name);
        settle();
      });
      stream.on('close', () => {
        facts.completed++;
        next(i + 1);
      });
      stream.end();
    };
    next(0);
    await done;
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
  return {
    sessions: facts.sessions,
    serverStreams: facts.serverStreams,
    statuses: facts.statuses,
    completed: facts.completed,
    requestErrors: facts.requestErrors,
    clientErrors: facts.clientErrors,
    timedOut: facts.timedOut
  };
}

const nodeFacts = {
  sessions: 1,
  serverStreams: REQUESTS,
  statuses: { 200: REQUESTS },
  completed: REQUESTS,
  requestErrors: [],
  clientErrors: [],
  timedOut: false
};

test('upstream: 10000 closed streams do not exhaust a 1 MB session', async () => {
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

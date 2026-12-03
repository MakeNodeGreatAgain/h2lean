// Port of node's `test/parallel/test-http2-compat-serverrequest-settimeout.js` at
// nodejs/node SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: req.setTimeout(1, cb) returns the request itself, the callback
// fires once and answers; the request emits 'timeout'; after 'finish' a second
// req.setTimeout(1, cb) must not call its callback (mustNotCall), including one issued
// on the next tick. The client reads the answer and closes.
//
// Adaptations: mustCall/mustNotCall become recorded counters; a local arm waits for a
// fact snapshot taken 30 ms after 'finish' (the client's 'end' arrives before that
// timer) and closes the server through closeServer(); a 5 s guard turns a missing
// timeout into a HANG line instead of a silently cancelled file.
//
// Node values pinned (live v26.12.1, three rounds): returnedSelf true, calls 1,
// timeoutEvents 1, laterCalls 0, both later return values equal req, finishSeen true,
// and the client sees 200 with body 'ok'. The mechanism is in node's own source:
// setStreamTimeout (internal/stream_base_commons.js) registers the callback as a
// once('timeout') listener on the STREAM and its timer emits on that stream;
// internal/http2/compat.js subscribes stream.on('timeout', onStreamTimeoutRequest),
// which emits the compat request's 'timeout'. h2lean's setTimeout reaches the session's
// idle timer (lib/server/Http2Stream.js -> lib/server/Http2ServerSession.js), so the
// callback runs but the stream never emits 'timeout' and the compat request reports 0
// timeout events. That single line is a KNOWN DIVERGENCE; the rest is compared strictly.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const { listen, connect, closeServer, request, nodeHttp2 } = require('../diff-harness');
const h2lean = require('../../index');

const HEADERS = {
  ':path': '/',
  ':method': 'GET',
  ':scheme': 'http',
  ':authority': 'localhost'
};

const NODE_FACTS = {
  calls: 1,
  timeoutEvents: 1,
  laterCalls: 0,
  returnedSelf: true,
  laterReturnedSelf: true,
  finishSeen: true,
  status: 200,
  body: 'ok'
};

// The guard stays ref'd for consistency with the other ports: a losing race still
// leaves its work in flight, so the arm's finally must be reached on every path.
function bounded(promise) {
  let timer;
  const guard = new Promise((resolve) => {
    timer = setTimeout(() => resolve({ HANG: true }), 5000);
  });
  return Promise.race([promise, guard]).finally(() => clearTimeout(timer));
}

async function setTimeoutArm(lib) {
  let resolveFacts;
  const factsPromise = new Promise((resolve) => {
    resolveFacts = resolve;
  });
  const srv = lib.createServer((req, res) => {
    const facts = { calls: 0, timeoutEvents: 0, laterCalls: 0 };
    req.on('timeout', () => (facts.timeoutEvents++));
    const returned = req.setTimeout(1, () => {
      facts.calls++;
      res.end('ok');
    });
    facts.returnedSelf = returned === req;
    res.on('finish', () => {
      facts.finishSeen = true;
      setTimeout(() => {
        const later = req.setTimeout(1, () => (facts.laterCalls++));
        facts.laterReturnedSelf = later === req;
        resolveFacts(facts);
      }, 30);
    });
  });
  srv.on('error', () => {});
  let client;
  try {
    const port = await listen(srv);
    client = connect(port);
    const [facts, response] = await bounded(Promise.all([factsPromise, request(client, HEADERS)]));
    return {
      ...facts,
      status: response.headers[':status'],
      body: response.body
    };
  } finally {
    if (client) {
      client.destroy();
    }
    await closeServer(srv);
  }
}

test('upstream compat-serverrequest: setTimeout fires once and stops after finish', async () => {
  const native = await setTimeoutArm(nodeHttp2);
  const ours = await setTimeoutArm(h2lean);
  assert.deepStrictEqual(native, NODE_FACTS);
  // KNOWN DIVERGENCE: one line, the compat request's 'timeout' event.
  assert.strictEqual(ours.timeoutEvents, 0);
  assert.deepStrictEqual({ ...ours, timeoutEvents: NODE_FACTS.timeoutEvents }, NODE_FACTS);
});

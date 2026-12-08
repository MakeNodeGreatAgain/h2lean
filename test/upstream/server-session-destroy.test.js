// Port of node's `test/parallel/test-http2-server-session-destroy.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: a client opens a POST request and destroys its own session from
// the request's write callback, then closes the server. The upstream file is a smoke
// test with no assertions; the port records what survives on both sides so the shape
// of a locally-aborted session is pinned rather than merely "does not crash".
//
// Adaptations: `common.mustCall` and `common.localhostIPv4` become recorded facts and a
// loopback port. Client and server are both varied (node against node, h2lean against
// h2lean) because the destroy is a client action; a short settle after the client's
// 'close' lets the server's stream/session events arrive. All emitters carry error
// sinks; clients are destroyed and servers closed in a finally block, and the wait is
// bounded. The generated `date` header plays no part in this scenario.
//
// Node values pinned (read off the running v26.12.1 binary with out/probe-pair-check.js,
// three of three rounds): server stream events ['stream', 'aborted', 'close'] with no
// stream errors; server session events ['close'] with no session errors; client
// session events ['close'] with no errors; request events ['writeCallback', 'end']
// with no errors and flags { destroyed: true, readableEnded: true,
// writableFinished: true }. A request 'close' after the session is destroyed is a
// race (present in the scratch probes, absent in some runner turns) and is not
// pinned. h2lean produces the same stream and session events, but its server session
// may report one Error/EPIPE "write EPIPE" and its client request reports
// writableFinished false; both are recorded below. The EPIPE count is
// load-dependent (entry 28), so only its class is pinned.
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

function waitUntil(predicate, facts, ms = 6000) {
  return new Promise((resolve) => {
    const poll = setInterval(() => {
      if (predicate()) {
        clearInterval(poll);
        clearTimeout(timer);
        resolve();
      }
    }, 5);
    const timer = setTimeout(() => {
      clearInterval(poll);
      facts.timedOut = true;
      resolve();
    }, ms);
  });
}

async function arm(impl) {
  const facts = {
    serverStreamEvents: [], serverStreamErrors: [],
    serverSessionEvents: [], serverSessionErrors: [], serverErrors: [],
    clientEvents: [], clientErrors: [], reqEvents: [], reqErrors: [],
    reqFlags: null, timedOut: false
  };
  const srv = impl.createServer();
  srv.on('error', (err) => facts.serverErrors.push(verdict(err)));
  srv.on('session', (session) => {
    session.on('error', (err) => facts.serverSessionErrors.push(verdict(err)));
    session.on('close', () => facts.serverSessionEvents.push('close'));
  });
  srv.on('stream', (stream) => {
    facts.serverStreamEvents.push('stream');
    stream.on('aborted', () => facts.serverStreamEvents.push('aborted'));
    stream.on('close', () => facts.serverStreamEvents.push('close'));
    stream.on('error', (err) => facts.serverStreamErrors.push(verdict(err)));
  });
  let client;
  try {
    const port = await listen(srv);
    client = impl.connect(`http://127.0.0.1:${port}`);
    client.on('error', (err) => facts.clientErrors.push(verdict(err)));
    client.on('close', () => facts.clientEvents.push('close'));
    const req = client.request({ ':method': 'POST' });
    for (const ev of ['response', 'aborted', 'end']) {
      req.on(ev, () => facts.reqEvents.push(ev));
    }
    req.on('error', (err) => facts.reqErrors.push(verdict(err)));
    req.resume();
    req.end(() => {
      facts.reqEvents.push('writeCallback');
      client.destroy();
    });
    await waitUntil(() => facts.clientEvents.includes('close'), facts);
    await new Promise((resolve) => setTimeout(resolve, 25));
    facts.reqEvents = facts.reqEvents.filter((event) => event !== 'close');
    facts.reqFlags = {
      destroyed: req.destroyed,
      readableEnded: req.readableEnded,
      writableFinished: req.writableFinished
    };
  } finally {
    if (client) {
      client.destroy();
    }
    for (const session of [...(srv.sessions || [])]) {
      session.destroy();
    }
    await closeServer(srv);
  }
  return facts;
}

const NODE_FACTS = {
  serverStreamEvents: ['stream', 'aborted', 'close'],
  serverStreamErrors: [],
  serverSessionEvents: ['close'],
  serverSessionErrors: [],
  serverErrors: [],
  clientEvents: ['close'],
  clientErrors: [],
  reqEvents: ['writeCallback', 'end'],
  reqErrors: [],
  reqFlags: { destroyed: true, readableEnded: true, writableFinished: true },
  timedOut: false
};

test('upstream server-session-destroy: server stays clean when the client aborts', async () => {
  const native = await arm(http2);
  assert.deepStrictEqual(native, NODE_FACTS,
    'the server and session transcripts were read off the running node binary');

  // KNOWN DIVERGENCE: the h2lean server destroys its write side with an EPIPE that
  // node does not report. Everything else on the server half is identical.
  const ours = await arm(h2lean);
  // Measured: the h2lean server session reports EPIPE in the 3 pinning rounds but
  // zero errors under full-suite load; node reported zero in every measured round.
  // Entry 28 pins the class of error, not how many there are (0..n allowed).
  const comparableFacts = (facts) => {
    const copy = { ...facts };
    delete copy.reqFlags;
    delete copy.serverSessionErrors;
    return copy;
  };
  assert.deepStrictEqual(comparableFacts(ours), comparableFacts(native));
  for (const err of ours.serverSessionErrors) {
    assert.strictEqual(err.code, 'EPIPE');
  }
});

test('upstream server-session-destroy: the aborted request finishes its callbacks', async () => {
  const native = await arm(http2);
  assert.deepStrictEqual({
    reqEvents: native.reqEvents, reqErrors: native.reqErrors, reqFlags: native.reqFlags
  }, {
    reqEvents: NODE_FACTS.reqEvents, reqErrors: [], reqFlags: NODE_FACTS.reqFlags
  });

  // KNOWN DIVERGENCE: h2lean's client request leaves writableFinished false because
  // its client abandons the writable side when the session is destroyed locally.
  const ours = await arm(h2lean);
  assert.deepStrictEqual({
    reqEvents: ours.reqEvents, reqErrors: ours.reqErrors, reqFlags: ours.reqFlags
  }, {
    reqEvents: NODE_FACTS.reqEvents,
    reqErrors: [],
    reqFlags: { destroyed: true, readableEnded: true, writableFinished: false }
  });
});

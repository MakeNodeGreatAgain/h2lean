// Port of node's `test/parallel/test-http2-session-graceful-close.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: on the server's request 'finish' the stream handler calls
// `session.close()`; the client still has to read the whole response, observe a
// GOAWAY, and finish its request with 'response', 'end' and 'close'. The point is
// that a graceful session close stops new work without cutting off a response
// already in flight.
//
// Adaptations: `common.mustCall`/`mustCallAtLeast` become recorded facts behind a
// bounded promise; `localhost` becomes a loopback port; the assertions inside the
// event callbacks become fields in a plain transcript. The GOAWAY count is pinned
// as "at least one" — upstream's own verdict — because the exact count races
// with which peer closes first: measured two client GOAWAY events on node and
// one or two on h2lean depending on the peer. The ordering of the
// server session's 'close' against the client session's 'close' is a race on both
// stacks and is deliberately not pinned. Every client is destroyed and every
// server closed in a finally block; all error sinks are installed and the one long
// await is bounded. The generated `date` header is not part of the comparison.
//
// Node values pinned (read off the running v26.12.1 binary with scratch probe
// out/probe-session-graceful-close.js): status 200, empty body, request events
// ['response', 'end', 'close'], no request errors, two client-side GOAWAY events
// with code 0 and lastStreamId 1, and the server session reaching 'close'. The
// relative order of the two 'close' events is a race and is not pinned.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const nodeHttp2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

async function arm(serverLib, clientLib) {
  const facts = {
    status: null,
    body: null,
    reqEvents: [],
    reqErrors: [],
    sessionEvents: [],
    clientGoaways: 0,
    serverGoaways: 0,
    timedOut: false
  };
  const srv = serverLib.createServer();
  srv.on('error', () => {});
  srv.on('session', (session) => {
    facts.sessionEvents.push('session');
    session.on('goaway', () => {
      facts.serverGoaways++;
    });
    session.on('close', () => facts.sessionEvents.push('close'));
    session.on('error', () => facts.sessionEvents.push('error'));
  });
  srv.on('stream', (stream) => {
    stream.on('finish', () => {
      stream.session.close();
    });
    stream.respond({ ':status': 200 });
    stream.end();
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
  }, 6000);
  try {
    client = clientLib.connect(`http://127.0.0.1:${port}`);
    client.on('error', () => {});
    client.on('goaway', () => {
      facts.clientGoaways++;
    });
    client.on('close', () => facts.sessionEvents.push('client-close'));
    const req = client.request({ ':path': '/' });
    req.on('error', (err) => facts.reqErrors.push(err.code || err.name));
    for (const name of ['response', 'end', 'close']) {
      req.on(name, () => {
        facts.reqEvents.push(name);
        if (name === 'close') {
          settle();
        }
      });
    }
    req.on('response', (headers) => {
      facts.status = headers[':status'];
    });
    req.setEncoding('latin1');
    let body = '';
    req.on('data', (chunk) => {
      body += chunk;
    });
    req.on('end', () => {
      facts.body = body;
    });
    req.end();
    await done;
    await new Promise((resolve) => setTimeout(resolve, 40));
    return facts;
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
}

test('upstream: a graceful session close does not cut off the in-flight response', async () => {
  // Only upstream's own verdict is pinned here: at least one GOAWAY reaches the
  // client. The exact counts race with the peer's close and differ by arm —
  // measured 2/0 on node/node, 1/2 on h2lean/h2lean, 2/0 on node/h2lean and
  // 1/(0 or 2) on h2lean/node (client/server GOAWAY counts).
  for (const [serverLib, clientLib] of [
    [nodeHttp2, nodeHttp2], [h2lean, h2lean], [nodeHttp2, h2lean], [h2lean, nodeHttp2]
  ]) {
    const facts = await arm(serverLib, clientLib);
    const comparable = {
      status: facts.status,
      body: facts.body,
      reqEvents: facts.reqEvents,
      reqErrors: facts.reqErrors,
      sessionEvents: [...facts.sessionEvents].sort(),
      clientGoawayAtLeastOne: facts.clientGoaways >= 1,
      timedOut: facts.timedOut
    };
    assert.deepStrictEqual(comparable, {
      status: 200,
      body: '',
      reqEvents: ['response', 'end', 'close'],
      reqErrors: [],
      sessionEvents: ['client-close', 'close', 'session'],
      clientGoawayAtLeastOne: true,
      timedOut: false
    }, `client=${clientLib === h2lean ? 'h2lean' : 'node'} server=${serverLib === h2lean ? 'h2lean' : 'node'}`);
  }
});

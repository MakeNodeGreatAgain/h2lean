// Port of node's `test/parallel/test-http2-many-writes-and-destroy.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream's scenario: a client POSTs 4000 six-byte writes into a server that pipes the
// request straight back (`req.pipe(res)`), destroys the request on its first data event
// because the peer is still writing, and closes client and server from the request's
// 'close'. The point is that a transport can survive a long queue of small writes and
// a destroy in the middle of the echo without leaking a stream or raising a server
// error. Both sides install error sinks, as upstream does.
//
// Adaptations: `common.mustCall` and the log become recorded facts, `localhost`
// becomes a loopback port, and the transcript is asserted as plain objects. The
// write queue now uses a trampoline instead of recursing through _pump/_driveW
// once per write, so the full 4000-write case runs on all four client/server pairs.
//
// Node values pinned (read off the running v26.12.1 binary): one server request, all
// writes accepted (write() returns true), request events ['response', 'end',
// 'close'], no request, client, server-request or server-response error. h2lean's
// write() now uses node's high-water-mark signal, so all four pairs agree.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const nodeHttp2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

async function arm(serverLib, clientLib, writes) {
  const facts = {
    writesIssued: writes,
    serverRequests: 0,
    serverReqErrors: [],
    serverResErrors: [],
    writesRejected: 0,
    reqEvents: [],
    reqErrors: [],
    clientErrors: [],
    timedOut: false
  };
  const srv = serverLib.createServer((req, res) => {
    facts.serverRequests++;
    req.on('error', () => facts.serverReqErrors.push('error'));
    res.on('error', () => facts.serverResErrors.push('error'));
    req.pipe(res);
  });
  srv.on('error', () => {});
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
    client.on('error', (err) => {
      facts.clientErrors.push(err.code || err.name);
      settle();
    });
    const req = client.request({ ':method': 'POST' });
    for (let i = 0; i < writes; i++) {
      if (req.write(Buffer.alloc(6)) === false) {
        facts.writesRejected++;
      }
    }
    for (const name of ['response', 'end', 'close']) {
      req.on(name, () => {
        facts.reqEvents.push(name);
        if (name === 'close') {
          settle();
        }
      });
    }
    req.on('error', (err) => {
      facts.reqErrors.push(err.code || err.name);
      settle();
    });
    req.once('data', () => req.destroy());
    req.resume();
    req.end();
    await done;
    await new Promise((resolve) => setTimeout(resolve, 30));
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

function nodeFacts(writes) {
  return {
    writesIssued: writes,
    serverRequests: 1,
    serverReqErrors: [],
    serverResErrors: [],
    writesRejected: 0,
    reqEvents: ['response', 'end', 'close'],
    reqErrors: [],
    clientErrors: [],
    timedOut: false
  };
}

test('upstream: 4000 small writes and a mid-stream destroy on all four pairs', async () => {
  for (const [serverLib, clientLib] of [
    [nodeHttp2, nodeHttp2], [h2lean, nodeHttp2], [nodeHttp2, h2lean], [h2lean, h2lean]
  ]) {
    const label = `client=${clientLib === h2lean ? 'h2lean' : 'node'} server=${serverLib === h2lean ? 'h2lean' : 'node'}`;
    assert.deepStrictEqual(await arm(serverLib, clientLib, 4000), nodeFacts(4000), label);
  }
});

test('upstream: 1200 small writes and a mid-stream destroy on all four pairs', async () => {
  for (const [serverLib, clientLib] of [
    [nodeHttp2, nodeHttp2], [h2lean, nodeHttp2], [nodeHttp2, h2lean], [h2lean, h2lean]
  ]) {
    const label = `client=${clientLib === h2lean ? 'h2lean' : 'node'} server=${serverLib === h2lean ? 'h2lean' : 'node'}`;
    assert.deepStrictEqual(await arm(serverLib, clientLib, 1200), nodeFacts(1200), label);
  }
});

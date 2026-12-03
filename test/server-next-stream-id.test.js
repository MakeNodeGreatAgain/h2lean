// Http2Session.setNextStreamID is shared by both halves of node's surface: on a
// server session it moves the handle's next id, which is also the id reserved by
// the next PUSH_PROMISE. The client-side verdicts are pinned in
// test/upstream/client-setNextStreamID-errors.test.js; this file pins the server
// half against the running node v26.12.1 binary.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const nodeHttp2 = require('node:http2');
const h2lean = require('../index');
const { listen, closeServer } = require('./diff-harness');

function withTimeout(promise, ms, label) {
  let timer;
  const deadline = new Promise((_, reject) => {
    timer = setTimeout(() => reject(new Error(`timeout: ${label}`)), ms);
  });
  return Promise.race([promise, deadline]).finally(() => clearTimeout(timer));
}

async function pushArm(serverLib, clientLib) {
  const srv = serverLib.createServer();
  const facts = { pushedIds: [], errors: [], setterReturn: null, stateNext: null };
  srv.on('session', (session) => {
    facts.setterReturn = session.setNextStreamID(100);
    facts.stateNext = session.state.nextStreamID;
  });
  srv.on('stream', (stream) => {
    stream.pushStream({ ':path': '/pushed' }, (err, push) => {
      if (err) {
        facts.errors.push(err.code);
        return;
      }
      push.respond({ ':status': 200 });
      push.end('p');
      stream.respond({ ':status': 200 });
      stream.end('m');
    });
  });
  srv.on('error', () => {});
  const port = await listen(srv);
  let client;
  let resolvePush;
  const pushed = new Promise((r) => {
    resolvePush = r;
  });
  try {
    client = clientLib.connect(`http://127.0.0.1:${port}`);
    client.on('error', () => {});
    client.on('stream', (stream) => {
      facts.pushedIds.push(stream.id);
      resolvePush();
    });
    const req = client.request({ ':path': '/' });
    req.on('error', () => {});
    req.resume();
    await withTimeout(pushed, 4000, 'pushed stream');
  } finally {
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

test('upstream: server setNextStreamID moves the pushed stream id', async () => {
  const expected = await pushArm(nodeHttp2, nodeHttp2);
  assert.deepStrictEqual(expected, {
    pushedIds: [100], errors: [], setterReturn: undefined, stateNext: 100
  }, 'read off the running node binary: the next id is also the push id');
  for (const [serverLib, clientLib] of [
    [h2lean, nodeHttp2], [nodeHttp2, h2lean], [h2lean, h2lean]
  ]) {
    assert.deepStrictEqual(await pushArm(serverLib, clientLib), expected,
      `server=${serverLib === h2lean ? 'h2lean' : 'node'} `
      + `client=${clientLib === h2lean ? 'h2lean' : 'node'}`);
  }
});

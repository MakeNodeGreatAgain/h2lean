// Port of node's `test/parallel/test-http2-client-shutdown-before-connect.js`
// at nodejs/node SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream's scenario: an h2c server installs a stream handler that must never be
// called, the client is connected to it and closed immediately -- before the
// connection has had a chance to complete -- and each close() callback closes
// the next object. The asserted facts are that both callbacks run and that no
// server stream is ever created.
//
// Adaptations: common.hasCrypto/skip/mustNotCall/mustCall become recorded facts
// and bounded promises. The single node-only round trip is run over all four
// server/client pairs. connect()/closeServer() from the differential harness
// keep the listen and teardown identical across arms.
//
// Values pinned (read off the running v26.12.1 binary and measured on all four
// pairs): no server stream, the client emits 'connect' then 'close' before its
// close callback, and the server close callback runs.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const nodeHttp2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

function withTimeout(promise, ms, label) {
  let timer;
  const deadline = new Promise((_, reject) => {
    timer = setTimeout(() => reject(new Error(`timeout: ${label}`)), ms);
  });
  return Promise.race([promise, deadline]).finally(() => clearTimeout(timer));
}

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function shutdownArm(serverLib, clientLib) {
  const facts = {
    serverStreams: 0, clientCloseCallback: false, serverCloseCallback: false,
    clientEvents: []
  };
  const srv = serverLib.createServer(() => {
    facts.serverStreams++;
  });
  srv.on('error', () => {});
  const port = await listen(srv);
  let client;
  try {
    await withTimeout(new Promise((resolve) => {
      client = clientLib.connect(`http://127.0.0.1:${port}`);
      client.on('error', () => {});
      for (const name of ['connect', 'close']) {
        client.on(name, () => facts.clientEvents.push(name));
      }
      client.close(() => {
        facts.clientEvents.push('callback');
        facts.clientCloseCallback = true;
        srv.close(() => {
          facts.serverCloseCallback = true;
          resolve();
        });
      });
    }), 6000, 'shutdown before connect');
    // A stream opened after the callbacks would still be a failure of the
    // upstream mustNotCall, so let the event loop turn once before recording.
    await sleep(20);
  } finally {
    client.destroy();
    for (const session of srv.sessions || []) {
      session.destroy();
    }
    await closeServer(srv);
  }
  return facts;
}

test('upstream: closing a client before connect creates no server stream', async () => {
  const nodeFacts = await shutdownArm(nodeHttp2, nodeHttp2);
  assert.deepStrictEqual(nodeFacts, {
    serverStreams: 0, clientCloseCallback: true, serverCloseCallback: true,
    clientEvents: ['connect', 'close', 'callback']
  }, 'read off the running v26.12.1 binary');
  for (const [serverLib, clientLib] of [
    [h2lean, nodeHttp2], [nodeHttp2, h2lean], [h2lean, h2lean]
  ]) {
    const ourFacts = await shutdownArm(serverLib, clientLib);
    assert.deepStrictEqual(ourFacts, nodeFacts,
      `client=${clientLib === h2lean ? 'h2lean' : 'node'} server=${serverLib === h2lean ? 'h2lean' : 'node'}`);
  }
});

// Port of node's `test/parallel/test-http2-client-auto-discard-no-response-listener.js`
// at nodejs/node SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream's scenario: a 16 KiB response arrives on a client stream with NO
// 'response' listener attached. The client must auto-discard the body rather
// than abort, 'end' must fire, and at 'close' aborted is false and destroyed is
// true -- the HTTP/1 `_dump` parity for fire-and-forget clients.
//
// Adaptations: common.hasCrypto/skip/mustCall/mustNotCall become recorded facts
// and a bounded close promise; upstream's one node-only round trip is run over
// all four server/client pairs so both h2lean halves are exercised. DATA chunk
// boundaries are deliberately not compared -- h2lean's client can deliver the
// same 16384 octets in two chunks where node's delivers one -- only the octet
// total, the terminal events and the flags are observable scenario facts. No
// 'response' listener is ever attached: even a mustNotCall listener would move
// listenerCount off zero and skip the auto-discard.
//
// Node values pinned (read off the running v26.12.1 binary): events ['end',
// 'close'], 16384 octets drained, aborted false, destroyed true, no 'aborted'
// or 'error' event, one server stream.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const nodeHttp2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

function withTimeout(promise, ms, label) {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error(`timeout: ${label}`)), ms);
    timer.unref();
    promise.then(resolve, reject);
  });
}

function once(emitter, name) {
  return new Promise((resolve) => emitter.once(name, resolve));
}

async function autoDiscardArm(serverLib, clientLib) {
  const srv = serverLib.createServer();
  const facts = {
    events: [], errorCodes: [], bytes: 0, ended: false,
    aborted: null, destroyed: null, serverStreams: 0
  };
  srv.on('stream', (stream) => {
    facts.serverStreams++;
    stream.respond({ ':status': 200 });
    stream.end(Buffer.alloc(16 * 1024));
  });
  srv.on('error', () => {});
  const port = await listen(srv);
  const client = clientLib.connect(`http://127.0.0.1:${port}`);
  client.on('error', () => {});
  try {
    const cs = client.request({ ':method': 'GET' });
    // Intentionally no 'response' listener on cs.
    cs.on('aborted', () => {
      facts.events.push('aborted');
    });
    cs.on('error', (err) => {
      facts.events.push('error');
      facts.errorCodes.push(err.code);
    });
    cs.on('data', (chunk) => {
      facts.bytes += chunk.length;
    });
    cs.on('end', () => {
      facts.events.push('end');
      facts.ended = true;
    });
    cs.on('close', () => {
      facts.events.push('close');
      facts.aborted = cs.aborted;
      facts.destroyed = cs.destroyed;
    });
    cs.end();
    await withTimeout(once(cs, 'close'), 6000, 'auto-discard close');
    await new Promise((resolve) => setTimeout(resolve, 20));
  } finally {
    client.destroy();
    for (const session of srv.sessions || []) {
      session.destroy();
    }
    await closeServer(srv);
  }
  return facts;
}

test('upstream: a response with no listener is discarded, not aborted', async () => {
  const nodeFacts = await autoDiscardArm(nodeHttp2, nodeHttp2);
  assert.deepStrictEqual(nodeFacts, {
    events: ['end', 'close'], errorCodes: [], bytes: 16384, ended: true,
    aborted: false, destroyed: true, serverStreams: 1
  }, 'read off the running v26.12.1 binary: auto-discard ends cleanly');
  for (const [serverLib, clientLib] of [
    [h2lean, nodeHttp2], [nodeHttp2, h2lean], [h2lean, h2lean]
  ]) {
    const ourFacts = await autoDiscardArm(serverLib, clientLib);
    assert.deepStrictEqual(ourFacts, nodeFacts,
      `client=${clientLib === h2lean ? 'h2lean' : 'node'} server=${serverLib === h2lean ? 'h2lean' : 'node'}`);
  }
});

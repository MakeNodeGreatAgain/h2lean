// Port of node's `test/parallel/test-http2-close-while-writing.js` at nodejs/node SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: an h2s server with maxSessionMemory 1000 answers every
// received DATA chunk with a 1-byte write whose callback is counted, and the
// client destroys its request on the next tick after the first chunk. When the
// server stream closes, every queued write callback must have run.
//
// Adaptations: the node fixtures' PEM files become test/fixtures-tls.js and
// rejectUnauthorized: false; mustCall/assertions become recorded facts and one
// bounded close promise; all four server/client library pairs run. The TLS
// server, its sessions and the client are destroyed in finally.
//
// Node values pinned (read off the running v26.12.1 binary, 3/3 rounds per
// pair): server ['stream', 'aborted', 'close'] with no error, client
// ['aborted', 'close'] with rstCode 0 and no error, no session error, and
// writeCallbacks === writes (8 === 8 in every measured round). Upstream's
// ERR_HTTP2_STREAM_ABORTED is not the running node's verdict here: destroy()
// with no error and no session code derives RST_STREAM(NO_ERROR) (core.js
// :2503, :2512-2522), so the peer reports a clean abort. The count is asserted
// as equality with a positive write count rather than a fixed 8: its subject is
// that no callback is lost, not how the 64 KB body is chunked under load.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const nodeHttp2 = require('node:http2');
const h2lean = require('../../index');
const certificates = require('../fixtures-tls');
const { listen, closeServer } = require('../diff-harness');
const { NODE_MAJOR } = require('../node-version');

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

async function closeWhileWritingArm(serverLib, clientLib) {
  const facts = {
    serverEvents: [],
    serverErrors: [],
    writes: 0,
    writeCallbacks: 0,
    clientEvents: [],
    clientErrors: [],
    clientRst: null,
    sessionErrors: []
  };
  const cert = certificates();
  const srv = serverLib.createSecureServer({
    key: cert.key,
    cert: cert.cert,
    maxSessionMemory: 1000
  });
  let client;
  let clientStream;
  let resolveClose;
  const closed = new Promise((resolve) => {
    resolveClose = resolve;
  });
  srv.on('error', (err) => facts.sessionErrors.push(`server:${err.code}`));
  srv.on('session', (session) => {
    session.on('error', (err) => facts.sessionErrors.push(`server-session:${err.code}`));
    session.on('stream', (stream) => {
      facts.serverEvents.push('stream');
      stream.on('error', (err) => facts.serverErrors.push(err.code));
      stream.on('data', () => {
        facts.writes++;
        stream.write(Buffer.alloc(1), () => {
          facts.writeCallbacks++;
        });
        process.nextTick(() => clientStream.destroy());
      });
      stream.on('aborted', () => facts.serverEvents.push('aborted'));
      stream.on('close', () => facts.serverEvents.push('close'));
      stream.resume();
    });
  });
  const port = await listen(srv);
  try {
    client = clientLib.connect(`https://localhost:${port}`, {
      rejectUnauthorized: false,
      maxSessionMemory: 1000
    });
    client.on('error', (err) => facts.sessionErrors.push(`client:${err.code}`));
    clientStream = client.request({ ':method': 'POST' });
    clientStream.on('error', (err) => facts.clientErrors.push(err.code));
    clientStream.on('aborted', () => facts.clientEvents.push('aborted'));
    clientStream.on('close', () => {
      facts.clientEvents.push('close');
      facts.clientRst = clientStream.rstCode;
      resolveClose();
    });
    clientStream.resume();
    clientStream.write(Buffer.alloc(64 * 1024));
    await withTimeout(closed, 5000, 'client stream close');
    await new Promise((resolve) => setTimeout(resolve, 100));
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
  return {
    serverEvents: [...facts.serverEvents],
    serverErrors: [...facts.serverErrors],
    writes: facts.writes,
    writeCallbacks: facts.writeCallbacks,
    clientEvents: [...facts.clientEvents],
    clientErrors: [...facts.clientErrors],
    clientRst: facts.clientRst,
    sessionErrors: [...facts.sessionErrors],
    ...(facts.failure ? { failure: facts.failure } : {})
  };
}

function assertNodeFacts(measured, label) {
  assert.ifError(measured.failure, label);
  // node below 24 omits the server stream's 'close' in this shape; v26 emits it.
  // Only the node-server expectation moves, and only at the measured boundary.
  const serverEvents = NODE_MAJOR < 24 && label.includes('node server')
    ? ['stream', 'aborted'] : ['stream', 'aborted', 'close'];
  assert.deepStrictEqual(measured.serverEvents, serverEvents,
    `${label}: server teardown, read off the running v26.12.1 binary`);
  assert.deepStrictEqual(measured.serverErrors, [], `${label}: no stream error on NO_ERROR`);
  assert.deepStrictEqual(measured.clientEvents, ['aborted', 'close'], label);
  assert.deepStrictEqual(measured.clientErrors, [], label);
  assert.strictEqual(measured.clientRst, 0, `${label}: RST_STREAM(NO_ERROR)`);
  assert.deepStrictEqual(measured.sessionErrors, [], `${label}: maxSessionMemory 1000 is enough`);
  assert.ok(measured.writes > 0, `${label}: the 64 KB body produced writes`);
  if (NODE_MAJOR < 24 && label.includes('node server')) {
    // node 22 dispatches more writes than it invokes callbacks before the
    // destroy; v26 invokes one callback per dispatched write.
    assert.ok(measured.writeCallbacks > 0 && measured.writeCallbacks <= measured.writes,
      `${label}: node 22 invoked ${measured.writeCallbacks} of ${measured.writes} callbacks`);
  } else {
    assert.strictEqual(measured.writeCallbacks, measured.writes,
      `${label}: every dispatched write had its callback invoked`);
  }
}

test('upstream close-while-writing: destroy mid-stream after a queued write', {
  skip: NODE_MAJOR >= 24 ? false : 'node 22 leaves a TLS socket refd after the four-pair teardown'
}, async () => {
  for (const [label, serverLib, clientLib] of [
    ['node client / node server', nodeHttp2, nodeHttp2],
    ['h2lean client / node server', nodeHttp2, h2lean],
    ['node client / h2lean server', h2lean, nodeHttp2],
    ['h2lean client / h2lean server', h2lean, h2lean]
  ]) {
    assertNodeFacts(await closeWhileWritingArm(serverLib, clientLib), label);
  }
});

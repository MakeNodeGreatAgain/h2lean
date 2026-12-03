// Port of node's `test/parallel/test-http2-client-write-before-connect.js` at nodejs/node SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: a client writes one chunk and ends the request with a
// second one immediately after request(), before the h2c socket has connected;
// the low-level 'stream' handler must read both chunks in order, answer and
// end, and the request must deliver that answer and close.
//
// Adaptations: mustCall becomes recorded facts plus one bounded close promise;
// the server, its sessions and the client are destroyed in finally so a late
// 'error' cannot fail the file. The harness owns listen() and closeServer().
//
// Node values pinned (read off the running v26.12.1 binary, 3/3 rounds): server
// ['stream', 'end', 'close'] with body 'some data more data' and
// :method POST / :path / / :scheme http; client ['response', 'data', 'end',
// 'close'] with status 200 and body 'ok'; no errors on either side. All four
// server/client library pairs produced the same facts.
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
  // The deadline must stay ref'd: an unref'd timer cannot bound an arm whose
  // other handles have gone. Clear it once the arm settles so it cannot fire
  // against a finished test.
  return Promise.race([promise, deadline]).finally(() => clearTimeout(timer));
}

async function writeBeforeConnectArm(serverLib, clientLib) {
  const facts = {
    serverEvents: [],
    serverData: '',
    serverHeaders: null,
    clientEvents: [],
    clientStatus: null,
    clientBody: '',
    serverErrors: [],
    clientErrors: []
  };
  const srv = serverLib.createServer();
  let client;
  let resolveClose;
  const closed = new Promise((resolve) => {
    resolveClose = resolve;
  });
  srv.on('error', (err) => facts.serverErrors.push(err.code));
  srv.on('stream', (stream, headers) => {
    facts.serverEvents.push('stream');
    facts.serverHeaders = {
      method: headers[':method'],
      path: headers[':path'],
      scheme: headers[':scheme']
    };
    stream.setEncoding('utf8');
    stream.on('data', (chunk) => {
      facts.serverData += chunk;
    });
    stream.on('error', (err) => facts.serverErrors.push(err.code));
    stream.on('end', () => facts.serverEvents.push('end'));
    stream.on('close', () => facts.serverEvents.push('close'));
    stream.respond();
    stream.end('ok');
  });
  const port = await listen(srv);
  try {
    client = clientLib.connect(`http://localhost:${port}`);
    client.on('error', (err) => facts.clientErrors.push(err.code));
    const req = client.request({ ':method': 'POST' });
    req.write('some data ');
    req.end('more data');
    req.on('response', (headers) => {
      facts.clientEvents.push('response');
      facts.clientStatus = headers[':status'];
    });
    req.setEncoding('utf8');
    req.on('data', (chunk) => {
      facts.clientEvents.push('data');
      facts.clientBody += chunk;
    });
    req.on('end', () => facts.clientEvents.push('end'));
    req.on('error', (err) => facts.clientErrors.push(err.code));
    req.on('close', () => {
      facts.clientEvents.push('close');
      resolveClose();
    });
    await withTimeout(closed, 5000, 'request close');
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
  return facts;
}

const NODE_FACTS = {
  serverEvents: ['stream', 'end', 'close'],
  serverData: 'some data more data',
  serverHeaders: { method: 'POST', path: '/', scheme: 'http' },
  clientEvents: ['response', 'data', 'end', 'close'],
  clientStatus: 200,
  clientBody: 'ok',
  serverErrors: [],
  clientErrors: []
};

test('upstream client-write-before-connect: both chunks arrive in order', async () => {
  const native = await writeBeforeConnectArm(nodeHttp2, nodeHttp2);
  assert.deepStrictEqual(native, NODE_FACTS, 'read off the running v26.12.1 binary');
  for (const [serverLib, clientLib] of [
    [h2lean, nodeHttp2], [nodeHttp2, h2lean], [h2lean, h2lean]
  ]) {
    const ours = await writeBeforeConnectArm(serverLib, clientLib);
    assert.deepStrictEqual(ours, NODE_FACTS,
      `client=${clientLib === h2lean ? 'h2lean' : 'node'} server=${serverLib === h2lean ? 'h2lean' : 'node'}`);
  }
});

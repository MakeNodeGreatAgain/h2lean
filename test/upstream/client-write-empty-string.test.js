// Port of node's `test/parallel/test-http2-client-write-empty-string.js` at nodejs/node SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: a POST request writes an empty string, once and twice,
// before end(). The server must see no data chunks at all, answer with
// content-type text/html, and end with '"' + collected body + '"' -> '""'.
//
// Adaptations: mustCall/mustNotCall/mustCallAtLeast become recorded facts and a
// bounded close promise; the two chunk sequences stay separate named cases;
// client, sessions and server are destroyed in finally.
//
// Node values pinned (read off the running v26.12.1 binary, 3/3 rounds per
// sequence): server ['stream', 'end', 'close'] with zero data chunks, client
// ['response', 'data', 'end', 'close'] with status 200, content-type text/html
// and body '""', no errors. All four library pairs produced the same facts.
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

async function emptyWriteArm(serverLib, clientLib, sequence) {
  const facts = {
    serverEvents: [],
    serverChunks: [],
    clientEvents: [],
    status: null,
    contentType: null,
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
  srv.on('stream', (stream) => {
    facts.serverEvents.push('stream');
    stream.respond({ 'content-type': 'text/html' });
    stream.on('data', (chunk) => facts.serverChunks.push(chunk.toString()));
    stream.on('error', (err) => facts.serverErrors.push(err.code));
    stream.on('end', () => {
      facts.serverEvents.push('end');
      stream.end(`"${facts.serverChunks.join('')}"`);
    });
    stream.on('close', () => facts.serverEvents.push('close'));
  });
  const port = await listen(srv);
  try {
    client = clientLib.connect(`http://localhost:${port}`);
    client.on('error', (err) => facts.clientErrors.push(err.code));
    const req = client.request({ ':method': 'POST', ':path': '/' });
    req.on('response', (headers) => {
      facts.clientEvents.push('response');
      facts.status = headers[':status'];
      facts.contentType = headers['content-type'];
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
    for (const chunk of sequence) {
      req.write(chunk);
    }
    req.end();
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
  serverChunks: [],
  clientEvents: ['response', 'data', 'end', 'close'],
  status: 200,
  contentType: 'text/html',
  clientBody: '""',
  serverErrors: [],
  clientErrors: []
};

for (const [label, sequence] of [['one', ['']], ['two', ['', '']]]) {
  test(`upstream client-write-empty-string: ${label} empty write(s)`, async () => {
    const native = await emptyWriteArm(nodeHttp2, nodeHttp2, sequence);
    assert.deepStrictEqual(native, NODE_FACTS, 'read off the running v26.12.1 binary');
    for (const [serverLib, clientLib] of [
      [h2lean, nodeHttp2], [nodeHttp2, h2lean], [h2lean, h2lean]
    ]) {
      const ours = await emptyWriteArm(serverLib, clientLib, sequence);
      assert.deepStrictEqual(ours, NODE_FACTS,
        `client=${clientLib === h2lean ? 'h2lean' : 'node'} server=${serverLib === h2lean ? 'h2lean' : 'node'}`);
    }
  });
}

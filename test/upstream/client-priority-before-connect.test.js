// Port of node's `test/parallel/test-http2-client-priority-before-connect.js` at nodejs/node SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream's scenario: a client calls stream.priority({}) before the session has
// connected. The call is still accepted (it only emits DEP0194), the queued request
// goes out, and the stream observes 'response', 'end' and 'close' with the server's
// 'ok' body. common.hasCrypto/skip/mustCall and expectWarning become recorded facts
// and a bounded close promise; the one node-only round trip is run over all four
// server/client pairs so both h2lean halves are exercised.
//
// Node values pinned (read off the running v26.12.1 binary): priority() returns
// undefined, the response is 200 with body 'ok', events are ['response', 'end',
// 'close'], no stream error, one server stream, and the process sees one DEP0194
// DeprecationWarning with the message below (util.deprecate warns once per process,
// so with four arms there is still exactly one warning to observe).
//
// h2lean's client returns undefined on v26.12.1, as node does. Both accept the
// call and emit the same DEP0194 warning.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const nodeHttp2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

const EXPECTED_WARNING = {
  name: 'DeprecationWarning',
  code: 'DEP0194',
  message: 'http2Stream.priority is longer supported after priority signalling was deprecated in RFC 9113'
};
const warnings = [];
process.on('warning', (warning) => {
  warnings.push({ name: warning.name, code: warning.code, message: warning.message });
});

function withTimeout(promise, ms, label) {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error(`timeout: ${label}`)), ms);
    timer.unref();
    promise.then(resolve, reject);
  });
}

async function priorityArm(serverLib, clientLib) {
  const srv = serverLib.createServer();
  const facts = {
    priorityReturn: null, status: null, body: '', events: [],
    errorCodes: [], serverStreams: 0
  };
  srv.on('stream', (stream) => {
    facts.serverStreams++;
    stream.respond({ ':status': 200 });
    stream.end('ok');
  });
  srv.on('error', () => {});
  const port = await listen(srv);
  const client = clientLib.connect(`http://127.0.0.1:${port}`);
  client.on('error', () => {});
  try {
    const req = client.request();
    // The session is still connecting here: node queues the request and priority()
    // only checks that the stream is alive (internal/http2/core.js:2617-2620).
    facts.priorityReturn = String(req.priority({}));
    req.setEncoding('utf8');
    req.on('response', (headers) => {
      facts.status = headers[':status'];
      facts.events.push('response');
    });
    req.on('data', (chunk) => {
      facts.body += chunk;
    });
    req.on('end', () => {
      facts.events.push('end');
    });
    req.on('error', (err) => {
      facts.errorCodes.push(err.code);
    });
    req.resume();
    await withTimeout(new Promise((resolve) => {
      req.once('close', () => {
        facts.events.push('close');
        resolve();
      });
    }), 6000, 'priority close');
  } finally {
    client.destroy();
    for (const session of srv.sessions || []) {
      session.destroy();
    }
    await closeServer(srv);
  }
  return facts;
}

test('upstream: priority() before connect does not disturb the request', async () => {
  const nodeFacts = await priorityArm(nodeHttp2, nodeHttp2);
  assert.deepStrictEqual(nodeFacts, {
    priorityReturn: 'undefined', status: 200, body: 'ok',
    events: ['response', 'end', 'close'], errorCodes: [], serverStreams: 1
  }, 'read off the running v26.12.1 binary');

  for (const [serverLib, clientLib] of [
    [h2lean, nodeHttp2], [nodeHttp2, h2lean], [h2lean, h2lean]
  ]) {
    const name = `client=${clientLib === h2lean ? 'h2lean' : 'node'} server=${serverLib === h2lean ? 'h2lean' : 'node'}`;
    const facts = await priorityArm(serverLib, clientLib);
    assert.deepStrictEqual({
      priorityReturn: facts.priorityReturn, status: facts.status, body: facts.body,
      events: facts.events, errorCodes: facts.errorCodes, serverStreams: facts.serverStreams
    }, nodeFacts, name);
  }

  assert.deepStrictEqual(warnings.filter((w) => w.code === 'DEP0194'),
    [EXPECTED_WARNING], 'DEP0194 is emitted once per process by util.deprecate');
});

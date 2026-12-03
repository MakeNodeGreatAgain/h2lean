// Port of node's `test/parallel/test-http2-dont-override.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: defaulting is a read, not a write. `createServer(options)`,
// `stream.respond(headers, options)` and `client.request(headers, options)` fill in their own
// defaults internally but must leave each caller-owned object exactly as it was passed in:
// `Object.keys()` on every one of those objects stays empty. A request then completes so the
// defaulted values really have been applied on the wire.
//
// Adaptations: `common.mustCall` becomes recorded key arrays and `common.hasCrypto` is
// irrelevant for h2c; `localhost` becomes the harness's fixed 127.0.0.1 loopback port. The
// same script runs against node:http2 and against h2lean with each stack's own client and
// server, because all three call sites are part of the compared surface. The generated
// `date` header is not read. Client and server are destroyed/closed in a finally block, the
// wait is bounded and error sinks are installed before the request.
//
// Node values pinned (read off the running v26.12.1 binary): createServer, respond's headers
// and options, and request's headers and options all keep zero own keys; the client stream's
// `sentHeaders` has the four pseudo-headers :authority/:method/:path/:scheme (the authority
// value is host-specific and is not a fact); the response status is 200 with an empty body
// and no error was emitted.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

function withTimeout(promise, label) {
  let timer;
  const guard = new Promise((_, reject) => {
    timer = setTimeout(() => reject(new Error(`timeout: ${label}`)), 6000);
    timer.unref();
  });
  return Promise.race([promise, guard]).finally(() => clearTimeout(timer));
}

async function dontOverrideArm(lib) {
  const options = {};
  const facts = {
    createKeys: null, respondHeadersKeys: null, respondOptionsKeys: null,
    requestHeadersKeys: null, requestOptionsKeys: null, sentKeys: null,
    status: null, body: null, error: null
  };
  const fail = (err) => {
    if (facts.error === null) {
      facts.error = err.code || err.message;
    }
  };
  const srv = lib.createServer(options);
  facts.createKeys = Object.keys(options);
  srv.on('stream', (stream) => {
    const headers = {};
    const respondOptions = {};
    stream.respond(headers, respondOptions);
    facts.respondHeadersKeys = Object.keys(headers);
    facts.respondOptionsKeys = Object.keys(respondOptions);
    stream.on('error', fail);
    stream.end();
  });
  srv.on('error', fail);
  const port = await listen(srv);
  const client = lib.connect(`http://127.0.0.1:${port}`);
  client.on('error', fail);
  try {
    const headers = {};
    const requestOptions = {};
    const req = client.request(headers, requestOptions);
    facts.requestHeadersKeys = Object.keys(headers);
    facts.requestOptionsKeys = Object.keys(requestOptions);
    facts.sentKeys = Object.keys(req.sentHeaders).sort();
    req.on('error', fail);
    req.on('response', (h) => {
      facts.status = h[':status'];
    });
    req.setEncoding('utf8');
    let body = '';
    req.on('data', (chunk) => {
      body += chunk;
    });
    req.on('end', () => {
      facts.body = body;
    });
    await withTimeout(new Promise((resolve) => req.once('close', resolve)), 'dont-override close');
  } finally {
    client.destroy();
    await closeServer(srv);
  }
  return facts;
}

test('upstream dont-override: defaulted arguments keep their own keys empty', async () => {
  const node = await dontOverrideArm(http2);
  const ours = await dontOverrideArm(h2lean);
  assert.deepStrictEqual(node, {
    createKeys: [],
    respondHeadersKeys: [],
    respondOptionsKeys: [],
    requestHeadersKeys: [],
    requestOptionsKeys: [],
    sentKeys: [':authority', ':method', ':path', ':scheme'],
    status: 200,
    body: '',
    error: null
  }, 'all values were read off the running v26.12.1 binary');
  assert.deepStrictEqual(ours, node);
});

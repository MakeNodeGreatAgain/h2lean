// Port of node's `test/parallel/test-http2-allow-http1.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: a createSecureServer({ allowHTTP1: true }) with a single 'request'
// handler that writes a 200 and ends; an https.get() with a keep-alive connection header;
// a 'close' event on the server; and an immediate-close assertion — server.close() has
// completed by the next setImmediate.
//
// Adaptations: the fixtures are the repository's generated certificate pair instead of
// node's agent1 keys; common.mustCall/mustSucceed become recorded facts and plain promises;
// the immediate-close assertion is recorded as a boolean. Bounded closing and an explicit
// keep-alive socket destroy keep the file from hanging on the response that upstream leaves
// unread. This is distinct from test/allow-http1.test.js: that file covers the shared
// handler across ALPN/no-ALPN/H2 and unknownProtocol; this one pins only the upstream
// https.get + keep-alive + immediate-close shape.
//
// Differential shape: the same script runs against node:http2 and against h2lean, and the
// expected values below were read off the running node v26.12.1 binary — not off h2lean.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const https = require('node:https');
const http2 = require('node:http2');
const h2lean = require('../../index');
const certificates = require('../fixtures-tls');
const { listen, closeServer } = require('../diff-harness');

function bounded(promise, ms) {
  let timer;
  return Promise.race([
    promise,
    new Promise((resolve) => {
      timer = setTimeout(resolve, ms);
    })
  ]).finally(() => clearTimeout(timer));
}

async function arm(serverLib) {
  const { key, cert } = certificates();
  const facts = { requests: [], closeEvents: 0, closedBeforeImmediate: null, response: null };
  const server = serverLib.createSecureServer({ key, cert, allowHTTP1: true }, (req, res) => {
    facts.requests.push({ url: req.url, httpVersion: req.httpVersion,
      connection: req.headers.connection });
    res.writeHead(200);
    res.end();
  });
  server.on('close', () => {
    facts.closeEvents++;
  });
  const port = await listen(server);
  let res = null;
  try {
    res = await new Promise((resolve, reject) => {
      const request = https.get(`https://localhost:${port}`, {
        rejectUnauthorized: false, headers: { connection: 'keep-alive' }
      }, resolve);
      request.on('error', reject);
    });
    res.on('error', () => {});
    facts.response = {
      statusCode: res.statusCode,
      httpVersion: res.httpVersion,
      connection: res.headers.connection,
      hasSocket: Boolean(res.socket)
    };
    let closed = false;
    const closedPromise = new Promise((resolve) => server.close(() => {
      closed = true;
      resolve();
    }));
    await new Promise((resolve) => setImmediate(() => {
      facts.closedBeforeImmediate = closed;
      resolve();
    }));
    await bounded(closedPromise, 500);
    return { ...facts };
  } finally {
    if (res !== null && res.socket) {
      res.socket.destroy();
    }
    // closeServer may emit a second 'close' after the one above; the returned facts
    // are a snapshot taken before it, so the count stays comparable across arms.
    await closeServer(server);
  }
}

test('upstream: allowHTTP1 serves https.get and closes immediately', async () => {
  const node = await arm(http2);
  const ours = await arm(h2lean);
  assert.deepStrictEqual(ours, node);
  assert.deepStrictEqual(node.requests, [{
    url: '/', httpVersion: '1.1', connection: 'keep-alive'
  }], 'the single request and its keep-alive header were read off the running node binary');
  assert.deepStrictEqual(node.response, {
    statusCode: 200, httpVersion: '1.1', connection: 'keep-alive', hasSocket: true
  }, 'the https.get response facts were read off the running node binary');
  assert.strictEqual(node.closedBeforeImmediate, true,
    'the immediate close was read off the running node binary');
  assert.strictEqual(node.closeEvents, 1);
});

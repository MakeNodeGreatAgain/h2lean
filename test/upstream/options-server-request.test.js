// Port of node's `test/parallel/test-http2-options-server-request.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: createServer is given an Http2ServerRequest subclass whose
// getUserAgent() reads the user-agent header; the handler calls it, expects "node-test"
// from the client's request, and answers with a text/plain 200. The point is that the
// server option really changes the object the handler receives.
//
// Adaptations: `common.hasCrypto`, `common.mustCall` and `common.mustCallAtLeast` become
// recorded facts; the client is always node:http2 and only the server arm varies, because
// the option belongs to createServer. The subclass extends the corresponding stack's own
// exported Http2ServerRequest; its method is called through a typeof guard so a stack
// that ignores the option records a fact instead of throwing. The generated `date`
// header is not part of the recorded response.
//
// Node values pinned (read off the running v26.12.1 binary): the handler gets the custom
// instance, getUserAgent() returns "node-test", the response status is 200 and the body
// is empty. h2lean ignored the option before the fix and now passes the caller's
// subclass to the compat layer, producing the same recorded facts as node.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

function quiet(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function withTimeout(promise, label, ms) {
  let timer;
  const guard = new Promise((_, reject) => {
    timer = setTimeout(() => reject(new Error(`timeout: ${label}`)), ms);
    timer.unref();
  });
  return Promise.race([promise, guard]).finally(() => clearTimeout(timer));
}

async function arm(serverImpl) {
  const facts = { userAgent: null, customInstance: null, status: null, body: '' };
  class MyServerRequest extends serverImpl.Http2ServerRequest {
    getUserAgent() {
      return this.headers['user-agent'] || 'unknown';
    }
  }
  const srv = serverImpl.createServer({
    Http2ServerRequest: MyServerRequest
  }, (req, res) => {
    facts.customInstance = req instanceof MyServerRequest;
    facts.userAgent = typeof req.getUserAgent === 'function'
      ? req.getUserAgent() : 'NO-METHOD';
    res.writeHead(200, { 'Content-Type': 'text/plain' });
    res.end();
  });
  srv.on('error', () => {});
  let client;
  try {
    const port = await listen(srv);
    client = http2.connect(`http://127.0.0.1:${port}`);
    client.on('error', () => {});
    const req = client.request({ ':path': '/', 'User-Agent': 'node-test' });
    req.on('response', (headers) => {
      facts.status = headers[':status'];
    });
    req.on('error', () => {});
    req.setEncoding('latin1');
    const ended = new Promise((resolve) => {
      req.on('data', (chunk) => {
        facts.body += chunk;
      });
      req.once('end', resolve);
      req.once('close', resolve);
    });
    await withTimeout(ended, 'server-request response', 6000);
    await quiet(50);
  } finally {
    if (client) {
      client.destroy();
    }
    await closeServer(srv);
  }
  return facts;
}

test('upstream Http2ServerRequest option: the custom request class reaches the handler',
  async () => {
    const native = await arm(http2);
    assert.deepStrictEqual(native, {
      userAgent: 'node-test', customInstance: true, status: 200, body: ''
    });

    const ours = await arm(h2lean);
    assert.deepStrictEqual(ours, native);
  });

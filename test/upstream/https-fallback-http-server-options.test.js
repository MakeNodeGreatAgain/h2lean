// Port of node's `test/parallel/test-http2-https-fallback-http-server-options.js` at
// nodejs/node SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: a secure server with allowHTTP1 is given http1Options carrying a custom
// IncomingMessage with getUserAgent(), a custom ServerResponse with a status() method, and
// keepAliveTimeout: 10000. One HTTP/1.1 client sends a User-Agent header; the handler asserts
// the timeout is visible on the fallback server and answers with the negotiated protocol,
// httpVersion and the user agent read through the custom class. The point is that http1Options
// reach the HTTP/1 fallback, not that the h2 path uses them.
//
// Adaptations: node's certificate fixtures become the repository's generated pair and the ca
// is the same cert; common.hasCrypto/mustCall become recorded facts. Everything is observable
// in one process on both stacks, so no child process is needed; the single client is destroyed
// and the server closed in a finally block under a bounded wait. The custom classes are
// defined once and handed to each arm's server.
//
// Node values pinned (read off the running v26.12.1 binary): the handler sees httpVersion 1.1,
// both custom classes, keepAliveTimeout 10000 and user agent 'node-test'; the client sees
// statusCode 200, statusMessage 'OK', content-type application/json and body
// {"alpnProtocol":false,"httpVersion":"1.1","userAgent":"node-test"}.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http = require('node:http');
const https = require('node:https');
const http2 = require('node:http2');
const h2lean = require('../../index');
const certificates = require('../fixtures-tls');
const { listen, closeServer } = require('../diff-harness');
const { NODE_MAJOR } = require('../node-version');

// Measured with a live HTTPS/1.1 request on each binary: node 22.23.5 ignores the
// http1Options object entirely -- the fallback handler gets a plain IncomingMessage
// and ServerResponse, no getUserAgent(), no custom status() and no keepAliveTimeout
// 10000, so `res.status(200)` throws. 24.22.3 and 26.12.1 apply all three options.
// `status` is the test's own class method, not a node built-in:
// ServerResponse.prototype.status is undefined on all three majors. The upstream
// scenario does not exist on node 22, so skip it there; h2lean's expectation stays
// pinned to the 24/26 verdict.
const HTTP1_OPTIONS_APPLIED = NODE_MAJOR >= 24;

class MyIncomingMessage extends http.IncomingMessage {
  getUserAgent() {
    return this.headers['user-agent'] || 'unknown';
  }
}

class MyServerResponse extends http.ServerResponse {
  status(code) {
    return this.writeHead(code, { 'Content-Type': 'application/json' });
  }
}

function withTimeout(promise, label) {
  let timer;
  const guard = new Promise((_, reject) => {
    timer = setTimeout(() => reject(new Error(`timeout: ${label}`)), 6000);
    timer.unref();
  });
  return Promise.race([promise, guard]).finally(() => clearTimeout(timer));
}

async function arm(serverLib, certs) {
  const facts = { requests: [], errors: [], unknownProtocol: 0, response: null };
  const srv = serverLib.createSecureServer({
    key: certs.key, cert: certs.cert, allowHTTP1: true,
    http1Options: {
      IncomingMessage: MyIncomingMessage,
      ServerResponse: MyServerResponse,
      keepAliveTimeout: 10000
    }
  }, (req, res) => {
    facts.requests.push({
      version: req.httpVersion,
      isCustomRequest: req instanceof MyIncomingMessage,
      isCustomResponse: res instanceof MyServerResponse,
      keepAliveTimeout: req.socket.server.keepAliveTimeout,
      hasGetUserAgent: typeof req.getUserAgent === 'function'
    });
    res.status(200);
    res.end(JSON.stringify({
      alpnProtocol: req.httpVersion === '2.0'
        ? req.stream.session.socket.alpnProtocol : req.socket.alpnProtocol,
      httpVersion: req.httpVersion,
      userAgent: req.getUserAgent()
    }));
  });
  srv.on('error', (err) => facts.errors.push(err.code || err.message));
  srv.on('unknownProtocol', () => {
    facts.unknownProtocol++;
  });
  const port = await listen(srv);
  try {
    facts.response = await withTimeout(new Promise((resolve) => {
      const req = https.get({
        protocol: 'https:', hostname: '127.0.0.1', port, path: '/', ca: certs.cert,
        headers: { 'User-Agent': 'node-test' }
      }, (res) => {
        const out = {
          statusCode: res.statusCode, statusMessage: res.statusMessage,
          contentType: res.headers['content-type'], body: null, error: null
        };
        res.setEncoding('utf8');
        let raw = '';
        res.on('data', (chunk) => {
          raw += chunk;
        });
        res.on('end', () => {
          out.body = raw;
          resolve(out);
        });
      });
      req.on('error', (err) => resolve({ error: err.code || err.message }));
      req.setTimeout(5000, () => req.destroy(new Error('timeout')));
    }), 'fallback http1Options response');
    return facts;
  } finally {
    await closeServer(srv);
  }
}

test('upstream https-fallback-http-server-options: http1Options reach the fallback server', {
  skip: HTTP1_OPTIONS_APPLIED ? false : 'node 22 ignores http1Options on the HTTP/1 fallback'
}, async () => {
  const certs = certificates();
  const node = await arm(http2, certs);
  const ours = await arm(h2lean, certs);
  assert.deepStrictEqual(ours, node);
  assert.deepStrictEqual(node.requests, [{
    version: '1.1', isCustomRequest: true, isCustomResponse: true,
    keepAliveTimeout: 10000, hasGetUserAgent: true
  }], 'read off the running v26.12.1 binary');
  assert.deepStrictEqual(node.errors, []);
  assert.strictEqual(node.unknownProtocol, 0);
  assert.deepStrictEqual(node.response, {
    statusCode: 200, statusMessage: 'OK', contentType: 'application/json',
    body: '{"alpnProtocol":false,"httpVersion":"1.1","userAgent":"node-test"}', error: null
  }, 'read off the running v26.12.1 binary');
});

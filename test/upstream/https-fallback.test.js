// Port of node's `test/parallel/test-http2-https-fallback.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream's two blocks: a secure server with allowHTTP1 serves one HTTP/2 request and one
// HTTP/1.1 request, each handler reporting the socket's alpnProtocol and the request's
// httpVersion; a secure server without allowHTTP1 serves the HTTP/2 request while a first
// unknownProtocol socket is destroyed, an HTTP/1.1 client is reset, a TLS client offering a
// foreign ALPN protocol gets a TLS alert, and a TLS client offering no ALPN at all receives
// node's 403 text explaining that h2 was expected. The point is the ALPN verdict and the
// fallback path, not the response body.
//
// Adaptations: node's certificate fixtures become the repository's generated pair and
// createSecureContext({ ca }) becomes the same cert passed as ca; the countdown/mustCall
// bookkeeping becomes recorded facts. Everything is observable in one process on both stacks,
// so no child process is needed; each client and socket is destroyed under a bounded wait and
// the server closed in a finally block. The server handler varies by arm, while the HTTP/2
// client is always node's.
//
// Node values pinned (read off the running v26.12.1 binary): with allowHTTP1 the two handlers
// see httpVersion 2.0/alpn 'h2' and 1.1/alpn false, both answering :status 200 with
// content-type application/json; the h1 client sees statusMessage 'OK'. Without allowHTTP1
// the h2 request still succeeds; the HTTP/1.1 client gets ECONNRESET, the wrong-ALPN client
// gets ERR_SSL_TLSV1_ALERT_NO_APPLICATION_PROTOCOL, the no-ALPN client receives a body matching
// /Missing ALPN Protocol, expected `h2` to be available/, and exactly one unknownProtocol
// event is emitted for the first refused socket.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const https = require('node:https');
const tls = require('node:tls');
const http2 = require('node:http2');
const h2lean = require('../../index');
const certificates = require('../fixtures-tls');
const { listen, closeServer } = require('../diff-harness');

function withTimeout(promise, ms, label) {
  let timer;
  const guard = new Promise((_, reject) => {
    timer = setTimeout(() => reject(new Error(`timeout: ${label}`)), ms);
    timer.unref();
  });
  return Promise.race([promise, guard]).finally(() => clearTimeout(timer));
}

function onRequest(facts) {
  return (req, res) => {
    const alpn = req.httpVersion === '2.0'
      ? req.stream.session.socket.alpnProtocol
      : req.socket.alpnProtocol;
    facts.requests.push({ version: req.httpVersion, alpn: String(alpn) });
    res.writeHead(200, { 'content-type': 'application/json' });
    res.end(JSON.stringify({ alpnProtocol: alpn, httpVersion: req.httpVersion }));
  };
}

async function h2Client(origin, ca) {
  const facts = { status: null, contentType: null, body: null, errors: [] };
  const session = http2.connect(origin, { ca });
  session.on('error', (err) => facts.errors.push(err.code || err.message));
  try {
    const req = session.request({
      ':path': '/', ':method': 'GET', ':scheme': 'https',
      ':authority': origin.slice('https://'.length)
    });
    req.on('response', (headers) => {
      facts.status = headers[':status'];
      facts.contentType = headers['content-type'];
    });
    req.on('error', (err) => facts.errors.push(err.code || err.message));
    req.setEncoding('utf8');
    let raw = '';
    req.on('data', (chunk) => {
      raw += chunk;
    });
    await withTimeout(new Promise((resolve) => {
      req.on('end', resolve);
      req.on('close', resolve);
      session.on('error', resolve);
    }), 6000, 'fallback h2 request');
    facts.body = raw;
    return facts;
  } finally {
    session.destroy();
  }
}

async function h1Client(origin, ca) {
  const url = new URL(origin);
  return await withTimeout(new Promise((resolve) => {
    const req = https.get({
      protocol: url.protocol, hostname: url.hostname, port: url.port,
      path: url.pathname, ca
    }, (res) => {
      const facts = {
        statusCode: res.statusCode, statusMessage: res.statusMessage,
        contentType: res.headers['content-type'], body: null, error: null
      };
      res.setEncoding('utf8');
      let raw = '';
      res.on('data', (chunk) => {
        raw += chunk;
      });
      res.on('end', () => {
        facts.body = raw;
        resolve(facts);
      });
    });
    req.on('error', (err) => resolve({ error: err.code || err.message }));
    req.setTimeout(5000, () => req.destroy(new Error('timeout')));
  }), 6500, 'fallback h1 request');
}

async function tlsClient(origin, ca, alpnProtocols) {
  return await withTimeout(new Promise((resolve) => {
    const url = new URL(origin);
    const socket = tls.connect({
      host: url.hostname, port: Number(url.port), ca, ...(alpnProtocols ? { ALPNProtocols: alpnProtocols } : {})
    });
    let text = '';
    socket.setEncoding('utf8');
    socket.on('data', (chunk) => {
      text += chunk;
    });
    socket.on('error', (err) => resolve({ error: err.code || err.message, text }));
    socket.on('close', () => resolve({ text }));
    socket.setTimeout(5000, () => socket.destroy());
    socket.resume();
  }), 6500, 'fallback tls client');
}

async function allowHttp1Arm(serverLib, certs) {
  const facts = { requests: [], errors: [], unknownProtocol: 0, h2: null, h1: null };
  const srv = serverLib.createSecureServer({ key: certs.key, cert: certs.cert, allowHTTP1: true },
    onRequest(facts));
  srv.on('error', (err) => facts.errors.push(err.code || err.message));
  srv.on('unknownProtocol', () => {
    facts.unknownProtocol++;
  });
  const port = await listen(srv);
  const origin = `https://127.0.0.1:${port}`;
  try {
    facts.h1 = await h1Client(origin, certs.cert);
    facts.h2 = await h2Client(origin, certs.cert);
    return facts;
  } finally {
    await closeServer(srv);
  }
}

async function h2OnlyArm(serverLib, certs) {
  const facts = {
    requests: [], errors: [], unknownProtocol: 0, h2: null, h1: null,
    wrongAlpn: null, noAlpn: null
  };
  const srv = serverLib.createSecureServer({ key: certs.key, cert: certs.cert },
    onRequest(facts));
  srv.on('error', (err) => facts.errors.push(err.code || err.message));
  srv.once('unknownProtocol', (socket) => {
    facts.unknownProtocol++;
    socket.destroy();
  });
  const port = await listen(srv);
  const origin = `https://127.0.0.1:${port}`;
  try {
    facts.h2 = await h2Client(origin, certs.cert);
    facts.h1 = await h1Client(origin, certs.cert);
    facts.wrongAlpn = await tlsClient(origin, certs.cert, ['fake']);
    facts.noAlpn = await tlsClient(origin, certs.cert);
    return facts;
  } finally {
    await closeServer(srv);
  }
}

test('upstream https-fallback: allowHTTP1 serves h2 and HTTP/1.1 on one port', async () => {
  const certs = certificates();
  const node = await allowHttp1Arm(http2, certs);
  const ours = await allowHttp1Arm(h2lean, certs);
  assert.deepStrictEqual(ours, node);
  assert.deepStrictEqual(node.requests.sort(), [
    { version: '1.1', alpn: 'false' }, { version: '2.0', alpn: 'h2' }
  ]);
  assert.deepStrictEqual(node.errors, []);
  assert.strictEqual(node.unknownProtocol, 0);
  assert.deepStrictEqual(node.h2, {
    status: 200, contentType: 'application/json',
    body: '{"alpnProtocol":"h2","httpVersion":"2.0"}', errors: []
  }, 'read off the running v26.12.1 binary');
  assert.deepStrictEqual(node.h1, {
    statusCode: 200, statusMessage: 'OK', contentType: 'application/json',
    body: '{"alpnProtocol":false,"httpVersion":"1.1"}', error: null
  }, 'read off the running v26.12.1 binary');
});

test('upstream https-fallback: an h2-only server refuses every non-h2 client', async () => {
  const certs = certificates();
  const node = await h2OnlyArm(http2, certs);
  const ours = await h2OnlyArm(h2lean, certs);
  assert.deepStrictEqual(ours, node);
  assert.deepStrictEqual(node.requests, [{ version: '2.0', alpn: 'h2' }]);
  assert.deepStrictEqual(node.errors, []);
  assert.strictEqual(node.unknownProtocol, 1);
  assert.deepStrictEqual(node.h2, {
    status: 200, contentType: 'application/json',
    body: '{"alpnProtocol":"h2","httpVersion":"2.0"}', errors: []
  }, 'read off the running v26.12.1 binary');
  assert.deepStrictEqual(node.h1, { error: 'ECONNRESET' },
    'read off the running v26.12.1 binary');
  assert.deepStrictEqual(node.wrongAlpn, {
    error: 'ERR_SSL_TLSV1_ALERT_NO_APPLICATION_PROTOCOL', text: ''
  }, 'read off the running v26.12.1 binary');
  assert.match(node.noAlpn.text, /Missing ALPN Protocol, expected `h2` to be available/);
});

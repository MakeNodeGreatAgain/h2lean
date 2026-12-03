// Port of node's `test/parallel/test-http2-client-proxy-over-http2.js` at nodejs/node SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream's scenario: a client opens a CONNECT stream on an HTTP/2 server (the
// proxy), the server accepts it with 200 and hands the stream to its own
// 'connection' handler, and a second client uses that stream as createConnection
// for a fresh session. The proxied GET must get 204. common.hasCrypto/skip and
// mustCall become recorded facts and bounded outcome promises; the node-only
// round trip is run over all four server/client pairs.
//
// Node values pinned (read off the running v26.12.1 binary): the proxy sees
// :method CONNECT and :authority example.com:80, the tunnel gets 200, the
// proxied request is a GET and gets 204, and no error is reported on either
// client or either stream. For the CONNECT block node sends only :method and
// :authority (no :path/:scheme).
//
// h2lean's client sends the same two pseudo-headers on v26.12.1. All four pairs
// open the tunnel, return 200 and get 204 for the proxied GET.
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

async function proxyArm(serverLib, clientLib) {
  const facts = {
    connectHeaders: null, tunnelStatus: null,
    proxiedMethod: null, proxiedStatus: null, errors: []
  };
  const srv = serverLib.createServer();
  srv.once('connect', (req, res) => {
    // node's compat request headers carry a Symbol(sensitiveHeaders) property;
    // only the two pseudo-headers the upstream file checks are observable facts.
    facts.connectHeaders = {
      method: req.headers[':method'], authority: req.headers[':authority']
    };
    res.writeHead(200);
    srv.emit('connection', res.stream);
  });
  srv.once('request', (req, res) => {
    facts.proxiedMethod = req.headers[':method'];
    res.writeHead(204);
    res.end();
  });
  srv.on('error', (err) => {
    facts.errors.push(`server:${err.code}:${err.message}`);
  });
  const port = await listen(srv);
  let proxyClient;
  let proxiedClient;
  let result;
  try {
    proxyClient = clientLib.connect(`http://127.0.0.1:${port}`);
    proxyClient.on('error', (err) => {
      facts.errors.push(`proxy:${err.code}:${err.message}`);
    });
    const request = proxyClient.request({
      ':method': 'CONNECT',
      ':authority': 'example.com:80'
    });
    const tunnel = await withTimeout(new Promise((resolve) => {
      request.once('response', (headers) => {
        facts.tunnelStatus = headers[':status'];
        resolve('response');
      });
      request.once('error', (err) => {
        facts.errors.push(`request:${err.code}:${err.message}`);
        resolve('error');
      });
    }), 6000, 'CONNECT response');
    if (tunnel === 'response') {
      proxiedClient = clientLib.connect('http://example.com', {
        createConnection: () => request
      });
      proxiedClient.on('error', (err) => {
        facts.errors.push(`proxied:${err.code}:${err.message}`);
      });
      const proxiedRequest = proxiedClient.request();
      await withTimeout(new Promise((resolve) => {
        proxiedRequest.once('response', (headers) => {
          facts.proxiedStatus = headers[':status'];
          resolve('response');
        });
        proxiedRequest.once('error', (err) => {
          facts.errors.push(`proxied-request:${err.code}:${err.message}`);
          resolve('error');
        });
      }), 6000, 'proxied response');
    }
    // Snapshot before cleanup: close/destroy can emit more events that are not
    // part of the upstream scenario's transcript.
    result = { ...facts };
  } finally {
    if (proxiedClient) {
      proxiedClient.destroy();
    }
    if (proxyClient) {
      proxyClient.destroy();
    }
    for (const session of srv.sessions || []) {
      session.destroy();
    }
    await closeServer(srv);
  }
  return result;
}

test('upstream: a CONNECT stream tunnels a second HTTP/2 session', async () => {
  const expected = {
    connectHeaders: { method: 'CONNECT', authority: 'example.com:80' },
    tunnelStatus: 200, proxiedMethod: 'GET', proxiedStatus: 204, errors: []
  };
  const nodeFacts = await proxyArm(nodeHttp2, nodeHttp2);
  assert.deepStrictEqual(nodeFacts, expected, 'read off the running v26.12.1 binary');
  for (const [serverLib, clientLib] of [
    [h2lean, nodeHttp2], [nodeHttp2, h2lean], [h2lean, h2lean]
  ]) {
    assert.deepStrictEqual(await proxyArm(serverLib, clientLib), expected,
      `server=${serverLib === h2lean ? 'h2lean' : 'node'} `
      + `client=${clientLib === h2lean ? 'h2lean' : 'node'}`);
  }
});

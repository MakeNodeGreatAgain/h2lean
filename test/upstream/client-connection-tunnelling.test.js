// Port of node's `test/parallel/test-http2-client-connection-tunnelling.js` at nodejs/node SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: an h2 secure server acts as a CONNECT proxy. Its 'connect' handler
// answers 200 and feeds the returned stream into a raw net.Server as if it were a socket,
// which feeds that socket back into the same secure server. A client opens a CONNECT
// tunnel, wraps the request stream in a TLS socket with ALPN h2, then destroys that TLS
// socket; upstream checks that the proxy request closes without an async crash.
//
// Adaptations: node's fixtures key/cert pair becomes a generated loopback pair from
// test/fixtures-tls.js, common.mustCall becomes recorded facts behind bounded promises,
// and the client uses 127.0.0.1 with rejectUnauthorized:false. All clients and servers are
// destroyed in finally. All four server/client pairs run the same scenario and
// produce the same transcript; the CONNECT block carries only :method and
// :authority, with the writable half left open for the tunnel.
//
// Values pinned from the running v26.12.1 binary: status 200, one 'connect' event
// and two accepted net sockets, no h2 request handler call, no error on either server or
// the client, TLS socket 'close' after destroy, proxy request 'close'. Measured on all
// four pairs.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const nodeHttp2 = require('node:http2');
const net = require('node:net');
const tls = require('node:tls');
const h2lean = require('../../index');
const certificates = require('../fixtures-tls');
const { closeServer } = require('../diff-harness');
function withTimeout(promise, ms, label) {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error(`timeout: ${label}`)), ms);
    timer.unref();
    promise.then((value) => {
      clearTimeout(timer);
      resolve(value);
    }, (err) => {
      clearTimeout(timer);
      reject(err);
    });
  });
}
const TLS_OPTIONS = () => ({ ...certificates(), ALPNProtocols: ['h2'] });

// The synchronous CONNECT checks run before a stream is reserved, so they are
// observable on a client that never connects. Both header shapes are compared.
const CONNECT_REFUSALS = [
  ['missing authority', { ':method': 'CONNECT' }],
  ['scheme', { ':method': 'CONNECT', ':authority': 'example.com:443', ':scheme': 'https' }],
  ['path', { ':method': 'CONNECT', ':authority': 'example.com:443', ':path': '/' }]
];
const CONNECT_VERDICTS = [
  'Error:ERR_HTTP2_CONNECT_AUTHORITY:":authority header is required for CONNECT requests"',
  'Error:ERR_HTTP2_CONNECT_SCHEME:"The :scheme header is forbidden for CONNECT requests"',
  'Error:ERR_HTTP2_CONNECT_PATH:"The :path header is forbidden for CONNECT requests"'
];
function connectVerdict(clientLib, headers) {
  const client = clientLib.connect('http://127.0.0.1:1');
  client.on('error', () => {});
  try {
    client.request(headers);
    return 'ok';
  } catch (err) {
    return `${err.constructor.name}:${err.code || ''}:"${err.message}"`;
  } finally {
    client.destroy();
  }
}

test('upstream: CONNECT without :protocol requires :authority and forbids :scheme/:path', () => {
  for (const headers of [
    ...CONNECT_REFUSALS.map(([, h]) => h),
    ...CONNECT_REFUSALS.map(([, h]) => Object.entries(h).flat())
  ]) {
    const node = connectVerdict(nodeHttp2, headers);
    assert.ok(CONNECT_VERDICTS.includes(node), 'read off the running v26.12.1 binary');
    assert.strictEqual(connectVerdict(h2lean, headers), node,
      `headers=${JSON.stringify(headers)}`);
  }
});
async function tunnelArm(serverLib, clientLib) {
  const facts = {
    status: null, proxyReqError: null, connectRequests: 0, h2Requests: 0,
    netConnections: 0, tlsEvents: [], proxyReqClosed: false, errors: []
  };
  let netServer = null;
  let h2Server = null;
  let proxyClient = null;
  let tlsSocket = null;
  const sockets = [];
  try {
    h2Server = serverLib.createSecureServer(TLS_OPTIONS(), (req, res) => {
      facts.h2Requests++;
      res.writeHead(200);
      res.end();
    });
    h2Server.on('error', (err) => facts.errors.push(`h2Server:${err.code || err.message}`));
    h2Server.on('connect', (req, res) => {
      facts.connectRequests++;
      res.writeHead(200, {});
      netServer.emit('connection', res.stream);
    });
    netServer = net.createServer((socket) => {
      facts.netConnections++;
      sockets.push(socket);
      // The upstream setting makes the shutdown race reproducible, not correct.
      socket.allowHalfOpen = false;
      h2Server.emit('connection', socket);
    });
    netServer.on('error', (err) => facts.errors.push(`netServer:${err.code || err.message}`));
    await new Promise((resolve) => netServer.listen(0, '127.0.0.1', resolve));
    proxyClient = clientLib.connect(`https://localhost:${netServer.address().port}`, {
      rejectUnauthorized: false
    });
    proxyClient.on('error', (err) => facts.errors.push(`proxyClient:${err.code || err.message}`));
    const proxyReq = proxyClient.request({
      ':method': 'CONNECT', ':authority': 'example.com:443'
    });
    proxyReq.on('error', (err) => {
      facts.proxyReqError = { code: err.code, message: err.message };
    });
    proxyReq.on('close', () => {
      facts.proxyReqClosed = true;
    });
    const response = new Promise((resolve) => {
      proxyReq.on('response', (headers) => resolve(headers[':status']));
    });
    const error = new Promise((resolve) => proxyReq.once('error', resolve));
    const outcome = await withTimeout(Promise.race([
      response.then((status) => ({ status })),
      error.then((err) => ({ err }))
    ]), 6000, 'CONNECT response');
    if (outcome.status !== undefined) {
      facts.status = outcome.status;
      tlsSocket = tls.connect({
        socket: proxyReq, ALPNProtocols: ['h2'], rejectUnauthorized: false
      });
      for (const name of ['secureConnect', 'error', 'close']) {
        tlsSocket.on(name, () => facts.tlsEvents.push(name));
      }
      // Upstream destroys inside the response handler, before waiting for 'close'.
      tlsSocket.destroy();
      await withTimeout(new Promise((resolve) => proxyReq.once('close', resolve)),
        6000, 'proxy request close');
    }
    await new Promise((resolve) => setTimeout(resolve, 30));
  } finally {
    if (tlsSocket !== null) {
      tlsSocket.destroy();
    }
    if (proxyClient !== null) {
      proxyClient.destroy();
    }
    for (const socket of sockets) {
      socket.destroy();
    }
    if (h2Server !== null) {
      await closeServer(h2Server);
    }
    if (netServer !== null) {
      await closeServer(netServer);
    }
  }
  return facts;
}
const NODE_TUNNEL = {
  status: 200, proxyReqError: null, connectRequests: 1, h2Requests: 0,
  netConnections: 2, tlsEvents: ['close'], proxyReqClosed: true, errors: []
};
test('upstream: a CONNECT tunnel closes cleanly on all four pairs', async () => {
  for (const [serverLib, clientLib] of [
    [nodeHttp2, nodeHttp2], [h2lean, nodeHttp2],
    [nodeHttp2, h2lean], [h2lean, h2lean]
  ]) {
    const facts = await tunnelArm(serverLib, clientLib);
    assert.deepStrictEqual(facts, NODE_TUNNEL,
      `server=${serverLib === h2lean ? 'h2lean' : 'node'} `
      + `client=${clientLib === h2lean ? 'h2lean' : 'node'}`);
  }
});

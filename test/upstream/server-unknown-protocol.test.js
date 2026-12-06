// Port of node's `test/parallel/test-http2-server-unknown-protocol.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: an h2 secure server with `unknownProtocolTimeout` and
// `allowHalfOpen` receives two TLS clients. One offers no ALPN at all: because
// `allowHTTP1` is off, the server must destroy its socket once the timeout elapses
// without ever emitting 'secureConnection'. The other offers only 'bogus': the TLS
// handshake itself must fail with a no_application_protocol alert before a secure
// connection is established. The test pins that neither socket is left open.
//
// Adaptations: node's key/cert fixtures become the generated loopback pair;
// `common.mustCall` becomes counted facts and the two outcomes are recorded as event
// arrays plus error codes. `localhost` becomes a loopback port. The wait for both
// sockets to close is bounded and every client, session and server is torn down in a
// finally block with error sinks installed. The generated `date` header is not part of
// the comparison.
//
// Node values pinned (read off the running v26.12.1 binary with out/probe-server-
// unknown-protocol.js, three rounds): exactly one 'secureConnection' (the no-ALPN
// client) and one socket 'close'; that client emits 'secureConnect' then 'close' with
// no error; the bogus-ALPN client emits 'error' then 'close' with
// ERR_SSL_TLSV1_ALERT_NO_APPLICATION_PROTOCOL; no error reaches the server. Upstream
// also accepts ECONNRESET for the second client, but that error did not occur in any
// measured round on this binary, so only the alert code is pinned. h2lean matched
// every one of these values in the same rounds.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const tls = require('node:tls');
const nodeHttp2 = require('node:http2');
const h2lean = require('../../index');
const certificates = require('../fixtures-tls');
const { listen, closeServer } = require('../diff-harness');

const UNKNOWN_PROTOCOL_TIMEOUT = 250;

async function arm(lib) {
  const facts = {
    secureConnections: 0, socketCloses: 0, errors: [],
    noAlpn: [], bogusAlpn: [], noAlpnErrors: [], bogusAlpnErrors: []
  };
  const { key, cert } = certificates();
  const srv = lib.createSecureServer({
    key, cert, unknownProtocolTimeout: UNKNOWN_PROTOCOL_TIMEOUT, allowHalfOpen: true
  });
  srv.on('error', (err) => facts.errors.push(`server:${err.code || err.message}`));
  srv.on('secureConnection', (socket) => {
    facts.secureConnections++;
    socket.on('close', () => {
      facts.socketCloses++;
    });
    socket.on('error', (err) => facts.errors.push(`socket:${err.code || err.message}`));
  });
  const port = await listen(srv);

  const noAlpn = tls.connect({ port, host: '127.0.0.1', rejectUnauthorized: false });
  noAlpn.on('error', (err) => {
    facts.noAlpnErrors.push(err.code || err.name);
    facts.noAlpn.push('error');
  });
  noAlpn.on('secureConnect', () => facts.noAlpn.push('secureConnect'));
  noAlpn.on('close', () => facts.noAlpn.push('close'));
  noAlpn.resume();
  const bogusAlpn = tls.connect({
    port, host: '127.0.0.1', rejectUnauthorized: false, ALPNProtocols: ['bogus']
  });
  bogusAlpn.on('error', (err) => {
    facts.bogusAlpnErrors.push(err.code || err.name);
    facts.bogusAlpn.push('error');
  });
  bogusAlpn.on('secureConnect', () => facts.bogusAlpn.push('secureConnect'));
  bogusAlpn.on('close', () => facts.bogusAlpn.push('close'));
  bogusAlpn.resume();

  let settle;
  const bothClosed = new Promise((resolve) => {
    let closes = 0;
    const onClose = () => {
      if (++closes === 2) {
        resolve();
      }
    };
    settle = onClose;
    noAlpn.on('close', onClose);
    bogusAlpn.on('close', onClose);
  });
  const timer = setTimeout(settle, 5000);
  await bothClosed;
  clearTimeout(timer);
  await new Promise((resolve) => setTimeout(resolve, 40));
  const snapshot = {
    secureConnections: facts.secureConnections,
    socketCloses: facts.socketCloses,
    errors: [...facts.errors],
    noAlpn: [...facts.noAlpn].sort(),
    bogusAlpn: [...facts.bogusAlpn].sort(),
    noAlpnErrors: [...facts.noAlpnErrors],
    bogusAlpnErrors: [...facts.bogusAlpnErrors]
  };
  noAlpn.destroy();
  bogusAlpn.destroy();
  for (const session of srv.sessions || []) {
    session.destroy();
  }
  await closeServer(srv);
  return snapshot;
}

test('upstream server-unknown-protocol: no ALPN times out, bogus ALPN is refused', async () => {
  const native = await arm(nodeHttp2);
  const expected = {
    secureConnections: 1,
    socketCloses: 1,
    errors: [],
    noAlpn: ['close', 'secureConnect'],
    bogusAlpn: ['close', 'error'],
    noAlpnErrors: [],
    bogusAlpnErrors: ['ERR_SSL_TLSV1_ALERT_NO_APPLICATION_PROTOCOL']
  };
  assert.deepStrictEqual(native, expected, 'read off the running v26.12.1 binary');
  assert.deepStrictEqual(await arm(h2lean), expected);
});

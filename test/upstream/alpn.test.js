// Port of node's `test/parallel/test-http2-alpn.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: createSecureServer({ ALPNCallback, ALPNProtocols }) throws
// ERR_TLS_ALPN_CALLBACK_WITH_PROTOCOLS; a server with only ALPNCallback: () => 'a' sees
// 'a' on its secureConnection socket when a TLS client offers 'a', and the client sees
// 'a' too.
//
// Adaptations: node's fixtures and common.mustCall become the repository's generated
// certificate pair and recorded facts; the throw is captured as { name, code } instead of
// an assert.throws predicate, so both arms can be compared as plain objects. The client
// socket is destroyed and the server closed in a finally block; a bounded timer cannot
// leave a ref'd handle behind. Only the upstream facts are recorded — session and stream
// events are outside this scenario.
//
// Differential shape: the same script runs against node:http2 and against h2lean. The
// pinned values below were read off the running node v26.12.1 binary, not off h2lean.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const tls = require('node:tls');
const http2 = require('node:http2');
const h2lean = require('../../index');
const certificates = require('../fixtures-tls');
const { listen, closeServer } = require('../diff-harness');

function capture(fn) {
  try {
    fn();
    return null;
  } catch (err) {
    return { name: err.name, code: err.code };
  }
}

async function arm(serverLib) {
  const { key, cert } = certificates();
  const incompatible = capture(() => serverLib.createSecureServer({
    ALPNCallback: () => 'a', ALPNProtocols: ['b', 'c']
  }));
  const facts = { incompatible, serverAlpn: null, clientAlpn: null, secureConnections: 0 };
  const server = serverLib.createSecureServer({ key, cert, ALPNCallback: () => 'a' });
  server.on('secureConnection', (socket) => {
    facts.secureConnections++;
    facts.serverAlpn = String(socket.alpnProtocol);
    socket.end();
  });
  server.on('error', () => {});
  const port = await listen(server);
  const client = tls.connect({
    host: '127.0.0.1', port, rejectUnauthorized: false, ALPNProtocols: ['a']
  });
  let timer;
  try {
    await new Promise((resolve, reject) => {
      client.on('error', reject);
      client.on('secureConnect', () => {
        facts.clientAlpn = String(client.alpnProtocol);
      });
      client.on('close', resolve);
      timer = setTimeout(() => client.destroy(), 1000);
    });
  } finally {
    clearTimeout(timer);
    client.destroy();
    await closeServer(server);
  }
  return facts;
}

test('upstream: ALPNCallback negotiates a and conflicts with ALPNProtocols', async () => {
  const node = await arm(http2);
  const ours = await arm(h2lean);
  assert.deepStrictEqual(ours, node);
  assert.deepStrictEqual(node.incompatible, {
    name: 'TypeError', code: 'ERR_TLS_ALPN_CALLBACK_WITH_PROTOCOLS'
  }, 'the throw name and code were read off the running node binary');
  assert.strictEqual(node.serverAlpn, 'a',
    'the server-side ALPN value was read off the running node binary');
  assert.strictEqual(node.clientAlpn, 'a',
    'the client-side ALPN value was read off the running node binary');
  assert.strictEqual(node.secureConnections, 1);
});

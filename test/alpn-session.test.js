// An ALPNCallback that picks a protocol other than 'h2' or 'http/1.1' still
// produces a server session on node (internal/http2/core.js connectionListener
// diverts only false and 'http/1.1'), so the server emits 'session' before the
// application's 'secureConnection' listener. h2lean used to destroy such a
// socket and emit no session event at all. Differential: both arms run the
// same TLS handshake and the pinned value is node's measured event order.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const tls = require('node:tls');
const http2 = require('node:http2');
const h2lean = require('../index');
const certificates = require('./fixtures-tls');
const { listen, closeServer } = require('./diff-harness');

async function arm(serverLib) {
  const { key, cert } = certificates();
  const events = [];
  const server = serverLib.createSecureServer({ key, cert, ALPNCallback: () => 'a' });
  server.on('session', (session) => {
    events.push('session');
    events.push(`socket:${typeof session.socket}`);
  });
  server.on('secureConnection', () => {
    events.push('secureConnection');
  });
  server.on('error', () => {});
  const port = await listen(server);
  const client = tls.connect({
    host: '127.0.0.1', port, rejectUnauthorized: false, ALPNProtocols: ['a']
  });
  client.on('error', () => {});
  try {
    await new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error('ALPN handshake deadline')), 3000);
      client.once('secureConnect', () => {
        clearTimeout(timer);
        resolve();
      });
    });
    await new Promise((resolve) => setImmediate(resolve));
  } finally {
    client.destroy();
    await closeServer(server);
  }
  return events;
}

test('a non-h2 ALPNCallback still announces a server session', async () => {
  const native = await arm(http2);
  const ours = await arm(h2lean);
  assert.deepStrictEqual(ours, native);
  // Read off the running node v26.12.1 binary: the internal listener's session
  // event arrives before the application's secureConnection event.
  assert.deepStrictEqual(native, ['session', 'socket:object', 'secureConnection']);
});

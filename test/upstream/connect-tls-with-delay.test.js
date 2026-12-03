// Port of node's `test/parallel/test-http2-connect-tls-with-delay.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a (CONTRIBUTING.md §1: the upstream file is a
// scenario source, node's measured value is the expectation).
//
// Upstream scenario: a TLS socket is opened manually with ALPN h2; once its first bytes
// are readable (the server's SETTINGS have arrived), an h2 client is built over that very
// socket with options.createConnection returning it. On remoteSettings it sends a GET and
// reads the response body to end -- the point is that the pre-received SETTINGS are not
// lost between socket creation and session attachment.
//
// Adaptations: `common.fixturesDir` key/cert become the generated loopback pair from
// test/fixtures-tls.js; `common.hasCrypto` and `--expose-internals` are irrelevant and
// `common.mustCall` becomes a recorded transcript line. The peer server is always
// node:http2.createSecureServer so only the client arm changes. Client and TLS socket are
// destroyed and the server closed in a finally block. No generated `date` header takes
// part in the comparison.
//
// Node values pinned off the running v26.12.1 binary (scratch probe with the same handler
// and client script on both stacks): socket readable, remoteSettings received, response
// 200, body 'body', server handler called. No error on either side.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const tls = require('node:tls');
const h2lean = require('../../index');
const certificates = require('../fixtures-tls');
const { listen, closeServer } = require('../diff-harness');

function withTimeout(promise, label) {
  let timer;
  const guard = new Promise((_, reject) => {
    timer = setTimeout(() => reject(new Error(`timeout: ${label}`)), 6000);
  });
  return Promise.race([promise, guard]).finally(() => clearTimeout(timer));
}

async function tlsDelayArm(clientLib) {
  const lines = [];
  const push = (line) => lines.push(line);
  let socket;
  let client;
  const srv = http2.createSecureServer(certificates(), (req, res) => {
    push('server-handler');
    res.writeHead(200);
    res.end('body');
  });
  srv.on('error', (err) => push(`server-error:${err.code || err.message}`));
  try {
    const port = await listen(srv);
    const options = {
      ALPNProtocols: ['h2'], host: '127.0.0.1', servername: 'localhost',
      port, rejectUnauthorized: false
    };
    socket = await withTimeout(new Promise((resolve, reject) => {
      const s = tls.connect(options, () => resolve(s));
      s.once('error', reject);
    }), 'tls connect');
    socket.on('error', (err) => push(`socket-error:${err.code || err.message}`));
    // The delay is load-bearing: the server's SETTINGS must already be buffered.
    await withTimeout(new Promise((resolve) => {
      if (socket.readableLength > 0) {
        resolve();
      } else {
        socket.once('readable', resolve);
      }
    }), 'socket readable');
    push('socket-readable');
    client = clientLib.connect(`https://localhost:${port}`, {
      ...options, createConnection: () => socket
    });
    client.on('error', (err) => push(`client-error:${err.code || err.message}`));
    await withTimeout(new Promise((resolve) => {
      client.once('remoteSettings', (s) => {
        push(`remote-settings:${Object.keys(s).length > 0}`);
        resolve();
      });
    }), 'remote settings');
    const req = client.request({ ':path': '/' });
    req.on('error', (err) => push(`req-error:${err.code || err.message}`));
    req.on('response', (h) => push(`response:${h[':status']}`));
    req.setEncoding('latin1');
    let body = '';
    req.on('data', (chunk) => {
      body += chunk;
    });
    await withTimeout(new Promise((resolve) => {
      req.on('end', () => {
        push(`end:${body}`); resolve();
      });
      req.on('close', resolve);
      client.on('error', resolve);
    }), 'response end');
    return lines.sort();
  } finally {
    if (client) {
      client.destroy();
    }
    if (socket) {
      socket.destroy();
    }
    await closeServer(srv);
  }
}

const NODE = ['end:body', 'remote-settings:true', 'response:200', 'server-handler', 'socket-readable'];

test('upstream connect-tls-with-delay: h2 client over a TLS socket with buffered SETTINGS', async () => {
  const native = await tlsDelayArm(http2);
  const ours = await tlsDelayArm(h2lean);
  assert.deepStrictEqual(native, NODE);
  assert.deepStrictEqual(ours, native);
});

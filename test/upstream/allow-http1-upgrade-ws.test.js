// Port of node's `test/parallel/test-http2-allow-http1-upgrade-ws.js` at
// nodejs/node SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: a createSecureServer({ allowHTTP1: true }) whose 'request' event
// must not fire, with a WebSocketServer attached to the 'upgrade' event; a WebSocket
// client completes the 101 handshake and closes.
//
// Adaptations: no undici internals, no ../common/websocket-server and no C++ fixtures —
// the client is a raw tls.connect() offering only 'http/1.1' and sending the HTTP/1.1
// Upgrade request with Sec-WebSocket-Key/Version. The 'upgrade' handler writes the
// RFC 6455 handshake by hand and the recorded facts are plain objects. The mustCall
// chain becomes promise resolution, with a bounded socket timer and explicit teardown.
//
// Differential shape: the same script runs against node:http2 and against h2lean; the
// expectation is node's measured transcript, not h2lean's own behaviour. The 101 status
// line, the Sec-WebSocket-Accept value, the fact that 'request' stays silent and the
// 'upgrade' request fields below were read off the running node v26.12.1 binary.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const tls = require('node:tls');
const crypto = require('node:crypto');
const http2 = require('node:http2');
const h2lean = require('../../index');
const certificates = require('../fixtures-tls');
const { listen, closeServer } = require('../diff-harness');

const KEY = 'dGhlIHNhbXBsZSBub25jZQ==';
const GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';
const ACCEPT = crypto.createHash('sha1').update(KEY + GUID).digest('base64');
const REQUEST = 'GET /ws HTTP/1.1\r\n' +
  'Host: localhost\r\n' +
  'Connection: Upgrade\r\n' +
  'Upgrade: websocket\r\n' +
  `Sec-WebSocket-Key: ${KEY}\r\n` +
  'Sec-WebSocket-Version: 13\r\n\r\n';
const HANDSHAKE = 'HTTP/1.1 101 Switching Protocols\r\n' +
  'Upgrade: websocket\r\n' +
  'Connection: Upgrade\r\n' +
  `Sec-WebSocket-Accept: ${ACCEPT}\r\n\r\n`;

async function arm(serverLib) {
  const { key, cert } = certificates();
  const facts = { alpn: '', upgrades: [], requests: [], response: '' };
  const server = serverLib.createSecureServer({ key, cert, allowHTTP1: true });
  server.on('upgrade', (req, socket, head) => {
    facts.upgrades.push({
      url: req.url,
      alpn: String(socket.alpnProtocol),
      head: head.length,
      wsKey: req.headers['sec-websocket-key'],
      wsVersion: req.headers['sec-websocket-version']
    });
    socket.write(HANDSHAKE);
  });
  server.on('request', (req, res) => {
    facts.requests.push({ url: req.url, httpVersion: req.httpVersion });
    res.end('ordinary response');
  });
  const port = await listen(server);
  const sock = tls.connect({
    host: '127.0.0.1', port, rejectUnauthorized: false, ALPNProtocols: ['http/1.1']
  });
  let timer;
  try {
    await new Promise((resolve, reject) => {
      let settled = false;
      const finish = () => {
        if (!settled) {
          settled = true;
          resolve();
        }
      };
      sock.on('error', reject);
      sock.on('secureConnect', () => {
        facts.alpn = String(sock.alpnProtocol);
        sock.write(REQUEST);
      });
      sock.on('data', (chunk) => {
        facts.response += chunk.toString('latin1');
        // Upstream's WebSocket closes on 'open'; here the end of the 101 header block
        // is the same point, so the test does not wait for its guard timer.
        if (facts.response.includes('\r\n\r\n')) {
          finish();
        }
      });
      sock.on('close', finish);
      timer = setTimeout(() => sock.destroy(), 1000);
    });
  } finally {
    clearTimeout(timer);
    sock.destroy();
    await closeServer(server);
  }
  return facts;
}

test('upstream: allowHTTP1 passes a WebSocket upgrade to the upgrade handler', async () => {
  const node = await arm(http2);
  const ours = await arm(h2lean);
  assert.deepStrictEqual(ours, node);
  assert.strictEqual(node.response,
    'HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\n' +
    'Connection: Upgrade\r\nSec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=\r\n\r\n',
    'the 101 handshake and its accept value were read off the running node binary');
  assert.deepStrictEqual(node.upgrades, [{
    url: '/ws', alpn: 'http/1.1', head: 0,
    wsKey: KEY, wsVersion: '13'
  }], 'the upgrade request fields were read off the running node binary');
  assert.deepStrictEqual(node.requests, [],
    'node does not send an upgrade to the request handler; measured on the running binary');
  assert.strictEqual(node.alpn, 'http/1.1');
});

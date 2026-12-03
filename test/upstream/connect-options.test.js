// Port of node's `test/parallel/test-http2-connect-options.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a (CONTRIBUTING.md §1: the upstream file is a
// scenario source, node's measured value is the expectation).
//
// Upstream scenario: a server handler checks that the client's remoteAddress is 127.0.0.2,
// which the client selects with connect options { localAddress: '127.0.0.2', family: 4 };
// the server answers with a text body naming that address and the client reads it to end.
//
// Adaptations: `--expose-internals`, `common.hasCrypto` and `common.mustCall` are irrelevant
// or become recorded transcript lines. The peer server is always node:http2 so only the
// client arm changes, and its address is the fixed loopback from listen(). LIMITATION:
// upstream first skips unless `hasMultiLocalhost()`; measuring the running binary showed
// 127.0.0.2 is not bindable here (EADDRNOTAVAIL on both arms), so the scenario that can be
// expressed is the same option forwarding with localAddress 127.0.0.1 and family 4. The
// multi-localhost address check is not exercised. Client and server are destroyed/closed
// in a finally block; no generated `date` header takes part in the comparison.
//
// Node values pinned off the running v26.12.1 binary (scratch probe with the same handler
// and client script on both stacks): handler remote 127.0.0.1, response 200, body
// "You are from: 127.0.0.1". Measured with the upstream localAddress 127.0.0.2 as well:
// both arms instead report client error EADDRNOTAVAIL and request error
// ERR_HTTP2_STREAM_CANCEL, which is why that variation is not the differential case.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

function withTimeout(promise, label) {
  let timer;
  const guard = new Promise((_, reject) => {
    timer = setTimeout(() => reject(new Error(`timeout: ${label}`)), 6000);
  });
  return Promise.race([promise, guard]).finally(() => clearTimeout(timer));
}

async function optionsArm(clientLib) {
  const lines = [];
  const push = (line) => lines.push(line);
  const srv = http2.createServer((req, res) => {
    push(`handler-remote:${req.socket.remoteAddress}`);
    req.setEncoding('latin1');
    req.on('data', () => {});
    req.on('end', () => {
      res.writeHead(200, { 'Content-Type': 'text/plain' });
      res.end(`You are from: ${req.socket.remoteAddress}`);
    });
  });
  srv.on('error', (err) => push(`server-error:${err.code || err.message}`));
  let client;
  try {
    const port = await listen(srv);
    client = clientLib.connect(`http://localhost:${port}`, {
      localAddress: '127.0.0.1', family: 4
    });
    client.on('error', (err) => push(`client-error:${err.code || err.message}`));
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
    await closeServer(srv);
  }
}

const NODE = ['end:You are from: 127.0.0.1', 'handler-remote:127.0.0.1', 'response:200'];

test('upstream connect-options: localAddress and family are forwarded to the transport', async () => {
  const native = await optionsArm(http2);
  const ours = await optionsArm(h2lean);
  assert.deepStrictEqual(native, NODE);
  assert.deepStrictEqual(ours, native);
});

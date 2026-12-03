// Port of node's `test/parallel/test-http2-connect-method.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a (CONTRIBUTING.md §1: the upstream file is a
// scenario source, node's measured value is the expectation).
//
// Upstream scenario: a raw net server sends 'hello' and expects 'hello' back; an h2c proxy
// accepts CONNECT streams, dials that net server and pipes both directions. The client
// first checks that a bare CONNECT needs :authority and forbids :scheme and :path, then
// opens a valid tunnel, sends 'hello' and expects 'hello' in return.
//
// Adaptations: `common.mustCall` becomes a recorded transcript line; `assert.throws` on the
// three invalid header shapes becomes a recorded throw (constructor name, code, message).
// The peer proxy and raw net server are always node's, so only the client arm changes. All
// three invalid requests use the ephemeral net port, which is not part of the transcript.
// The client, tunnel socket and both servers are destroyed/closed in a finally block. No
// generated `date` header takes part in the comparison.
//
// Node values pinned off the running v26.12.1 binary (scratch probe with the same handlers
// and client script on both stacks): net connection/end 'hello'/close, one proxy CONNECT
// stream and its socket close, response 200, body 'hello', request end and close with
// rstCode 0, and the three synchronous throws with their exact codes and messages.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const net = require('node:net');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

function withTimeout(promise, label) {
  let timer;
  const guard = new Promise((_, reject) => {
    timer = setTimeout(() => reject(new Error(`timeout: ${label}`)), 6000);
  });
  return Promise.race([promise, guard]).finally(() => clearTimeout(timer));
}

async function methodArm(clientLib) {
  const lines = [];
  const push = (line) => lines.push(line);
  let netServer;
  let proxy;
  let client;
  let tunnelSocket;
  try {
    netServer = net.createServer((socket) => {
      push('net-connection');
      tunnelSocket = socket;
      socket.setEncoding('latin1');
      let data = '';
      socket.on('data', (chunk) => {
        data += chunk;
      });
      socket.on('end', () => push(`net-end:${data}`));
      socket.on('close', () => push('net-close'));
      socket.on('error', (err) => push(`net-error:${err.code || err.message}`));
      socket.end('hello');
    });
    netServer.on('error', (err) => push(`netServer-error:${err.code || err.message}`));
    const netPort = await listen(netServer);

    proxy = http2.createServer();
    proxy.on('error', (err) => push(`proxy-error:${err.code || err.message}`));
    proxy.on('stream', (stream, headers) => {
      if (headers[':method'] !== 'CONNECT') {
        push(`proxy-nonconnect:${headers[':method']}`);
        stream.close(http2.constants.NGHTTP2_REFUSED_STREAM);
        return;
      }
      push(`proxy-connect:${headers[':method']}`);
      const socket = net.connect(netPort, '127.0.0.1', () => {
        stream.respond();
        socket.pipe(stream);
        stream.pipe(socket);
      });
      socket.on('close', () => push('proxy-socket-close'));
      socket.on('error', () => stream.close(http2.constants.NGHTTP2_CONNECT_ERROR));
    });
    const proxyPort = await listen(proxy);

    client = clientLib.connect(`http://127.0.0.1:${proxyPort}`);
    client.on('error', (err) => push(`client-error:${err.code || err.message}`));

    for (const headers of [
      { ':method': 'CONNECT' },
      { ':method': 'CONNECT', ':authority': `localhost:${netPort}`, ':scheme': 'http' },
      { ':method': 'CONNECT', ':authority': `localhost:${netPort}`, ':path': '/' }
    ]) {
      try {
        client.request(headers);
        push('request-ok');
      } catch (err) {
        push(`throw:${err.constructor.name}:${err.code}:${err.message}`);
      }
    }

    const req = client.request({
      ':method': 'CONNECT', ':authority': `localhost:${netPort}`
    });
    req.on('error', (err) => push(`req-error:${err.code || err.message}`));
    req.on('response', (h) => push(`req-response:${h[':status']}`));
    req.setEncoding('latin1');
    let data = '';
    req.on('data', (chunk) => {
      data += chunk;
    });
    req.on('end', () => push(`req-end:${data}`));
    req.on('close', () => push(`req-close:rst=${req.rstCode}`));
    req.end('hello');
    await withTimeout(new Promise((resolve) => setTimeout(resolve, 350)), 'settle');
    return lines.sort();
  } finally {
    if (tunnelSocket) {
      tunnelSocket.destroy();
    }
    if (client) {
      client.destroy();
    }
    if (proxy) {
      await closeServer(proxy);
    }
    if (netServer) {
      await closeServer(netServer);
    }
  }
}

const NODE = [
  'net-close', 'net-connection', 'net-end:hello', 'proxy-connect:CONNECT',
  'proxy-socket-close', 'req-close:rst=0', 'req-end:hello', 'req-response:200',
  'throw:Error:ERR_HTTP2_CONNECT_AUTHORITY::authority header is required for CONNECT requests',
  'throw:Error:ERR_HTTP2_CONNECT_PATH:The :path header is forbidden for CONNECT requests',
  'throw:Error:ERR_HTTP2_CONNECT_SCHEME:The :scheme header is forbidden for CONNECT requests'
];

test('upstream connect-method: CONNECT tunnel and synchronous CONNECT header validation', async () => {
  const native = await methodArm(http2);
  const ours = await methodArm(h2lean);
  assert.deepStrictEqual(native, NODE);
  assert.deepStrictEqual(ours, native);
});

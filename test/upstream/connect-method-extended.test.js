// Port of node's `test/parallel/test-http2-connect-method-extended.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a (CONTRIBUTING.md §1: the upstream file is a
// scenario source, node's measured value is the expectation).
//
// Upstream scenario: a server advertises SETTINGS_ENABLE_CONNECT_PROTOCOL and its stream
// handler checks that an extended CONNECT arrives with :scheme http, :protocol foo,
// :authority localhost:<port> and :path '/'; it responds and ends with 'ok'. The client
// waits for remoteSettings, sends that request, and expects end and a clean close with
// rstCode 0.
//
// Adaptations: `common.mustCall` becomes a recorded transcript line; the peer server is
// always node:http2 so only the client arm changes; the authority is recorded as a fixed
// `<authority>` token because the ephemeral port differs per run. The client and its
// sessions are destroyed and the server closed in a finally block. No generated `date`
// header takes part in the comparison.
//
// Node values pinned off the running v26.12.1 binary (scratch probe with the same handler
// and client script on both stacks): remote-settings:true, server stream with
// CONNECT/http/foo/<authority>/, response 200, body 'ok', request end, and request close
// with rstCode 0.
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

async function extendedArm(clientLib) {
  const lines = [];
  const push = (line) => lines.push(line);
  const settings = { enableConnectProtocol: true };
  const srv = http2.createServer({ settings });
  srv.on('error', (err) => push(`server-error:${err.code || err.message}`));
  srv.on('stream', (stream, headers) => {
    push(`server-stream:${headers[':method']}:${headers[':scheme']}:${headers[':protocol']}:<authority>:${headers[':path']}`);
    stream.respond();
    stream.end('ok');
  });
  let client;
  try {
    const port = await listen(srv);
    client = clientLib.connect(`http://127.0.0.1:${port}`);
    client.on('error', (err) => push(`client-error:${err.code || err.message}`));
    await withTimeout(new Promise((resolve) => {
      client.once('remoteSettings', (s) => {
        push(`remote-settings:${!!s.enableConnectProtocol}`);
        resolve();
      });
    }), 'remote settings');
    const req = client.request({ ':method': 'CONNECT', ':protocol': 'foo' });
    req.on('error', (err) => push(`req-error:${err.code || err.message}`));
    req.on('response', (h) => push(`req-response:${h[':status']}`));
    req.setEncoding('latin1');
    req.on('data', (chunk) => push(`req-data:${chunk}`));
    req.on('end', () => push('req-end'));
    req.on('close', () => push(`req-close:rst=${req.rstCode}`));
    req.end();
    await withTimeout(new Promise((resolve) => setTimeout(resolve, 250)), 'settle');
    return lines.sort();
  } finally {
    if (client) {
      client.destroy();
    }
    await closeServer(srv);
  }
}

const NODE = [
  'remote-settings:true', 'req-close:rst=0', 'req-data:ok', 'req-end',
  'req-response:200', 'server-stream:CONNECT:http:foo:<authority>:/'
];

test('upstream connect-method-extended: extended CONNECT with :protocol over h2c', async () => {
  const native = await extendedArm(http2);
  const ours = await extendedArm(h2lean);
  assert.deepStrictEqual(native, NODE);
  assert.deepStrictEqual(ours, native);
});

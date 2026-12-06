// Port of node's `test/parallel/test-http2-write-empty-string.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream's single block: a compat server handler writes "1\n", an empty string,
// "2\n", another empty string and ends with "3\n". The client must receive exactly
// "1\n2\n3\n": an empty `write()` is accepted but contributes no bytes and does not
// end the response early.
//
// Adaptations: `common`, `common.mustCall` and `common.hasCrypto` are replaced by
// `node:test`, recorded facts and the harness helpers, which bind a loopback port.
// Upstream closes the server from inside the handler; here teardown is a `finally`
// with `closeServer()` so no listening handle survives the file. The generated
// `date` response header is removed before comparison. Only the server is under
// test, so the client is pinned to `node:http2` on both arms.
//
// Node values pinned (read off the running v26.12.1 binary with
// out/probe-upstream-assign-lz.js): response status 200, headers
// `{ ':status': 200, 'content-type': 'text/plain' }` after dropping `date`, and body
// exactly "1\n2\n3\n". h2lean matches all three.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, connect, closeServer, request } = require('../diff-harness');

async function arm(impl) {
  const srv = impl.createServer();
  srv.on('error', () => {});
  srv.on('request', (req, res) => {
    res.writeHead(200, { 'Content-Type': 'text/plain' });
    res.write('1\n');
    res.write('');
    res.write('2\n');
    res.write('');
    res.end('3\n');
  });
  const port = await listen(srv);
  const client = connect(port);
  try {
    const answer = await request(client, { ':path': '/' });
    const headers = { ...answer.headers };
    delete headers.date;
    for (const symbol of Object.getOwnPropertySymbols(headers)) {
      delete headers[symbol];
    }
    return { status: headers[':status'], headers, body: answer.body };
  } finally {
    client.destroy();
    await closeServer(srv);
  }
}

test('upstream write-empty-string: empty writes contribute no bytes', async () => {
  const native = await arm(http2);
  const ours = await arm(h2lean);
  const expected = {
    status: 200,
    headers: { ':status': 200, 'content-type': 'text/plain' },
    body: '1\n2\n3\n'
  };
  assert.deepStrictEqual(native, expected,
    'the response was read off the running node v26.12.1 binary');
  assert.deepStrictEqual(ours, expected);
});

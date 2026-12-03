// The client's endStream default is node's kNoPayloadMethods (internal/http2/util.js):
// DELETE, GET and HEAD close the writable half on HEADERS; OPTIONS and TRACE leave it
// open, so HEADERS alone carry no END_STREAM. CONNECT is a third shape -- its HEADERS
// carry no :path/:scheme and the tunnel needs an open writable half
// (test/upstream/client-connection-tunnelling.test.js). The wire flag is observed
// directly: a server's 'end' event also depends on the server's own response.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const net = require('node:net');
const nodeHttp2 = require('node:http2');
const h2lean = require('../../index');

const METHODS = ['GET', 'HEAD', 'DELETE', 'OPTIONS', 'TRACE'];

function withTimeout(promise, ms, label) {
  let timer;
  const deadline = new Promise((_, reject) => {
    timer = setTimeout(() => reject(new Error(`timeout: ${label}`)), ms);
  });
  return Promise.race([promise, deadline]).finally(() => clearTimeout(timer));
}

async function arm(clientLib, method) {
  let sock;
  let resolveFlag;
  const flag = new Promise((r) => {
    resolveFlag = r;
  });
  let pending = Buffer.alloc(0);
  let preface = true;
  const srv = net.createServer((s) => {
    sock = s;
    sock.on('error', () => {});
    sock.write(Buffer.from('000000040100000000', 'hex')); // empty SETTINGS
    sock.on('data', (chunk) => {
      pending = Buffer.concat([pending, chunk]);
      if (preface) {
        if (pending.length < 24) {
          return;
        }
        pending = pending.subarray(24);
        preface = false;
      }
      while (pending.length >= 9) {
        const len = pending.readUIntBE(0, 3);
        if (pending.length < 9 + len) {
          return;
        }
        const type = pending[3];
        const flags = pending[4];
        pending = pending.subarray(9 + len);
        if (type === 1) {
          resolveFlag((flags & 1) !== 0);
          return;
        }
      }
    });
  });
  await new Promise((resolve) => srv.listen(0, '127.0.0.1', resolve));
  let client;
  try {
    client = clientLib.connect(`http://127.0.0.1:${srv.address().port}`);
    client.on('error', () => {});
    const req = client.request({ ':method': method, ':path': '/' });
    req.on('error', () => {});
    return { endStream: await withTimeout(flag, 2000, `${method} HEADERS`) };
  } finally {
    if (client) {
      client.destroy();
    }
    if (sock) {
      sock.destroy();
    }
    await new Promise((resolve) => srv.close(resolve));
  }
}

test('upstream: endStream defaults follow node kNoPayloadMethods on every pair', async () => {
  const expected = {};
  for (const method of METHODS) {
    expected[method] = await arm(nodeHttp2, method);
    assert.deepStrictEqual(expected[method], {
      endStream: method === 'GET' || method === 'HEAD' || method === 'DELETE'
    }, `read off the running node binary: ${method}`);
  }
  for (const clientLib of [h2lean, nodeHttp2]) {
    for (const method of METHODS) {
      assert.deepStrictEqual(await arm(clientLib, method), expected[method],
        `client=${clientLib === h2lean ? 'h2lean' : 'node'} method=${method}`);
    }
  }
});

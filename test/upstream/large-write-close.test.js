// Port of node's `test/parallel/test-http2-large-write-close.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream's h2s server answers with a content-length promise twice the real
// body, writes two 100000-octet buffers, ends, and immediately close()s the
// stream in the same turn. The assertion is that all 200000 octets still reach
// the client before its 'close': a graceful RST_STREAM(NO_ERROR) must not cut a
// body that was already handed to the stack. Upstream's Content-Length expression
// is string multiplication, which yields the numeric promise 200000.
//
// Adaptations: the node PEM fixtures become test/fixtures-tls.js with
// rejectUnauthorized: false; mustCall/mustNotCall become recorded facts; the
// loopback port comes from the shared harness. All four client/server library
// pairs run, with bounded awaits and the client, its sessions and the TLS server
// destroyed in finally. Facts are snapshotted before teardown, and the generated
// `date` header is not compared.
//
// Node values pinned (read off the running v26.12.1 binary, three rounds per pair):
// both writes return false; client ['response', 'close'] with :status 200,
// content-length '200000', 200000 body octets, rstCode 0 and no error; server
// ['stream', 'close'] with rstCode 0 and no error. The delivery's chunk count is
// deliberately not asserted: the node client sees 25 chunks and the h2lean client
// 26 in this shape, a read-segmentation difference, while the byte total and all
// event orders agree. This shape writes non-empty DATA before close(), so it is
// not the same-turn HEADERS-discard case (test/node-version.js
// SAME_TURN_HEADERS_DISCARDED).
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const certificates = require('../fixtures-tls');
const { listen, closeServer } = require('../diff-harness');
function withTimeout(promise, ms, label) {
  let timer;
  const deadline = new Promise((_, reject) => {
    timer = setTimeout(() => reject(new Error(`timeout: ${label}`)), ms);
  });
  return Promise.race([promise, deadline]).finally(() => clearTimeout(timer));
}
async function arm(serverLib, clientLib) {
  const content = Buffer.alloc(1e5, 0x44);
  const facts = {
    client: { events: [], errors: [], status: null, contentLength: null, bytes: 0, rst: null },
    server: { events: [], errors: [], rst: null },
    writeReturns: []
  };
  const { key, cert } = certificates();
  const srv = serverLib.createSecureServer({ key, cert });
  let client;
  let resolveClose;
  let snapshot;
  const closed = new Promise((resolve) => {
    resolveClose = resolve;
  });
  srv.on('error', (err) => facts.server.errors.push(`server:${err.code}`));
  srv.on('stream', (stream) => {
    facts.server.events.push('stream');
    stream.on('error', (err) => facts.server.errors.push(err.code));
    stream.on('aborted', () => facts.server.events.push('aborted'));
    stream.on('close', () => {
      facts.server.events.push('close');
      facts.server.rst = stream.rstCode;
    });
    stream.respond({
      'content-type': 'application/octet-stream',
      'content-length': String(content.length * 2),
      vary: 'Accept-Encoding'
    });
    facts.writeReturns.push(stream.write(content));
    facts.writeReturns.push(stream.write(content));
    stream.end();
    stream.close();
  });
  const port = await listen(srv);
  try {
    client = clientLib.connect(`https://127.0.0.1:${port}`, {
      rejectUnauthorized: false
    });
    client.on('error', (err) => facts.client.errors.push(`session:${err.code}`));
    const req = client.request({ ':path': '/' });
    req.on('response', (headers) => {
      facts.client.events.push('response');
      facts.client.status = headers[':status'];
      facts.client.contentLength = headers['content-length'];
    });
    req.on('error', (err) => facts.client.errors.push(err.code));
    req.on('aborted', () => facts.client.events.push('aborted'));
    req.on('data', (chunk) => {
      facts.client.bytes += chunk.length;
    });
    req.on('close', () => {
      facts.client.events.push('close');
      facts.client.rst = req.rstCode;
      resolveClose();
    });
    req.end();
    await withTimeout(closed, 6000, 'request close');
    await new Promise((resolve) => setTimeout(resolve, 100));
    snapshot = {
      client: {
        events: [...facts.client.events],
        errors: [...facts.client.errors],
        status: facts.client.status,
        contentLength: facts.client.contentLength,
        bytes: facts.client.bytes,
        rst: facts.client.rst
      },
      server: {
        events: [...facts.server.events],
        errors: [...facts.server.errors],
        rst: facts.server.rst
      },
      writeReturns: [...facts.writeReturns]
    };
  } finally {
    if (client) {
      client.destroy();
    }
    for (const session of srv.sessions || []) {
      session.destroy();
    }
    await closeServer(srv);
  }
  return snapshot;
}
const NODE_FACTS = {
  client: {
    events: ['response', 'close'],
    errors: [],
    status: 200,
    contentLength: '200000',
    bytes: 200000,
    rst: 0
  },
  server: { events: ['stream', 'close'], errors: [], rst: 0 },
  writeReturns: [false, false]
};
test('upstream large-write-close: close(0) keeps the whole queued body', async () => {
  for (const [label, clientLib, serverLib] of [
    ['node client / node server', http2, http2],
    ['node client / h2lean server', http2, h2lean],
    ['h2lean client / node server', h2lean, http2],
    ['h2lean client / h2lean server', h2lean, h2lean]
  ]) {
    const measured = await arm(serverLib, clientLib);
    assert.deepStrictEqual(measured, NODE_FACTS, label);
  }
});

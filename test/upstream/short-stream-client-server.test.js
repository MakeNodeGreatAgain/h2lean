// Port of node's `test/parallel/test-http2-short-stream-client-server.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: a server stream responds immediately with HEADERS and pipes a
// short Readable ('test' then EOF) into the stream. The client deliberately waits
// before attaching a reader; the request must not emit 'close' in that window, and
// the late reader must still receive the whole body and the eventual close.
//
// Adaptations: `common.mustCall`, `mustCallAtLeast`, `mustNotCall`, `hasCrypto` and
// platformTimeout are replaced by recorded booleans and a bounded delay. The same
// server and client script runs on both stacks; the peer is never fixed to one
// implementation because both halves of the late-read are under test. Error sinks
// stay on the server, stream, session and request, and both clients are destroyed
// with both servers closed in finally. The generated `date` header is not compared.
//
// Node values pinned (read off the running v26.12.1 binary with
// out/probe-upstream-batch.js): the request does not close before a reader is
// attached, the response is 200 with content-type text/html, the late body is
// exactly 'test', and 'close' arrives after reading; no errors are emitted. Measured
// 3/3 rounds. h2lean agrees on every fact.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const { Readable } = require('node:stream');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

async function arm(impl) {
  const facts = {
    closeBeforeRead: false, closeAfterRead: false, status: null,
    contentType: null, body: '', errors: []
  };
  let reading = false;
  const srv = impl.createServer();
  srv.on('error', (err) => facts.errors.push(`server:${err.code || err.message}`));
  srv.on('stream', (stream) => {
    stream.on('error', (err) => facts.errors.push(`stream:${err.code || err.message}`));
    stream.respond({ ':status': 200, 'content-type': 'text/html' });
    const input = new Readable({
      read() {
        this.push('test');
        this.push(null);
      }
    });
    input.pipe(stream);
  });
  let client;
  try {
    const port = await listen(srv);
    client = impl.connect(`http://127.0.0.1:${port}`);
    client.on('error', (err) => facts.errors.push(`client:${err.code || err.message}`));
    const req = client.request();
    req.on('error', (err) => facts.errors.push(`req:${err.code || err.message}`));
    req.on('response', (headers) => {
      facts.status = headers[':status'];
      facts.contentType = headers['content-type'];
    });
    req.on('close', () => {
      facts[reading ? 'closeAfterRead' : 'closeBeforeRead'] = true;
    });
    await new Promise((resolve) => setTimeout(resolve, 100).unref());
    reading = true;
    req.setEncoding('utf8');
    await new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error('short-stream deadline')), 4000);
      req.on('data', (chunk) => {
        facts.body += chunk;
      });
      req.once('end', () => {
        clearTimeout(timer);
        resolve();
      });
    });
  } finally {
    if (client) {
      client.destroy();
    }
    await closeServer(srv);
  }
  return facts;
}

test('upstream short stream: a late reader still gets the body before close', async () => {
  const native = await arm(http2);
  const ours = await arm(h2lean);
  const expected = {
    closeBeforeRead: false,
    closeAfterRead: true,
    status: 200,
    contentType: 'text/html',
    body: 'test',
    errors: []
  };
  assert.deepStrictEqual(native, expected,
    'the close order, response headers and body were read off the running node binary');
  assert.deepStrictEqual(ours, expected);
});

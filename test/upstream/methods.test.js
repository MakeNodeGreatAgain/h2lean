// Port of node's `test/parallel/test-http2-methods.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: a server using the low-level 'stream' event accepts five
// request methods — the three common ones plus the custom tokens FOO and A_B_C —
// responds with status 200 and content-type text/html, and ends with the body
// "hello world". A single client sends one request per method and reads each
// answer to its end. The point is that an arbitrary valid HTTP token is carried
// through in :method unchanged, not that the server filters a method allowlist.
//
// Adaptations: `common`, `common.mustCall`, `common.hasCrypto` and the
// address/port plumbing are replaced by recorded facts and the diff-harness
// listen()/closeServer() helpers; the client requests are awaited instead of a
// countdown in the end callbacks. Both the node:http2 and the h2lean arm run the
// same script with a fresh server and client; every client is destroyed and every
// server closed in a finally block, and the one await is behind a bounded guard.
// The generated `date` response header is never part of the comparison.
// LIMITATION: only the five upstream methods are exercised; validity of other
// tokens is not surveyed.
//
// Node values pinned (read off the running v26.12.1 binary with scratch probe
// out/probe-api-methods.js): the server sees GET, POST, PATCH, FOO and A_B_C in
// that order with :path '/', every response has status 200 and content-type
// text/html, and every body is "hello world"; no error events on either side.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

const METHODS = ['GET', 'POST', 'PATCH', 'FOO', 'A_B_C'];

function withTimeout(promise, label) {
  let timer;
  const guard = new Promise((_, reject) => {
    timer = setTimeout(() => reject(new Error(`timeout: ${label}`)), 6000);
  });
  return Promise.race([promise, guard]).finally(() => clearTimeout(timer));
}

async function arm(impl) {
  const facts = { methods: [], statuses: [], contentTypes: [], bodies: [], errors: [] };
  const srv = impl.createServer();
  srv.on('error', (err) => facts.errors.push(`server:${err.code || err.message}`));
  srv.on('stream', (stream, headers) => {
    facts.methods.push(headers[':method']);
    stream.respond({ 'content-type': 'text/html', ':status': 200 });
    stream.end('hello world');
  });
  let client;
  try {
    const port = await listen(srv);
    client = impl.connect(`http://127.0.0.1:${port}`);
    client.on('error', (err) => facts.errors.push(`client:${err.code || err.message}`));
    await withTimeout(Promise.all(METHODS.map((method) => new Promise((resolve, reject) => {
      const req = client.request({ ':path': '/', ':method': method });
      let body = '';
      req.on('response', (headers) => {
        facts.statuses.push(headers[':status']);
        facts.contentTypes.push(headers['content-type']);
      });
      req.setEncoding('latin1');
      req.on('data', (chunk) => {
        body += chunk;
      });
      req.on('end', () => {
        facts.bodies.push(body);
        resolve();
      });
      req.on('error', reject);
      req.end();
    }))), 'method responses');
  } finally {
    if (client) {
      client.destroy();
    }
    await closeServer(srv);
  }
  return facts;
}

test('upstream methods: custom :method tokens reach the stream handler', async () => {
  const native = await arm(http2);
  const ours = await arm(h2lean);
  assert.deepStrictEqual(native, {
    methods: METHODS,
    statuses: Array(METHODS.length).fill(200),
    contentTypes: Array(METHODS.length).fill('text/html'),
    bodies: Array(METHODS.length).fill('hello world'),
    errors: []
  }, 'the method set, status, content-type and body were read off the running node binary');
  assert.deepStrictEqual(ours, native);
});

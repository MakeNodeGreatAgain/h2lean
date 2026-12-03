// Port of node's `test/parallel/test-http2-cookies.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: the low-level 'stream' handler reads two header fields that arrive as
// arrays and checks that node has already joined them -- `abc: [1, 2, 3]` becomes the string
// "1, 2, 3" (comma-space) and three `cookie` fields become "a=b; c=d; e=f" (semicolon-space).
// The handler then answers with `set-cookie` as an array of three strings and the client
// checks that the response preserves that array and its exact entries.
//
// Adaptations: `common.mustCall` becomes recorded facts; `common.hasCrypto` is irrelevant for
// h2c; `localhost` becomes the harness's fixed 127.0.0.1 loopback port. The same script runs
// against node:http2 and against h2lean, with each stack's own client, so both the encoding
// and the decoding of multi-valued headers are under test. The generated `date` header is
// deleted from the recorded response block: its value is a clock reading, compared in
// `date-header.test.js` instead. Client and server are destroyed/closed in a finally block,
// every wait is bounded, and error sinks are installed before the request is sent.
//
// Node values pinned (read off the running v26.12.1 binary): server `abc` is the string
// "1, 2, 3", server `cookie` is "a=b; c=d; e=f"; the client sees status 200, content-type
// "text/html" and `set-cookie` as an Array (Array prototype) with exactly
// ['a=b', 'c=d; Wed, 21 Oct 2015 07:28:00 GMT; Secure; HttpOnly', 'e=f']; the body is
// "hello world"; no stream, session or client error was emitted in any measured round.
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
    timer.unref();
  });
  return Promise.race([promise, guard]).finally(() => clearTimeout(timer));
}

async function cookiesArm(lib) {
  const setCookie = [
    'a=b',
    'c=d; Wed, 21 Oct 2015 07:28:00 GMT; Secure; HttpOnly',
    'e=f'
  ];
  const facts = {
    serverAbc: null, serverCookie: null, status: null, contentType: null,
    setCookie: null, setCookieIsArray: null, keys: null, body: null, error: null
  };
  const fail = (err) => {
    if (facts.error === null) {
      facts.error = err.code || err.message;
    }
  };
  const srv = lib.createServer();
  srv.on('stream', (stream, headers) => {
    facts.serverAbc = headers.abc;
    facts.serverCookie = headers.cookie;
    stream.on('error', fail);
    stream.respond({
      'content-type': 'text/html',
      ':status': 200,
      'set-cookie': setCookie
    });
    stream.end('hello world');
  });
  srv.on('error', fail);
  const port = await listen(srv);
  const client = lib.connect(`http://127.0.0.1:${port}`);
  client.on('error', fail);
  try {
    const req = client.request({
      ':path': '/',
      abc: [1, 2, 3],
      cookie: ['a=b', 'c=d', 'e=f']
    });
    req.on('error', fail);
    req.on('response', (h) => {
      const copy = { ...h };
      delete copy.date; // clock reading, pinned in date-header.test.js
      facts.status = copy[':status'];
      facts.contentType = copy['content-type'];
      facts.setCookie = copy['set-cookie'];
      facts.setCookieIsArray = Array.isArray(copy['set-cookie']);
      facts.keys = Object.keys(copy).sort();
    });
    req.setEncoding('utf8');
    let body = '';
    req.on('data', (chunk) => {
      body += chunk;
    });
    req.on('end', () => {
      facts.body = body;
    });
    await withTimeout(new Promise((resolve) => req.once('close', resolve)), 'cookies close');
  } finally {
    client.destroy();
    await closeServer(srv);
  }
  return facts;
}

test('upstream cookies: multi-valued request fields and a set-cookie array', async () => {
  const node = await cookiesArm(http2);
  const ours = await cookiesArm(h2lean);
  assert.deepStrictEqual(node, {
    serverAbc: '1, 2, 3',
    serverCookie: 'a=b; c=d; e=f',
    status: 200,
    contentType: 'text/html',
    setCookie: ['a=b', 'c=d; Wed, 21 Oct 2015 07:28:00 GMT; Secure; HttpOnly', 'e=f'],
    setCookieIsArray: true,
    keys: [':status', 'content-type', 'set-cookie'],
    body: 'hello world',
    error: null
  }, 'all values were read off the running v26.12.1 binary');
  assert.deepStrictEqual(ours, node);
});

// Port of node's `test/parallel/test-http2-multiheaders.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: a null-prototype header object repeats six regular names in
// different case spellings, including `accept` as an array and names that clash
// with Object properties (`constructor`, `__proto__`). The server checks the
// folded values in the incoming headers, sends the same object as its response,
// and the client checks the same folded values back. It exercises canonical
// case-insensitive joining and safe delivery of prototype-like header names.
//
// Adaptations: `common`, `common.mustCall` and `common.hasCrypto` become recorded
// facts and explicit counts; `localhost` becomes a loopback port. The client is
// node's `http2.connect` on both arms while the server implementation varies; the
// header object and application script are identical. The generated `date` header
// is stripped and the authority is left out of the recorded view. Both waits are
// bounded, all handles close in `finally`, and every emitter has an error sink.
//
// Node values pinned (read off the running v26.12.1 binary): both sides report
// accept 'abc, def, ghijklmnop' and www-authenticate, proxy-authenticate, x-foo,
// constructor and __proto__ as 'foo, bar, baz'; the server sees 10 keys including
// the four pseudo-headers, the final response 7 string keys after `date` is
// ignored; the request is GET on '/' with scheme 'http'; no errors in 3/3 rounds.
// Node's response headers also carry Symbol(sensitiveHeaders) = [], which is left
// out of the recorded view.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, connect, closeServer } = require('../diff-harness');

const src = { __proto__: null };
src.accept = ['abc', 'def'];
src.Accept = 'ghijklmnop';
src['www-authenticate'] = 'foo';
src['WWW-Authenticate'] = 'bar';
src['WWW-AUTHENTICATE'] = 'baz';
src['proxy-authenticate'] = 'foo';
src['Proxy-Authenticate'] = 'bar';
src['PROXY-AUTHENTICATE'] = 'baz';
src['x-foo'] = 'foo';
src['X-Foo'] = 'bar';
src['X-FOO'] = 'baz';
src.constructor = 'foo';
src.Constructor = 'bar';
src.CONSTRUCTOR = 'baz';
src.__proto__ = 'foo';
src.__PROTO__ = 'bar';
src.__Proto__ = 'baz';

const FOLDED = {
  accept: 'abc, def, ghijklmnop',
  'www-authenticate': 'foo, bar, baz',
  'proxy-authenticate': 'foo, bar, baz',
  'x-foo': 'foo, bar, baz',
  constructor: 'foo, bar, baz',
  protoHeader: 'foo, bar, baz'
};

function compact(headers) {
  const view = Object.fromEntries(Object.entries(headers)
    .filter(([name]) => name !== 'date'));
  const copy = {
    accept: view.accept,
    'www-authenticate': view['www-authenticate'],
    'proxy-authenticate': view['proxy-authenticate'],
    'x-foo': view['x-foo'],
    constructor: view.constructor,
    protoHeader: view['__proto__'],
    count: Object.keys(view).length
  };
  for (const name of [':path', ':scheme', ':method', ':status']) {
    if (view[name] !== undefined) {
      copy[name] = view[name];
    }
  }
  return copy;
}

function bounded(promise, label) {
  let timer;
  return Promise.race([
    promise,
    new Promise((_, reject) => {
      timer = setTimeout(() => reject(new Error('timeout ' + label)), 6000);
    })
  ]).finally(() => clearTimeout(timer));
}

async function arm(serverLib) {
  const facts = { serverHeaders: null, responseHeaders: null, errors: [] };
  const sink = (err) => {
    facts.errors.push({ code: err.code, message: err.message });
  };
  const server = serverLib.createServer();
  let serverStreamClosed;
  const streamDone = new Promise((resolve) => {
    serverStreamClosed = resolve;
  });
  server.on('error', sink);
  server.on('stream', (stream, headers) => {
    facts.serverHeaders = compact(headers);
    stream.on('error', sink);
    stream.on('close', serverStreamClosed);
    stream.respond(src);
    stream.end();
  });
  const port = await listen(server);
  const client = connect(port);
  client.on('error', sink);
  try {
    const req = client.request(src);
    req.on('response', (headers) => {
      facts.responseHeaders = compact(headers);
    });
    req.on('error', sink);
    const requestDone = new Promise((resolve) => req.on('close', resolve));
    await bounded(Promise.all([requestDone, streamDone]), 'multiheaders:close');
  } finally {
    client.destroy();
    await closeServer(server);
  }
  return facts;
}

test('upstream multiheaders: case-variant duplicates fold on both sides', async () => {
  const node = await arm(http2);
  const ours = await arm(h2lean);
  assert.deepStrictEqual(ours, node);
  assert.deepStrictEqual(node.serverHeaders, {
    ...FOLDED, ':path': '/', ':scheme': 'http', ':method': 'GET', count: 10
  }, 'read off the running node binary');
  assert.deepStrictEqual(node.responseHeaders, { ...FOLDED, ':status': 200, count: 7 });
  assert.deepStrictEqual(node.errors, []);
});

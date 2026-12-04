// Port of node's `test/parallel/test-http2-multiheaders-raw.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: a client sends a null-prototype header object holding three
// case-variant spellings of `www-authenticate` and one comma-joined `test` value.
// The server's `stream` handler reads the fourth argument (`rawHeaders`) and
// asserts every occurrence is preserved, lower-cased and in wire order, then
// reflects the same object as its response. The subject is duplicate preservation,
// not the folded view of the headers.
//
// Adaptations: `common`, `common.mustCall` and `common.hasCrypto` become recorded
// facts and explicit counts; `localhost` becomes a loopback port. The client is
// node's `http2.connect` on both arms, so only the server implementation varies;
// the application script and header object are identical. The generated `date`
// header is stripped from the response comparison, and the authority is recorded
// as a port placeholder. Both waits are bounded and all handles close in `finally`.
//
// Node values pinned (read off the running v26.12.1 binary): server `rawHeaders`
// is [':method','GET',':authority','127.0.0.1:<port>',':scheme','http',':path','/',
// 'www-authenticate','foo','www-authenticate','bar','www-authenticate','baz',
// 'test','foo, bar, baz']; the folded value of each repeated field is
// 'foo, bar, baz' on both the server and the client; one stream closes per side and
// no error is observed (3/3 rounds). Node's response header object also carries
// Symbol(sensitiveHeaders) = [], which is left out of the recorded view.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, connect, closeServer } = require('../diff-harness');

const src = { __proto__: null };
src['www-authenticate'] = 'foo';
src['WWW-Authenticate'] = 'bar';
src['WWW-AUTHENTICATE'] = 'baz';
src.test = 'foo, bar, baz';

function bounded(promise, label) {
  let timer;
  return Promise.race([
    promise,
    new Promise((_, reject) => {
      timer = setTimeout(() => reject(new Error('timeout ' + label)), 6000);
    })
  ]).finally(() => clearTimeout(timer));
}

function normalizeRaw(raw) {
  return raw.map((value, index) => (index > 0 && raw[index - 1] === ':authority'
    ? '127.0.0.1:<port>'
    : value));
}

function normalizeAuthority(headers) {
  const copy = { ...headers };
  if (typeof copy[':authority'] === 'string') {
    copy[':authority'] = '127.0.0.1:<port>';
  }
  return copy;
}

function withoutDate(headers) {
  if (headers === null) {
    return null;
  }
  return Object.fromEntries(Object.entries(headers).filter(([name]) => name !== 'date'));
}

async function arm(serverLib) {
  const facts = {
    serverRaw: null, serverHeaders: null, serverStreamClosed: 0,
    responseHeaders: null, responseRaw: null, errors: []
  };
  const sink = (where) => (err) => {
    facts.errors.push({ where, code: err.code, message: err.message });
  };
  const server = serverLib.createServer();
  let serverStreamClosed;
  const streamDone = new Promise((resolve) => {
    serverStreamClosed = resolve;
  });
  server.on('error', sink('server'));
  server.on('stream', (stream, headers, flags, raw) => {
    facts.serverHeaders = normalizeAuthority(headers);
    facts.serverRaw = normalizeRaw(raw);
    stream.on('error', sink('server-stream'));
    stream.on('close', () => {
      facts.serverStreamClosed++;
      serverStreamClosed();
    });
    stream.respond(src);
    stream.end();
  });
  const port = await listen(server);
  const client = connect(port);
  client.on('error', sink('client'));
  try {
    const req = client.request(src);
    req.on('response', (headers, flags, raw) => {
      facts.responseHeaders = withoutDate(headers);
      facts.responseRaw = normalizeRaw(raw);
    });
    req.on('error', sink('request'));
    const requestDone = new Promise((resolve) => req.on('close', resolve));
    await bounded(Promise.all([requestDone, streamDone]), 'multiheaders-raw:close');
  } finally {
    client.destroy();
    await closeServer(server);
  }
  return facts;
}

test('upstream multiheaders raw: duplicate case-variant names survive on the wire', async () => {
  const node = await arm(http2);
  const ours = await arm(h2lean);
  assert.deepStrictEqual(ours, node);
  assert.deepStrictEqual(node.serverRaw, [
    ':method', 'GET', ':authority', '127.0.0.1:<port>', ':scheme', 'http',
    ':path', '/', 'www-authenticate', 'foo', 'www-authenticate', 'bar',
    'www-authenticate', 'baz', 'test', 'foo, bar, baz'
  ], 'read off the running node binary');
  assert.strictEqual(node.serverHeaders['www-authenticate'], 'foo, bar, baz');
  assert.deepStrictEqual(node.responseHeaders, {
    ':status': 200, 'www-authenticate': 'foo, bar, baz', test: 'foo, bar, baz'
  });
  assert.strictEqual(node.serverStreamClosed, 1);
  assert.deepStrictEqual(node.errors, []);
});

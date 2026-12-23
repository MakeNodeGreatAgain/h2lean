// Item 49: a plain 'stream' listener gets the eagerly built request header
// object, as on node -- a plain object, not a Proxy. Its visible surface is
// pinned against node: keys and order, values, null prototype,
// sensitiveHeaders symbol, descriptors and mutation/freeze semantics.
// shareHeaders keeps its eager frozen shared object.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../index');
const { Http2Session } = require('../lib/Http2Session');
const { listen, connect, request, closeServer } = require('./diff-harness');

const KS = http2.sensitiveHeaders;
const A = {
  ':method': 'GET', ':path': '/a?q=1', ':scheme': 'http', ':authority': 'localhost',
  accept: '*/*', 'user-agent': 'probe/1.0'
};
const ANSWER = Object.freeze({ ':status': 200 });

async function exchange(server, requests = 1) {
  const port = await listen(server);
  const client = connect(port);
  for (let i = 0; i < requests; i++) {
    await request(client, A);
  }
  client.destroy();
  await closeServer(server);
}

test('plain stream listener gets an eagerly built header object', async () => {
  const original = Http2Session.prototype._toObject;
  let builds = 0;
  Http2Session.prototype._toObject = function (...args) {
    builds++;
    return original.apply(this, args);
  };
  const seen = [];
  const srv = h2lean.createServer();
  srv.on('stream', (stream) => {
    seen.push(stream._reqMethod, stream._reqPath);
    stream.respond(ANSWER, { endStream: true });
  });
  try {
    await exchange(srv, 3);
  } finally {
    Http2Session.prototype._toObject = original;
  }
  assert.strictEqual(builds, 3, 'one eager build per plain stream request');
  assert.deepStrictEqual(seen, ['GET', '/a?q=1', 'GET', '/a?q=1', 'GET', '/a?q=1']);
});

test('plain stream headers have the eager surface, identity and writes survive', async () => {
  const seen = [];
  const srv = h2lean.createServer();
  srv.on('stream', (stream, headers) => {
    const before = {
      proxy: require('node:util').types.isProxy(headers),
      keys: Object.keys(headers),
      proto: Object.getPrototypeOf(headers),
      path: headers[':path'],
      method: headers[':method'],
      accept: headers.accept,
      sensitive: headers[KS],
      symbolKeys: Object.getOwnPropertySymbols(headers).length,
      descriptor: Object.getOwnPropertyDescriptor(headers, 'accept')
    };
    const held = headers;
    headers.accept = 'text/plain';
    seen.push({
      before,
      identity: held === headers && held.accept === 'text/plain',
      acceptAfterWrite: headers.accept,
      keysAfterWrite: Object.keys(headers),
      json: JSON.parse(JSON.stringify(headers)).accept,
      frozen: Object.isFrozen(headers),
      has: 'user-agent' in headers,
      deleted: (delete headers['user-agent'], headers['user-agent'])
    });
    stream.respond(ANSWER, { endStream: true });
  });
  await exchange(srv);
  const s = seen[0];
  assert.strictEqual(s.before.proxy, false);
  assert.deepStrictEqual(s.before.keys,
    [':method', ':path', ':scheme', ':authority', 'accept', 'user-agent']);
  assert.strictEqual(s.before.proto, null);
  assert.strictEqual(s.before.method, 'GET');
  assert.strictEqual(s.before.path, '/a?q=1');
  assert.strictEqual(s.before.accept, '*/*');
  assert.deepStrictEqual(s.before.sensitive, []);
  assert.strictEqual(s.before.symbolKeys, 1);
  assert.deepStrictEqual(s.before.descriptor, {
    value: '*/*', writable: true, enumerable: true, configurable: true
  });
  assert.strictEqual(s.identity, true);
  assert.strictEqual(s.acceptAfterWrite, 'text/plain');
  assert.strictEqual(s.json, 'text/plain');
  assert.deepStrictEqual(s.keysAfterWrite, s.before.keys);
  assert.strictEqual(s.frozen, false);
  assert.strictEqual(s.has, true);
  assert.strictEqual(s.deleted, undefined);
});

test('freezing plain stream headers pins their keys', async () => {
  const seen = [];
  const srv = h2lean.createServer();
  srv.on('stream', (stream, headers) => {
    Object.freeze(headers);
    seen.push({
      frozen: Object.isFrozen(headers),
      keys: Object.keys(headers),
      path: headers[':path'],
      descriptor: Object.getOwnPropertyDescriptor(headers, ':path')
    });
    stream.respond(ANSWER, { endStream: true });
  });
  await exchange(srv);
  assert.deepStrictEqual(seen[0], {
    frozen: true,
    keys: [':method', ':path', ':scheme', ':authority', 'accept', 'user-agent'],
    path: '/a?q=1',
    descriptor: {
      value: '/a?q=1', writable: false, enumerable: true, configurable: false
    }
  });
});

test('shareHeaders stays eager, frozen and shared', async () => {
  const seen = [];
  const srv = h2lean.createServer({ shareHeaders: true });
  srv.on('stream', (stream, headers) => {
    seen.push(headers);
    stream.respond(ANSWER, { endStream: true });
  });
  await exchange(srv, 8);
  assert.strictEqual(require('node:util').types.isProxy(seen[7]), false);
  assert.strictEqual(seen[7], seen[6], 'the settled block is shared');
  assert.strictEqual(Object.isFrozen(seen[7]), true);
  assert.strictEqual(seen[7][':path'], '/a?q=1');
});

test('compat and a stream listener share the same header object', async () => {
  let eventHeaders;
  let requestHeaders;
  const srv = h2lean.createServer({}, (req, res) => {
    requestHeaders = req.headers;
    req.resume();
    res.end('ok');
  });
  srv.on('stream', (stream, headers) => {
    eventHeaders = headers;
  });
  await exchange(srv);
  assert.strictEqual(requestHeaders, eventHeaders);
  assert.strictEqual(requestHeaders[':path'], '/a?q=1');
});

test('plain stream header objects match node on both stacks', async () => {
  const snapshot = async (impl) => {
    const seen = [];
    const srv = impl.createServer();
    srv.on('stream', (stream, headers) => {
      seen.push({
        isProxy: require('node:util').types.isProxy(headers),
        proto: Object.getPrototypeOf(headers),
        keys: Object.keys(headers),
        symbols: Object.getOwnPropertySymbols(headers).map(String),
        values: Object.keys(headers).map((k) => headers[k]),
        descriptor: Object.getOwnPropertyDescriptor(headers, 'accept'),
        sensitive: headers[KS]
      });
      stream.respond(ANSWER, { endStream: true });
    });
    await exchange(srv);
    return seen;
  };
  assert.deepStrictEqual(await snapshot(h2lean), await snapshot(http2));
});

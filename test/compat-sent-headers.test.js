// `stream.sentHeaders` on a compat response: compat passes its own `_headers` map to
// respond(), and every public mutator refuses writes once headersSent is true, so h2lean
// skips the eager view and the getter folds it from `_sentSrc` on first read. The stream
// API's unfrozen caller maps still get the respond()-time snapshot, as on node.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../index');
const { listen, connect, request, closeServer } = require('./diff-harness');

async function exchange(impl, setup, options) {
  const facts = {};
  const server = impl.createServer(options);
  setup(server, facts);
  const port = await listen(server);
  const client = connect(port);
  try {
    await request(client);
  } finally {
    client.destroy();
    await closeServer(server);
  }
  return facts;
}

test('compat sentHeaders has :status, response headers and a null prototype', async () => {
  const snapshot = (impl) => exchange(impl, (server, facts) => {
    server.on('request', (req, res) => {
      res.writeHead(200, { 'x-foo': 'bar', 'content-type': 'text/plain' });
      res.end('ok');
      const sent = res.stream.sentHeaders;
      facts.proto = Object.getPrototypeOf(sent) === null ? 'null' : 'other';
      facts.status = sent[':status'];
      facts.xFoo = sent['x-foo'];
      facts.contentType = sent['content-type'];
      facts.dateType = typeof sent.date;
      facts.keys = Object.keys(sent).sort().join(',');
      facts.isLiveMap = sent === res._headers;
    });
  });
  // Read off a live node v26.15.0 compat server.
  const expected = {
    proto: 'null', status: 200, xFoo: 'bar', contentType: 'text/plain',
    dateType: 'string', keys: ':status,content-type,date,x-foo', isLiveMap: false
  };
  assert.deepStrictEqual(await snapshot(http2), expected);
  assert.deepStrictEqual(await snapshot(h2lean), expected);
});

test('compat sentHeaders folds the live response map lazily on first read', async () => {
  const facts = await exchange(h2lean, (server, facts) => {
    server.on('request', (req, res) => {
      res.writeHead(200, { 'x-foo': 'bar' });
      res.end('ok');
      // No eager view: the getter builds it from _sentSrc (the response's own map).
      facts.noEagerView = res.stream._sentView === undefined;
      facts.sameSource = res.stream._sentSrc === res._headers;
      // Only a write straight to the private map can observe the lazy fold; public
      // mutators all refuse once headersSent is true.
      res._headers['x-private'] = 'late';
      try {
        res.setHeader('x-public', 'no');
        facts.publicMutator = 'allowed';
      } catch (err) {
        facts.publicMutator = err.code;
      }
      const sent = res.stream.sentHeaders;
      facts.late = sent['x-private'];
      facts.status = sent[':status'];
      facts.xFoo = sent['x-foo'];
      facts.dateType = typeof sent.date;
      facts.isLiveMap = sent === res._headers;
      facts.stable = res.stream.sentHeaders === sent;
    });
  });
  assert.deepStrictEqual(facts, {
    noEagerView: true,
    sameSource: true,
    publicMutator: 'ERR_HTTP2_HEADERS_SENT',
    late: 'late',
    status: 200,
    xFoo: 'bar',
    dateType: 'string',
    isLiveMap: false,
    stable: true
  });
});

test('stream API still snapshots an unfrozen object in respond()', async () => {
  const snapshot = (impl) => exchange(impl, (server, facts) => {
    server.on('stream', (stream) => {
      stream.on('error', () => {});
      const headers = { ':status': 201, abc: 'one' };
      stream.respond(headers, { endStream: true });
      headers.abc = 'TWO';
      headers.late = 'LATE';
      facts.eagerView = stream._sentView !== undefined;
      const sent = stream.sentHeaders;
      facts.proto = Object.getPrototypeOf(sent) === null ? 'null' : 'other';
      facts.abc = sent.abc;
      facts.late = sent.late;
      facts.status = sent[':status'];
      facts.stable = stream.sentHeaders === sent;
    });
  });
  // Read off a live node v26.15.0 server.
  const expected = {
    proto: 'null', abc: 'one', late: undefined, status: 201, stable: true
  };
  const ours = await snapshot(h2lean);
  const node = await snapshot(http2);
  assert.strictEqual(ours.eagerView, true);
  delete ours.eagerView;
  delete node.eagerView;
  assert.deepStrictEqual(node, expected);
  assert.deepStrictEqual(ours, expected);
});

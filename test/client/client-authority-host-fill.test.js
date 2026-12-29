// Client request() :authority fill versus an application-supplied host header.
// node's object path fills :authority only when getAuthority(headersObject) is
// undefined -- the caller supplied neither :authority nor host
// (internal/http2/util.js:731, getAuthority at :978). The array path scans only
// pseudo names (:639-658), so a host entry is invisible to it and :authority is
// filled from the session regardless. The recorded origin follows getAuthority
// (:756 object, :711 array). Every case here is a differential: the same headers
// map goes out from a node:http2 client and an h2lean client to the same live
// node:http2 server, and the decoded wire and the stream origin must match.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

const WIRE_KEYS = [':method', ':scheme', ':path', ':authority', 'host'];

function sendOnce(impl, port, headers) {
  return new Promise((resolve, reject) => {
    const client = impl.connect(`http://127.0.0.1:${port}`);
    client.on('error', (err) => {
      client.destroy();
      reject(err);
    });
    const req = client.request(headers, { endStream: true });
    const originSym = Object.getOwnPropertySymbols(req)
      .find((s) => s.description === 'origin');
    // drain the response: an unread body holds the stream open past 'end'
    req.on('data', () => {});
    req.on('error', (err) => {
      client.destroy();
      reject(err);
    });
    req.on('close', () => {
      const origin = impl === h2lean ? req._origin : req[originSym];
      const defaultOrigin = impl === h2lean ? client._defaultOrigin : undefined;
      client.close(() => resolve({ origin, defaultOrigin }));
    });
  });
}

// One headers shape, both client stacks, one server per shape: the server
// decodes what each client put on the wire, so a difference between the arms is
// an implementation difference and not server-side noise.
async function runShape(name, headers) {
  const seen = [];
  const srv = http2.createServer();
  srv.on('stream', (stream, h) => {
    const wire = {};
    for (const k of WIRE_KEYS) {
      if (h[k] !== undefined) {
        wire[k] = h[k];
      }
    }
    seen.push(wire);
    stream.respond({ ':status': 200 });
    stream.end('ok');
  });
  srv.on('error', () => {});
  const port = await listen(srv);
  let nodeRes;
  let leanRes;
  try {
    nodeRes = await sendOnce(http2, port, headers);
    leanRes = await sendOnce(h2lean, port, headers);
    assert.strictEqual(seen.length, 2,
      `${name}: the two arms did not each put one request on the wire`);
  } finally {
    await closeServer(srv);
  }
  return { wire: seen, nodeOrigin: nodeRes.origin, leanOrigin: leanRes.origin,
    leanDefaultOrigin: leanRes.defaultOrigin };
}

test('object form: host alone suppresses the :authority fill on both stacks', async () => {
  const { wire, nodeOrigin, leanOrigin } = await runShape(
    'object host only', { ':path': '/', host: 'app.example:1' });
  const expected = {
    ':method': 'GET', ':scheme': 'http', ':path': '/', host: 'app.example:1'
  };
  assert.deepStrictEqual(wire[0], expected, 'node client wire');
  assert.deepStrictEqual(wire[1], expected, 'h2lean client wire');
  // node records the origin from getAuthority() after completion: app's host
  // here (util.js:756). h2lean's _origin must agree.
  assert.strictEqual(nodeOrigin, 'http://app.example:1', 'node stream origin');
  assert.strictEqual(leanOrigin, 'http://app.example:1', 'h2lean stream origin');
});

test('object form: app :authority and host both ride the wire, unchanged', async () => {
  const { wire, nodeOrigin, leanOrigin } = await runShape(
    'object authority+host',
    { ':authority': 'a.example:1', host: 'b.example:2', ':path': '/' });
  const expected = {
    ':method': 'GET', ':scheme': 'http', ':path': '/',
    ':authority': 'a.example:1', host: 'b.example:2'
  };
  assert.deepStrictEqual(wire[0], expected, 'node client wire');
  assert.deepStrictEqual(wire[1], expected, 'h2lean client wire');
  // getAuthority() prefers :authority over host (util.js:983).
  assert.strictEqual(nodeOrigin, 'http://a.example:1', 'node stream origin');
  assert.strictEqual(leanOrigin, 'http://a.example:1', 'h2lean stream origin');
});

test('object form: neither :authority nor host fills from the session, unchanged', async () => {
  const { wire, nodeOrigin, leanOrigin, leanDefaultOrigin } = await runShape(
    'object empty', {});
  // The filled :authority is the session authority, port included: pin the
  // shape and take the port from the node arm rather than duplicating it.
  assert.deepStrictEqual(wire[1], wire[0], 'h2lean wire equals node wire');
  assert.deepStrictEqual(wire[0], {
    ':method': 'GET', ':scheme': 'http', ':path': '/',
    ':authority': wire[0][':authority']
  });
  const authority = wire[0][':authority'];
  assert.match(authority, /^127\.0\.0\.1:\d+$/, ':authority filled from the session');
  assert.strictEqual(nodeOrigin, `http://${authority}`, 'node stream origin');
  assert.strictEqual(leanOrigin, `http://${authority}`, 'h2lean stream origin');
  assert.strictEqual(leanDefaultOrigin, `http://${authority}`, 'h2lean default origin');
});

test('array form: host entry is ignored, :authority still filled from the session', async () => {
  const { wire, nodeOrigin, leanOrigin, leanDefaultOrigin } = await runShape(
    'array host only', [':path', '/', 'host', 'app.example:1']);
  // node's array path (util.js:672) never sees the host entry: the fill
  // happens and the origin is the session authority (:711 -- headers['host']
  // is a string index on an array, undefined).
  assert.deepStrictEqual(wire[1], wire[0], 'h2lean wire equals node wire');
  assert.deepStrictEqual(wire[0], {
    ':method': 'GET', ':scheme': 'http', ':path': '/',
    ':authority': wire[0][':authority'], host: 'app.example:1'
  });
  const authority = wire[0][':authority'];
  assert.match(authority, /^127\.0\.0\.1:\d+$/, ':authority filled from the session');
  assert.strictEqual(nodeOrigin, `http://${authority}`, 'node stream origin');
  assert.strictEqual(leanOrigin, `http://${authority}`, 'h2lean stream origin');
  assert.strictEqual(leanDefaultOrigin, `http://${authority}`, 'h2lean default origin');
});

test('object form: app :scheme and :authority override the session origin', async () => {
  const { wire, nodeOrigin, leanOrigin } = await runShape(
    'object scheme+authority',
    { ':scheme': 'https', ':authority': 'app.example:1', ':path': '/' });
  assert.deepStrictEqual(wire[1], wire[0], 'h2lean wire equals node wire');
  assert.strictEqual(nodeOrigin, 'https://app.example:1', 'node stream origin');
  assert.strictEqual(leanOrigin, 'https://app.example:1', 'h2lean stream origin');
});

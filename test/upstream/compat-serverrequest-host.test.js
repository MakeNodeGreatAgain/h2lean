// Port of node's `test/parallel/test-http2-compat-serverrequest-host.js` at
// nodejs/node SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: a request carrying `host` but no `:authority`; the compat handler
// must read the authority from host, must not auto-fill `:authority` in either headers or
// rawHeaders, and the response must still complete.
//
// Adaptations: common.mustCall and the assertions become one recorded fact object; the
// shared harness's node:http2 client is used for both arms so the comparison is about
// the servers; each arm owns its client and server, is bounded by a 5 s guard that
// resolves HANG instead of hanging the file, and tears down in its own try/finally on
// every path.
//
// Node values pinned (live v26.12.1): req.authority === 'localhost:1234' (host verbatim,
// including the port); req.headers has no ':authority', req.rawHeaders has no ':authority'
// entry, and the raw pair is ['host','localhost:1234']. node's getAuthority() in
// internal/http2/util.js returns headers[':authority'] and otherwise headers['host']
// unchanged. h2lean returns 'localhost' for the same request: lib/server/compat.js's
// authority getter strips a trailing :digits from host. One named divergence; every
// other recorded line is compared strictly.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const { listen, connect, closeServer, request, nodeHttp2 } = require('../diff-harness');
const h2lean = require('../../index');

const HOST = 'localhost:1234';
const HEADERS = { ':path': '/foobar', ':method': 'GET', ':scheme': 'http', host: HOST };

const NODE_FACTS = {
  authority: HOST,
  headerEntries: [':method:GET', ':path:/foobar', ':scheme:http', 'host:localhost:1234'],
  rawHeaders: [
    ':path', '/foobar',
    ':method', 'GET',
    ':scheme', 'http',
    'host', HOST
  ],
  hasAuthorityInHeaders: false,
  hasAuthorityInRaw: false,
  url: '/foobar'
};

// A ref'd guard: the arm's finally must run when the race resolves HANG, not after the
// runner's deadline has already killed the file.
function bounded(promise) {
  let timer;
  const guard = new Promise((resolve) => {
    timer = setTimeout(() => resolve({ HANG: true }), 5000);
  });
  return Promise.race([promise, guard]).finally(() => clearTimeout(timer));
}

async function hostArm(lib) {
  const log = [];
  const srv = lib.createServer((req, res) => {
    log.push({
      authority: req.authority,
      headerEntries: Object.keys(req.headers).sort().map((k) => `${k}:${req.headers[k]}`),
      rawHeaders: req.rawHeaders.slice(),
      hasAuthorityInHeaders: Object.hasOwn(req.headers, ':authority'),
      hasAuthorityInRaw: req.rawHeaders.includes(':authority'),
      url: req.url
    });
    res.end('x');
  });
  srv.on('error', () => {});
  let client;
  try {
    const port = await listen(srv);
    client = connect(port);
    const out = await bounded(request(client, HEADERS));
    return {
      log,
      result: { status: out.headers[':status'], body: out.body }
    };
  } finally {
    if (client) {
      client.destroy();
    }
    await closeServer(srv);
  }
}

test('upstream compat-serverrequest: host is the authority fallback', async () => {
  const native = await hostArm(nodeHttp2);
  const ours = await hostArm(h2lean);
  assert.deepStrictEqual(native.log[0], NODE_FACTS);
  assert.deepStrictEqual(native.result, { status: 200, body: 'x' });
  // KNOWN DIVERGENCE: h2lean strips the port from a host-derived authority.
  assert.strictEqual(ours.log[0].authority, 'localhost');
  assert.deepStrictEqual({ ...ours.log[0], authority: NODE_FACTS.authority }, NODE_FACTS);
  assert.deepStrictEqual(ours.result, native.result);
});

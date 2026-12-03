// Port of node's `test/parallel/test-http2-compat-serverrequest-headers.js` at
// nodejs/node SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: two requests against a createServer() compat handler. The first
// checks the Http2ServerRequest helpers (path/method/scheme/url/authority, headers,
// rawHeaders), the url and method setters, and the two method validation throws; the
// second sends pseudo-headers interleaved with regular ones and checks that rawHeaders
// holds every pseudo-header first, in wire order, then the regular headers in wire order.
//
// Adaptations: mustCall counters become one recorded fact object; the client is the
// shared harness's node:http2 client for both arms, so only the server implementation
// differs; each arm owns its client and server, is bounded by a 5 s guard that resolves
// HANG instead of hanging the file, and tears down in its own try/finally on every path.
// The authority is a fixed literal rather than the listener's port: only its value as
// seen by the handler matters, and a literal keeps both arms identical.
//
// Node values pinned (live v26.12.1): path is undefined, the four getters return the
// request's fields, rawHeaders is ['path','value', ...] in wire order with pseudo-headers
// first, url/method accept reassignment, and the bad method throws are
// ERR_INVALID_ARG_VALUE/TypeError with "The argument 'method' is invalid. Received '   '"
// and ERR_INVALID_ARG_TYPE/TypeError with 'The "method" argument must be of type string.
// Received type boolean (true)'. Both the TypeError name and the full messages are
// node's internal/errors.js E(..., TypeError) output, reached from `set method()` in
// internal/http2/compat.js through validateString() and ERR_INVALID_ARG_VALUE. h2lean
// throws plain Errors with the same two codes but terse messages: one named divergence.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const { listen, connect, closeServer, request, nodeHttp2 } = require('../diff-harness');
const h2lean = require('../../index');

const AUTHORITY = 'localhost:1234';
const HEADERS = {
  ':path': '/foobar',
  ':method': 'GET',
  ':scheme': 'http',
  ':authority': AUTHORITY,
  'foo-bar': 'abc123'
};
const INTERLEAVED = {
  ':path': '/foobar',
  ':method': 'GET',
  foo1: 'abc1',
  ':scheme': 'http',
  foo2: 'abc2',
  ':authority': AUTHORITY
};

const NODE_ERRORS = [
  "ERR_INVALID_ARG_VALUE|TypeError|The argument 'method' is invalid. Received '   '",
  'ERR_INVALID_ARG_TYPE|TypeError|The "method" argument must be of type string. Received type boolean (true)'
];
// KNOWN DIVERGENCE: h2lean's lib/server/compat.js `set method` builds its Errors with
// `err()` (plain Error + code), so name and message differ while the codes agree.
const H2LEAN_ERRORS = [
  'ERR_INVALID_ARG_VALUE|Error|method must not be empty',
  'ERR_INVALID_ARG_TYPE|Error|method must be a string'
];

const NODE_VIEW = {
  path: 'undefined',
  method: 'GET',
  scheme: 'http',
  url: '/foobar',
  authority: AUTHORITY,
  headerEntries: [
    ':authority:localhost:1234',
    ':method:GET',
    ':path:/foobar',
    ':scheme:http',
    'foo-bar:abc123'
  ],
  rawHeaders: [
    ':path', '/foobar',
    ':method', 'GET',
    ':scheme', 'http',
    ':authority', AUTHORITY,
    'foo-bar', 'abc123'
  ],
  afterUrl: '/one',
  afterMethod: 'POST'
};

const NODE_ORDER = [
  ':path', '/foobar',
  ':method', 'GET',
  ':scheme', 'http',
  ':authority', AUTHORITY,
  'foo1', 'abc1',
  'foo2', 'abc2'
];

// The guard stays ref'd: a race that loses still leaves its work in flight, and the
// arm's finally must be reached rather than the file waiting out the runner's deadline.
function bounded(promise) {
  let timer;
  const guard = new Promise((resolve) => {
    timer = setTimeout(() => resolve({ HANG: true }), 5000);
  });
  return Promise.race([promise, guard]).finally(() => clearTimeout(timer));
}

function throwOf(fn) {
  try {
    fn();
    return 'no throw';
  } catch (e) {
    return `${e.code}|${e.name}|${e.message}`;
  }
}

function recordHelpers(req, res, log) {
  const facts = {
    path: req.path === undefined ? 'undefined' : String(req.path),
    method: req.method,
    scheme: req.scheme,
    url: req.url,
    authority: req.authority,
    headerEntries: Object.keys(req.headers).sort().map((k) => `${k}:${req.headers[k]}`),
    rawHeaders: req.rawHeaders.slice()
  };
  facts.afterUrl = (req.url = '/one');
  facts.afterMethod = (req.method = 'POST');
  facts.errors = [
    throwOf(() => {
      req.method = '   ';
    }),
    throwOf(() => {
      req.method = true;
    })
  ];
  log.push(facts);
  res.end('x');
}

function recordOrder(req, res, log) {
  log.push(req.rawHeaders.slice());
  res.end('x');
}

async function arm(lib, handler, headers, toResult) {
  const log = [];
  const srv = lib.createServer((req, res) => handler(req, res, log));
  srv.on('error', () => {});
  let client;
  try {
    const port = await listen(srv);
    client = connect(port);
    const response = await bounded(request(client, headers));
    return { log, result: toResult(response) };
  } finally {
    if (client) {
      client.destroy();
    }
    await closeServer(srv);
  }
}

function helpersArm(lib) {
  return arm(lib, recordHelpers, HEADERS, (out) => ({
    status: out.headers[':status'],
    body: out.body
  }));
}

function orderArm(lib) {
  return arm(lib, recordOrder, INTERLEAVED, (out) => out.body);
}

test('upstream compat-serverrequest: header helpers and the method/url setters', async () => {
  const native = await helpersArm(nodeHttp2);
  const ours = await helpersArm(h2lean);
  const expected = { ...NODE_VIEW, errors: NODE_ERRORS };
  assert.deepStrictEqual(native.log[0], expected);
  assert.deepStrictEqual(native.result, { status: 200, body: 'x' });
  // Only the two error lines differ; the getters, header views and setter results
  // are compared without an allowance.
  assert.deepStrictEqual({ ...ours.log[0], errors: NODE_ERRORS }, expected);
  assert.deepStrictEqual(ours.log[0].errors, H2LEAN_ERRORS);
  assert.deepStrictEqual(ours.result, native.result);
});

test('upstream compat-serverrequest: pseudo-headers first in rawHeaders', async () => {
  const native = await orderArm(nodeHttp2);
  const ours = await orderArm(h2lean);
  assert.deepStrictEqual(native.log[0], NODE_ORDER);
  assert.strictEqual(native.result, 'x');
  assert.deepStrictEqual(ours, native);
});

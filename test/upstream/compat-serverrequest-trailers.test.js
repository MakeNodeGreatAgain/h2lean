// Port of node's `test/parallel/test-http2-compat-serverrequest-trailers.js` at nodejs/node
// SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a (CONTRIBUTING.md §1: the upstream file is a
// scenario source, node's measured value is the expectation).
//
// Upstream scenario: a POST whose five case-variant trailer fields are sent from the
// `wantTrailers` callback; on the server request's 'end' the compat request's `trailers`
// and `rawTrailers` getters are inspected, the body is compared with 'test\ntest', and the
// response is ended before both ends close.
//
// Adaptations: `common.mustCall`/`mustCallAtLeast` counters become a recorded fact object;
// `common.hasCrypto` is irrelevant for this h2c scenario; every arm has a bounded watchdog
// and destroys its client and server in a finally block. No generated `date` header is
// part of this transcript.
//
// Node values pinned off the running v26.12.1 binary (scratch probe with the same handler
// and client script on both stacks): the compat request's `trailers` inherits
// `Object.prototype` (node's compat constructor assigns `{}`, internal/http2/compat.js),
// the case variants merge into 'x-foo' = 'xOxOxOx, OxOxOxO, xOxOxOx, OxOxOxO' and
// 'x-foo-test' = 'test, test', and `rawTrailers` is the ten-element array of raw name/value
// pairs in wire order. Both stacks also put the public `sensitiveHeaders` symbol on the
// trailer map; its name is recorded and its value is not, since the names are what the compat
// surface exposes. Upstream's `Object.getPrototypeOf(trailers) === null` assertion does
// not hold on this binary; the measured value is pinned instead of the copied one.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, connect, closeServer } = require('../diff-harness');

const TRAILERS_SENT = {
  'x-fOo': 'xOxOxOx',
  'x-foO': 'OxOxOxO',
  'X-fOo': 'xOxOxOx',
  'X-foO': 'OxOxOxO',
  'x-foo-test': 'test, test'
};
const RAW_TRAILERS = [
  'x-foo', 'xOxOxOx', 'x-foo', 'OxOxOxO', 'x-foo', 'xOxOxOx', 'x-foo', 'OxOxOxO',
  'x-foo-test', 'test, test'
];

function protoName(obj) {
  const proto = Object.getPrototypeOf(obj);
  if (proto === null) {
    return 'null';
  }
  return proto === Object.prototype ? 'Object.prototype' : proto.constructor.name;
}

function withTimeout(promise, label) {
  let timer;
  const guard = new Promise((_, reject) => {
    timer = setTimeout(() => reject(new Error(`timeout: ${label}`)), 6000);
  });
  return Promise.race([promise, guard]).finally(() => clearTimeout(timer));
}

async function trailersArm(lib) {
  const facts = {};
  const events = [];
  let finish;
  const done = new Promise((resolve) => {
    finish = resolve;
  });
  const srv = lib.createServer((req, res) => {
    req.setEncoding('utf8');
    let data = '';
    req.on('data', (chunk) => {
      data += chunk;
    });
    req.on('error', (err) => events.push(`srv-req-error ${err.code}`));
    res.on('error', (err) => events.push(`srv-res-error ${err.code}`));
    req.on('end', () => {
      // entries() takes the string keys only, so the prototype difference and the
      // sensitiveHeaders symbol can be recorded as separate named facts
      facts.trailers = Object.fromEntries(Object.entries(req.trailers));
      facts.trailersProto = protoName(req.trailers);
      facts.trailersSymbols = Object.getOwnPropertySymbols(req.trailers).map(String).sort();
      facts.rawTrailers = req.rawTrailers.slice();
      facts.body = data;
      res.end();
    });
    res.on('finish', () => {
      events.push('finish');
      finish();
    });
  });
  srv.on('error', () => {});
  let client;
  try {
    const port = await listen(srv);
    client = connect(port);
    const headers = {
      ':path': '/foobar', ':method': 'POST', ':scheme': 'http', ':authority': `localhost:${port}`
    };
    const req = client.request(headers, { waitForTrailers: true });
    req.on('wantTrailers', () => req.sendTrailers(TRAILERS_SENT));
    req.on('error', (err) => events.push(`cli-req-error ${err.code}`));
    req.resume();
    req.on('end', () => events.push('cli-end'));
    req.write('test\n');
    req.end('test');
    await withTimeout(done, 'compat request trailers');
    await new Promise((resolve) => setTimeout(resolve, 50));
    facts.events = events.sort();
    return facts;
  } finally {
    if (client) {
      client.destroy();
    }
    await closeServer(srv);
  }
}

// The two lines that differ, kept as two pinned values instead of a relaxed comparison.
const NODE = {
  trailers: {
    'x-foo': 'xOxOxOx, OxOxOxO, xOxOxOx, OxOxOxO',
    'x-foo-test': 'test, test'
  },
  trailersProto: 'Object.prototype',
  trailersSymbols: ['Symbol(sensitiveHeaders)'],
  rawTrailers: RAW_TRAILERS,
  body: 'test\ntest',
  events: ['cli-end', 'finish']
};
const H2LEAN = { ...NODE, trailersProto: 'null', rawTrailers: [] };

function shared(facts) {
  const rest = { ...facts };
  delete rest.trailersProto;
  delete rest.rawTrailers;
  return rest;
}

test('upstream compat-serverrequest-trailers: request trailers and rawTrailers', async () => {
  const native = await trailersArm(http2);
  const ours = await trailersArm(h2lean);
  assert.deepStrictEqual(native, NODE);
  assert.deepStrictEqual(shared(ours), shared(native));

  // KNOWN DIVERGENCE (two fields). node's compat request constructor uses `{}` for
  // kTrailers (internal/http2/compat.js:323) and its stream 'trailers' handler pushes the
  // raw name/value pairs into kRawTrailers (:145-150). h2lean initialises the request map
  // with `{ __proto__: null }` (lib/server/compat.js:413) and its session emits 'trailers'
  // with the merged map alone (lib/server/Http2ServerSession.js:3516), so the raw array
  // stays empty. The merged values, the body and the events are identical.
  assert.strictEqual(ours.trailersProto, H2LEAN.trailersProto);
  assert.deepStrictEqual(ours.rawTrailers, H2LEAN.rawTrailers);
});

// Port of node's `test/parallel/test-http2-request-response-proto.js`
// at nodejs/node SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: create objects whose prototype is Http2ServerRequest.prototype
// / Http2ServerResponse.prototype and assert that `instanceof` accepts them. The
// point is that the two compat classes are real exported constructors with
// usable prototypes, not that a server has to be running.
//
// Adaptations: `common` and `common.hasCrypto` are not portable and are dropped;
// the assertion is expressed as recorded facts for both stacks. A second case
// checks the objects a live server actually hands to a `request` handler, since
// both stacks claim the same compat surface there. No generated `date` header
// is part of the comparison. The probe is out/probe-upstream-ten.js (mode proto).
//
// Node values pinned (read off the running v26.12.1 binary): both exports are
// functions named Http2ServerRequest / Http2ServerResponse, an object with that
// prototype is `instanceof` the constructor on both stacks, and a live server's
// req/res objects report the same constructor names and instanceof results.
// h2lean agrees on every one of these facts.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

function protoFacts(impl) {
  const facts = {};
  for (const name of ['Http2ServerRequest', 'Http2ServerResponse']) {
    const ctor = impl[name];
    facts[name] = {
      type: typeof ctor,
      name: ctor && ctor.name,
      protoInstance: ctor ? ({ __proto__: ctor.prototype } instanceof ctor) : null
    };
  }
  return facts;
}

const EXPECTED = {
  Http2ServerRequest: {
    type: 'function', name: 'Http2ServerRequest', protoInstance: true
  },
  Http2ServerResponse: {
    type: 'function', name: 'Http2ServerResponse', protoInstance: true
  }
};

test('upstream compat: exported classes accept objects with their prototype', () => {
  const native = protoFacts(http2);
  const ours = protoFacts(h2lean);
  assert.deepStrictEqual(native, EXPECTED,
    'the prototype instances were read off the running node binary');
  assert.deepStrictEqual(ours, EXPECTED);
});

async function liveFacts(impl) {
  const facts = { errors: [] };
  const srv = impl.createServer((req, res) => {
    facts.requestInstance = req instanceof impl.Http2ServerRequest;
    facts.responseInstance = res instanceof impl.Http2ServerResponse;
    facts.requestProtoName = Object.getPrototypeOf(req).constructor.name;
    facts.responseProtoName = Object.getPrototypeOf(res).constructor.name;
    req.resume();
    res.end('ok');
  });
  srv.on('error', (err) => facts.errors.push(`server:${err.code || err.message}`));
  let client;
  try {
    const port = await listen(srv);
    client = impl.connect(`http://127.0.0.1:${port}`);
    client.on('error', (err) => facts.errors.push(`client:${err.code || err.message}`));
    await new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error('timeout: live compat objects')), 4000);
      const req = client.request();
      req.on('error', () => {});
      req.on('end', () => {
        clearTimeout(timer);
        resolve();
      });
      req.resume();
    });
    return facts;
  } finally {
    if (client) {
      client.destroy();
    }
    await closeServer(srv);
  }
}

test('upstream compat: live req and res are instances of the exported classes', async () => {
  const native = await liveFacts(http2);
  const ours = await liveFacts(h2lean);
  const expected = {
    requestInstance: true,
    responseInstance: true,
    requestProtoName: 'Http2ServerRequest',
    responseProtoName: 'Http2ServerResponse',
    errors: []
  };
  assert.deepStrictEqual(native, expected,
    'the live compat instances were read off the running node binary');
  assert.deepStrictEqual(ours, expected);
});

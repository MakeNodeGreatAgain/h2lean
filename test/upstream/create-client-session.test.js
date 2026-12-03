// Port of node's `test/parallel/test-http2-create-client-session.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a (CONTRIBUTING.md §1: the upstream file is a
// scenario source, node's measured value is the expectation).
//
// Upstream scenario: a hundred GET requests over one h2c client session exercise the
// lower-level 'stream' API on the server; the handler sees :scheme http, :authority,
// :method GET and the nghttp2 flags value 5, and answers a split body with a 200 and a
// content-type. The session itself is unencrypted, has no originSet and speaks 'h2c'.
//
// Adaptations: Countdown and common.mustCall become a bounded wait over recorded
// counters; `server.listen(0)` becomes the harness's loopback listen; the 100 requests
// are settled through one promise per request, and the server and client are destroyed
// and closed in a finally block. Only the presence of the generated `date` header is
// recorded, never its value. All four server/client pairs run so a difference can be
// attributed to the side that owns it.
//
// Node values pinned (read off the running v26.12.1 binary): server headers
// { :scheme http, :authority present, :method GET }, third stream argument 5 (a number),
// client { encrypted false, alpnProtocol 'h2c', originSet undefined }, 100 responses,
// 100 complete bodies, 100 ends, first response status 200 / content-type text/html /
// date present, and no errors.
//
// KNOWN DIVERGENCE: node's third 'stream' argument is nghttp2's numeric flags mask (5
// here); h2lean passes its own options object { endStream: true }. The surface facts
// agree, so the comparison excludes the third argument and pins both transcript values
// separately rather than inventing a numeric mask on the h2lean server.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

function withTimeout(promise, label) {
  let timer;
  const guard = new Promise((_, reject) => {
    timer = setTimeout(() => reject(new Error(`timeout: ${label}`)), 10000);
  });
  return Promise.race([promise, guard]).finally(() => clearTimeout(timer));
}

const body = '<html><head></head><body><h1>this is some data</h2></body></html>';

async function sessionArm(serverLib, clientLib) {
  const count = 100;
  const facts = {
    headers: null, flags: null, thirdType: null, client: null,
    firstResponse: null, responses: 0, bodiesOk: 0, ends: 0, errors: []
  };
  const server = serverLib.createServer();
  server.on('error', (err) => facts.errors.push(`server:${err.code || err.message}`));
  server.on('stream', (stream, headers, flags) => {
    if (facts.headers === null) {
      facts.headers = {
        scheme: headers[':scheme'],
        authorityPresent: Boolean(headers[':authority']),
        method: headers[':method']
      };
      facts.flags = flags;
      facts.thirdType = typeof flags;
    }
    stream.respond({ 'content-type': 'text/html', ':status': 200 });
    stream.write(body.slice(0, 20));
    stream.end(body.slice(20));
  });
  const port = await listen(server);
  let client;
  try {
    client = clientLib.connect(`http://localhost:${port}`);
    client.on('error', (err) => facts.errors.push(`client:${err.code || err.message}`));
    await withTimeout(new Promise((resolve) => {
      client.once('connect', resolve);
      client.once('error', resolve);
    }), 'connect handshake');
    const originSet = client.originSet;
    facts.client = {
      encrypted: client.encrypted,
      alpnProtocol: client.alpnProtocol,
      originSet: originSet === undefined ? 'undefined' : 'defined'
    };
    const settled = [];
    for (let n = 0; n < count; n++) {
      settled.push(new Promise((resolve) => {
        const req = client.request();
        req.on('response', (headers) => {
          facts.responses++;
          if (facts.firstResponse === null) {
            facts.firstResponse = {
              status: headers[':status'],
              contentType: headers['content-type'],
              hasDate: Boolean(headers.date)
            };
          }
        });
        req.on('error', (err) => facts.errors.push(`req:${err.code || err.message}`));
        let data = '';
        req.setEncoding('utf8');
        req.on('data', (chunk) => {
          data += chunk;
        });
        req.on('end', () => {
          facts.ends++;
          if (data === body) {
            facts.bodiesOk++;
          }
        });
        req.on('close', resolve);
      }));
    }
    await withTimeout(Promise.all(settled), 'hundred streams');
    client.close();
    return facts;
  } finally {
    if (client) {
      client.destroy();
    }
    for (const session of server.sessions || []) {
      session.destroy();
    }
    await closeServer(server);
  }
}

function withoutFlags(facts) {
  return {
    headers: facts.headers,
    client: facts.client,
    firstResponse: facts.firstResponse,
    responses: facts.responses,
    bodiesOk: facts.bodiesOk,
    ends: facts.ends,
    errors: facts.errors
  };
}

const NODE = {
  headers: { scheme: 'http', authorityPresent: true, method: 'GET' },
  client: { encrypted: false, alpnProtocol: 'h2c', originSet: 'undefined' },
  firstResponse: { status: 200, contentType: 'text/html', hasDate: true },
  responses: 100,
  bodiesOk: 100,
  ends: 100,
  errors: []
};

test('upstream create-client-session: node transcript', async () => {
  const native = await sessionArm(http2, http2);
  assert.deepStrictEqual(withoutFlags(native), NODE, 'read off the running v26.12.1 binary');
  assert.deepStrictEqual([native.flags, native.thirdType], [5, 'number'],
    'read off the running v26.12.1 binary');
});

test('upstream create-client-session: all pairs', async () => {
  for (const [serverLib, clientLib] of [
    [http2, h2lean], [h2lean, http2], [h2lean, h2lean]
  ]) {
    const ours = await sessionArm(serverLib, clientLib);
    assert.deepStrictEqual(withoutFlags(ours), NODE,
      `client=${clientLib === h2lean ? 'h2lean' : 'node'} server=${serverLib === h2lean ? 'h2lean' : 'node'}`);
    if (serverLib === h2lean) {
      assert.deepStrictEqual(ours.flags, { endStream: true });
      assert.strictEqual(ours.thirdType, 'object');
    } else {
      assert.deepStrictEqual([ours.flags, ours.thirdType], [5, 'number']);
    }
  }
});

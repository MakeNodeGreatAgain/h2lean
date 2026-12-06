// Port of node's `test/parallel/test-http2-raw-headers-defaults.js` at
// nodejs/node SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: a client request with an array of headers and no explicit
// pseudo-headers exercises node's defaults; the server sees the fourth 'stream'
// argument (rawHeaders), responds with an array, and both sides inspect
// `sentHeaders`. The response's generated `date` field is checked only for
// presence and type, since its value is wall-clock dependent.
//
// Adaptations: `common.mustCall` and the `assert.partialDeepStrictEqual` helper
// are replaced by plain recorded facts; the loopback authority replaces
// upstream's `localhost:<port>` and is normalised to a placeholder before
// comparison. Both arms run the same client/server scripts with all handles
// torn down in a finally block, bounded waits and error sinks. The generated
// `date` pair is stripped from the raw-response comparison.
//
// Node values pinned (read off the running v26.12.1 binary): server rawHeaders
// pseudo order is method, authority, scheme, path; the custom fields are
// "a: b, x-foo: bar, a: c" with duplicate order preserved. sentHeaders is a
// null-prototype map with :status 200 (number), x: ['1','2'] and 'x-FOO': 'bar'.
// The request's sentHeaders has pseudo order method, authority, scheme, path.
// The response rawHeaders carry :status 200, x/1, x-foo/bar, x/2 followed by a
// 'date' field whose value is a string. h2lean agrees on every field, including
// the server's pseudo order.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

function objectFact(obj, authority) {
  const out = { __protoKind: Object.getPrototypeOf(obj) === null ? 'null' : 'Object' };
  for (const key of Object.keys(obj)) {
    if (key === 'date') {
      continue;
    }
    out[key] = obj[key] === authority ? '<authority>' : obj[key];
  }
  return out;
}

function arrayFact(list, authority) {
  return list.map((value) => (value === authority ? '<authority>' : value));
}

async function arm(impl) {
  const facts = { errors: [], status: null, responseFields: null, dateFact: null };
  let authority;
  const server = impl.createServer();
  server.on('error', (err) => facts.errors.push(`server:${err.code || err.message}`));
  server.on('stream', (stream, headers, flags, rawHeaders) => {
    authority = headers[':authority'];
    facts.serverRawHeaders = arrayFact(rawHeaders, authority);
    stream.respond(['x', '1', 'x-FOO', 'bar', 'x', '2']);
    facts.serverSentHeaders = objectFact(stream.sentHeaders, authority);
    facts.serverDateType = typeof stream.sentHeaders.date;
    stream.end();
  });
  let client;
  try {
    const port = await listen(server);
    client = impl.connect(`http://127.0.0.1:${port}`);
    client.on('error', (err) => facts.errors.push(`client:${err.code || err.message}`));
    const req = client.request(['a', 'b', 'x-FOO', 'bar', 'a', 'c']);
    facts.requestSentHeaders = objectFact(req.sentHeaders, `127.0.0.1:${port}`);
    req.on('response', (headers, flags, rawHeaders) => {
      facts.status = headers[':status'];
      const copy = [...rawHeaders];
      const at = copy.indexOf('date');
      facts.dateFact = at === -1 ? null : { at, type: typeof copy[at + 1] };
      if (at !== -1) {
        copy.splice(at, 2);
      }
      facts.responseFields = copy;
    });
    req.on('error', (err) => facts.errors.push(`req:${err.code || err.message}`));
    req.end();
    await new Promise((resolve) => {
      let done = false;
      const finish = () => {
        if (done) {
          return;
        }
        done = true;
        clearTimeout(timer);
        resolve();
      };
      const timer = setTimeout(finish, 6000);
      timer.unref();
      req.on('end', finish);
    });
  } finally {
    if (client) {
      client.destroy();
    }
    await closeServer(server);
  }
  return facts;
}

test('upstream raw headers with defaults: raw order and sentHeaders views', async () => {
  const native = await arm(http2);
  const ours = await arm(h2lean);
  const expected = {
    errors: [], status: 200, serverDateType: 'string',
    serverRawHeaders: [
      ':method', 'GET', ':authority', '<authority>', ':scheme', 'http', ':path', '/',
      'a', 'b', 'x-foo', 'bar', 'a', 'c'
    ],
    serverSentHeaders: {
      __protoKind: 'null', ':status': 200, x: ['1', '2'], 'x-FOO': 'bar'
    },
    requestSentHeaders: {
      __protoKind: 'null', ':method': 'GET', ':authority': '<authority>',
      ':scheme': 'http', ':path': '/', a: ['b', 'c'], 'x-FOO': 'bar'
    },
    responseFields: [':status', '200', 'x', '1', 'x-foo', 'bar', 'x', '2'],
    dateFact: { at: 8, type: 'string' }
  };
  assert.deepStrictEqual(native, expected, 'the header facts were read off the running node binary');

  assert.deepStrictEqual(ours, native);
});

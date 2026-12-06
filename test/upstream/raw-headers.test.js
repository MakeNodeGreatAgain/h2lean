// Port of node's `test/parallel/test-http2-raw-headers.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: client and server both use array-form headers with
// explicit pseudo-headers and custom fields (including a duplicate), and the
// server supplies its own DATE field so no generated one is added. Both sides
// inspect the rawHeaders callback argument and the sentHeaders map.
//
// Adaptations: `common.mustCall` is replaced by recorded facts, and the
// authority is normalised to a placeholder so the two arms can be compared
// despite different bound ports. Both arms run the same scripts with bounded
// waits, error sinks, and cleanup in a finally block. The generated `date`
// header is excluded: here the server supplies DATE itself and both raw
// responses end in the caller's date/0000 pair.
//
// Node values pinned (read off the running v26.12.1 binary): server rawHeaders
// pseudo order is path, scheme, authority, method, followed by a/b, x-foo/bar
// and a/c; sentHeaders is a null-prototype map with :status '404' (the string
// the caller supplied), x: ['1','2'], 'x-FOO': 'bar' and DATE: '0000'. The
// request's sentHeaders keeps the caller's pseudo order. The response rawHeaders
// are :status/404, x/1, x-foo/bar, x/2, date/0000. h2lean agrees on every field:
// the client sends the pseudos in the caller's order and sentHeaders keeps the
// caller's string :status.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

function objectFact(obj, authority) {
  const out = { __protoKind: Object.getPrototypeOf(obj) === null ? 'null' : 'Object' };
  for (const key of Object.keys(obj)) {
    out[key] = obj[key] === authority ? '<authority>' : obj[key];
  }
  return out;
}

function arrayFact(list, authority) {
  return list.map((value) => (value === authority ? '<authority>' : value));
}

async function arm(impl) {
  const facts = { errors: [], status: null, responseRawHeaders: null };
  let authority;
  const server = impl.createServer();
  server.on('error', (err) => facts.errors.push(`server:${err.code || err.message}`));
  server.on('stream', (stream, headers, flags, rawHeaders) => {
    authority = headers[':authority'];
    facts.serverRawHeaders = arrayFact(rawHeaders, authority);
    stream.respond([
      ':status', '404', 'x', '1', 'x-FOO', 'bar', 'x', '2', 'DATE', '0000'
    ]);
    facts.serverSentHeaders = objectFact(stream.sentHeaders, authority);
    stream.end();
  });
  let client;
  try {
    const port = await listen(server);
    client = impl.connect(`http://127.0.0.1:${port}`);
    client.on('error', (err) => facts.errors.push(`client:${err.code || err.message}`));
    authority = `test.invalid:${port}`;
    const req = client.request([
      ':path', '/foobar', ':scheme', 'http', ':authority', authority, ':method', 'POST',
      'a', 'b', 'x-FOO', 'bar', 'a', 'c'
    ]);
    facts.requestSentHeaders = objectFact(req.sentHeaders, authority);
    req.on('response', (headers, flags, rawHeaders) => {
      facts.status = headers[':status'];
      facts.responseRawHeaders = rawHeaders;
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

test('upstream raw headers: array form preserves caller order and case', async () => {
  const native = await arm(http2);
  const ours = await arm(h2lean);
  const expected = {
    errors: [], status: 404,
    serverRawHeaders: [
      ':path', '/foobar', ':scheme', 'http', ':authority', '<authority>', ':method', 'POST',
      'a', 'b', 'x-foo', 'bar', 'a', 'c'
    ],
    serverSentHeaders: {
      __protoKind: 'null', ':status': '404', x: ['1', '2'], 'x-FOO': 'bar', DATE: '0000'
    },
    requestSentHeaders: {
      __protoKind: 'null', ':path': '/foobar', ':scheme': 'http',
      ':authority': '<authority>', ':method': 'POST', a: ['b', 'c'], 'x-FOO': 'bar'
    },
    responseRawHeaders: [':status', '404', 'x', '1', 'x-foo', 'bar', 'x', '2', 'date', '0000']
  };
  assert.deepStrictEqual(native, expected, 'the header facts were read off the running node binary');

  assert.deepStrictEqual(ours, native);
});

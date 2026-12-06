// Port of node's `test/parallel/test-http2-single-headers-validation.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: with strictSingleValueFields at its default, the ten headers
// node treats as single-valued must each be rejected twice at client.request() --
// once when two casings of the name are supplied and once when an array value is
// supplied -- with ERR_HTTP2_HEADER_SINGLE_VALUE and no stream reaching the server.
//
// Adaptations: common.mustNotCall and the hasCrypto skip become a recorded stream
// count; common.expectsError becomes a captured {name, code, message} triple. The
// The same argument matrix is run on both stacks; every client is destroyed
// and every server closed in finally,
// with error sinks on both and no awaits beyond a short bounded settle.
//
// Node values pinned (read off the running v26.12.1 binary with
// out/probe-upstream-batch.js): for each of content-type, user-agent, referer,
// authorization, proxy-authorization, if-modified-since, if-unmodified-since, from,
// location and max-forwards both forms throw TypeError with code
// ERR_HTTP2_HEADER_SINGLE_VALUE and message `Header field "<name>" must only have a
// single value`; no stream is opened and no errors are emitted. Measured 3/3 rounds.
// h2lean matches all three fields of the rejection.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

const SINGLES = [
  'content-type', 'user-agent', 'referer', 'authorization',
  'proxy-authorization', 'if-modified-since', 'if-unmodified-since',
  'from', 'location', 'max-forwards'
];

function capture(fn) {
  try {
    fn();
    return 'no-throw';
  } catch (err) {
    return { name: err.name, code: err.code, message: err.message };
  }
}

async function arm(impl) {
  const facts = { cases: [], streams: 0, errors: [] };
  const srv = impl.createServer();
  srv.on('error', (err) => facts.errors.push(`server:${err.code || err.message}`));
  srv.on('stream', () => {
    facts.streams++;
  });
  let client;
  try {
    const port = await listen(srv);
    client = impl.connect(`http://127.0.0.1:${port}`);
    client.on('error', (err) => facts.errors.push(`client:${err.code || err.message}`));
    for (const name of SINGLES) {
      facts.cases.push({
        name,
        mixed: capture(() => client.request({ [name]: 'abc', [name.toUpperCase()]: 'xyz' })),
        array: capture(() => client.request({ [name]: ['abc', 'xyz'] }))
      });
    }
    await new Promise((resolve) => setTimeout(resolve, 40).unref());
  } finally {
    if (client) {
      client.destroy();
    }
    await closeServer(srv);
  }
  return facts;
}

test('upstream single-value validation: each single-valued header is rejected twice', async () => {
  const native = await arm(http2);
  const ours = await arm(h2lean);
  const expectedCases = SINGLES.map((name) => {
    const rejection = {
      name: 'TypeError',
      code: 'ERR_HTTP2_HEADER_SINGLE_VALUE',
      message: `Header field "${name}" must only have a single value`
    };
    return { name, mixed: rejection, array: rejection };
  });
  assert.deepStrictEqual(native.cases, expectedCases,
    'the ten rejection shapes were read off the running node binary');
  assert.strictEqual(native.streams, 0);
  assert.deepStrictEqual(native.errors, []);
  assert.deepStrictEqual(ours.cases, expectedCases);
  assert.strictEqual(ours.streams, 0);
  assert.deepStrictEqual(ours.errors, []);
});

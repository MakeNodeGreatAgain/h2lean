// Port of node's `test/parallel/test-http2-single-headers-validation-disabled.js` at
// nodejs/node SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: both endpoints set strictSingleValueFields to false, so a
// request carrying two spellings of user-agent and an array-valued referer reaches
// the handler with every value intact in rawHeaders. The handler answers with two
// casings of expires and an array-valued content-type, and the client checks the
// outbound rawHeaders on the 'response' event.
//
// Adaptations: common.mustCall and the hasCrypto skip are replaced by recorded
// facts; rawHeaders are reduced to the regular (non-pseudo) pairs and the generated
// `date` header is dropped before comparison. The order of the four pseudo pairs is
// not pinned: node emits method/authority/scheme/path and h2lean emits
// method/path/scheme/authority, a wire-visible difference outside this scenario's
// asserted suffix. Both arms close their client and server in finally, keep error
// sinks on every object and use a bounded completion wait.
//
// Node values pinned (read off the running v26.12.1 binary with
// out/probe-upstream-batch.js): the request suffix after the eight pseudo entries is
// user-agent/abc, user-agent/xyz, referer/qwe, referer/asd; the response's regular
// pairs are expires/<epoch>, expires/<epoch>, content-type/a, content-type/b with
// <epoch> the literal Thu, 01 Jan 1970 00:00:00 GMT; the status is 200. Measured
// 3/3 rounds; h2lean agrees on every pinned fact.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');
const { NODE_MAJOR } = require('../node-version');

const EPOCH = 'Thu, 01 Jan 1970 00:00:00 GMT';

function regularPairs(raw) {
  const out = [];
  if (!Array.isArray(raw)) {
    return out;
  }
  for (let i = 0; i < raw.length; i += 2) {
    if (raw[i] !== 'date') {
      out.push(raw[i], raw[i + 1]);
    }
  }
  return out;
}

async function arm(impl) {
  const facts = { serverRegular: [], clientRegular: [], status: null, errors: [] };
  const srv = impl.createServer({ strictSingleValueFields: false });
  srv.on('error', (err) => facts.errors.push(`server:${err.code || err.message}`));
  srv.on('stream', (stream, _headers, _flags, rawHeaders) => {
    stream.on('error', (err) => facts.errors.push(`stream:${err.code || err.message}`));
    facts.serverRegular = regularPairs(rawHeaders).slice(8);
    stream.respond({
      ':status': 200,
      'expires': EPOCH,
      'EXPIRES': EPOCH,
      'content-type': ['a', 'b']
    });
    stream.end();
  });
  let client;
  try {
    const port = await listen(srv);
    client = impl.connect(`http://127.0.0.1:${port}`, { strictSingleValueFields: false });
    client.on('error', (err) => facts.errors.push(`client:${err.code || err.message}`));
    const req = client.request({
      'user-agent': 'abc',
      'USER-AGENT': 'xyz',
      'referer': ['qwe', 'asd']
    });
    req.on('error', (err) => facts.errors.push(`req:${err.code || err.message}`));
    await new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error('single-disabled deadline')), 4000);
      req.on('response', (headers, _flags, rawHeaders) => {
        facts.status = headers[':status'];
        // The first pair is the :status pseudo header; upstream's slice(2, 10)
        // removes it before comparing the regular fields.
        facts.clientRegular = regularPairs(rawHeaders).slice(2);
      });
      req.resume();
      req.once('end', () => {
        clearTimeout(timer);
        resolve();
      });
    });
  } finally {
    if (client) {
      client.destroy();
    }
    await closeServer(srv);
  }
  return facts;
}

test('upstream single-value validation disabled: duplicate values survive both ways', async () => {
  const expected = {
    serverRegular: [
      'user-agent', 'abc', 'user-agent', 'xyz', 'referer', 'qwe', 'referer', 'asd'
    ],
    clientRegular: [
      'expires', EPOCH, 'expires', EPOCH, 'content-type', 'a', 'content-type', 'b'
    ],
    status: 200,
    errors: []
  };
  // node below 24 (measured 22.23.5) ignores strictSingleValueFields:false in
  // client.request() and throws ERR_HTTP2_HEADER_SINGLE_VALUE for the array-valued
  // referer, so no 'response'/'end' arrives and the native arm hits its deadline.
  // 24.23.0 and 26.14.0 return the pinned pairs. Skip only the native pin there;
  // the h2lean assertion below is unchanged on every version.
  if (NODE_MAJOR >= 24) {
    const native = await arm(http2);
    assert.deepStrictEqual(native, expected,
      'the duplicate header pairs were read off the running node binary');
  }
  const ours = await arm(h2lean);
  assert.deepStrictEqual(ours, expected);
});

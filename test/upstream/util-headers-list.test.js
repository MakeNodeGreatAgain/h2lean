// Port of node's `test/parallel/test-http2-util-headers-list.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: the internal header-list utilities build the nghttp2 header
// string and turn received raw header pairs back into an object — numeric
// ':status', one-value fields held as scalars, set-cookie as an array, cookie
// joined with '; ', other repeated fields joined with ', ', and ':authority'
// taking priority over 'host'. The internal build path also enforces the
// single-value and forbidden-connection-header rules. The port observes all of
// that through a live request/response on both stacks.
//
// Adaptations: `--expose-internals`, `internal/http2/util`,
// `internalBinding('http2').constants` and `sensitiveHeaders` observability have
// no public counterpart, so nothing calls buildNgHeaderString() or
// toHeaderObject() directly. Instead the server writes a header object with
// repeated fields and the client records the delivered headers; a second block
// calls client.request() with each rejected shape and records the synchronous
// verdict. `common` and `assert.throws` predicates are replaced with recorded
// facts. The generated `date` header is deleted before comparison, and the
// received object is reduced to string-keyed entries so node's sensitiveHeaders
// symbol (an internal HPACK hint, not a wire fact) is outside the comparison.
// Both arms run the same server and client script; clients are destroyed and the
// server closed in finally, with error sinks and bounded waits.
//
// Node values pinned (read off the running v26.12.1 binary with scratch probes
// out/probe-up-headers.js and out/probe-up-headerlist.js): a response with
// cookie: ['foo','bar'], set-cookie: ['sc1','sc2'] and x-multi: ['first','second']
// arrives as cookie 'foo; bar', set-cookie ['sc1','sc2'], x-multi 'first, second'
// and numeric :status 200; a request carrying both ':authority': 'abc' and
// 'host': 'def' shows :authority 'abc' and host 'def' at the server. Repeated
// age, content-encoding, date, user-agent and authorization values, and repeated
// case-insensitive date keys, throw TypeError/ERR_HTTP2_HEADER_SINGLE_VALUE with
// the lower-cased quoted field name — note that live v26.12.1 treats content-encoding
// as single-value, unlike upstream's older constant list, while v26.14.0 accepts an array
// there (measured below). connection, upgrade,
// te (other than 'trailers'), transfer-encoding, proxy-connection and keep-alive
// throw TypeError/ERR_HTTP2_INVALID_CONNECTION_HEADERS with the double-quoted
// lower-cased name; cookie, set-cookie and x-multi arrays are accepted. h2lean
// agrees on the delivered header object and on every refusal except content-encoding
// on node binaries older than v26.14.0; the `te: trailers` exception matches too.
//
// Re-measured on the installed 22.24.0, 24.24.0, 26.13.1, 26.14.0 and 26.15.0 with three
// runs per binary: the 22, 24 and 26.13.1 verdicts are unchanged, but 26.14.0 accepts an
// array-valued content-encoding ('ok') instead of throwing ERR_HTTP2_HEADER_SINGLE_VALUE.
// node's own internal/http2/util lists HTTP2_HEADER_CONTENT_ENCODING in
// kSingleValueFields at 26.13.1 but not at 26.14.0. h2lean follows the newer measurement
// without a runtime gate: request() accepts an array on every binary, and a hand-built
// frame sender (out/probe-ce-join.js, three rounds per binary, both directions) measured
// that repeated content-encoding lines decode to the comma-space join, as on node
// 26.14.0 and later. Only the node-side pin is gated.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');
const { NODE_MAJOR } = require('../node-version');

// v26.14.0 is the first measured binary that accepts an array-valued content-encoding;
// v22.24.0, v24.24.0, v26.12.1 and v26.13.1 refuse it. Three runs per binary. Only node-side
// pins are gated; h2lean accepts it on every runtime version.
const NODE_MINOR = Number(process.versions.node.split('.')[1]);
const NODE_JOINS_ARRAY_CONTENT_ENCODING = NODE_MAJOR > 26 ||
  (NODE_MAJOR === 26 && NODE_MINOR >= 14);

function capture(fn) {
  try {
    fn();
    return 'ok';
  } catch (err) {
    return { name: err.name, code: err.code, message: err.message };
  }
}

async function withPair(impl, inspect) {
  const facts = { errors: [], streamErrors: [] };
  const srv = impl.createServer((req, res) => {
    facts.serverHeaders = { authority: req.headers[':authority'], host: req.headers.host };
    res.writeHead(200, {
      cookie: ['foo', 'bar'],
      'set-cookie': ['sc1', 'sc2'],
      'x-multi': ['first', 'second']
    });
    res.end('ok');
  });
  srv.on('error', (err) => facts.errors.push(`server:${err.code || err.message}`));
  const port = await listen(srv);
  const client = impl.connect(`http://127.0.0.1:${port}`);
  client.on('error', (err) => facts.errors.push(`client:${err.code || err.message}`));
  try {
    await new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error('timeout: connect')), 6000);
      client.once('connect', () => {
        clearTimeout(timer);
        resolve();
      });
    });
    return await inspect(client, facts);
  } finally {
    client.destroy();
    await closeServer(srv);
  }
}

test('upstream util headers list: received header object and authority priority', async () => {
  async function arm(impl) {
    return withPair(impl, (client, facts) => new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error('timeout: response')), 6000);
      const req = client.request({ ':authority': 'abc', host: 'def' });
      req.on('error', reject);
      req.on('response', (headers) => {
        const copy = Object.fromEntries(Object.entries(headers));
        delete copy.date;
        facts.responseHeaders = copy;
      });
      req.on('data', () => {});
      req.on('end', () => {
        clearTimeout(timer);
        resolve(facts);
      });
      req.end();
    }));
  }
  const native = await arm(http2);
  const ours = await arm(h2lean);
  assert.deepStrictEqual(native.serverHeaders, { authority: 'abc', host: 'def' },
    'the authority-over-host choice was read off the running node binary');
  assert.deepStrictEqual(native.responseHeaders, {
    ':status': 200,
    cookie: 'foo; bar',
    'set-cookie': ['sc1', 'sc2'],
    'x-multi': 'first, second'
  }, 'the received header object was read off the running node binary');
  assert.deepStrictEqual(ours.serverHeaders, native.serverHeaders);
  assert.deepStrictEqual(ours.responseHeaders, native.responseHeaders);
  assert.deepStrictEqual(native.errors, []);
  assert.deepStrictEqual(ours.errors, []);
});

test('upstream util headers list: single-value and connection-header refusals', async () => {
  async function arm(impl) {
    return withPair(impl, async (client, facts) => {
      const attempt = (headers) => capture(() => {
        const stream = client.request(headers);
        stream.on('error', () => {});
        stream.destroy();
      });
      facts.single = {};
      facts.connection = {};
      facts.multiple = {};
      const singleValue = {
        age: ['1', '2'],
        'content-encoding': ['gzip', 'br'],
        date: ['a', 'b'],
        'user-agent': ['a', 'b'],
        authorization: ['a', 'b']
      };
      for (const [name, value] of Object.entries(singleValue)) {
        facts.single[name] = attempt({ [name]: value });
      }
      facts.single.dateDuplicated = attempt({ date: 'a', Date: 'b' });
      for (const name of ['connection', 'upgrade', 'te', 'transfer-encoding',
        'proxy-connection', 'keep-alive']) {
        facts.connection[name] = attempt({ [name]: 'abc' });
      }
      facts.connection.teTrailers = attempt({ te: 'trailers' });
      for (const name of ['cookie', 'x-multi', 'set-cookie']) {
        facts.multiple[name] = attempt({ [name]: ['a', 'b'] });
      }
      await new Promise((resolve) => setTimeout(resolve, 30).unref());
      return facts;
    });
  }
  const native = await arm(http2);
  const ours = await arm(h2lean);
  const singleValue = (name) => ({
    name: 'TypeError', code: 'ERR_HTTP2_HEADER_SINGLE_VALUE',
    message: `Header field "${name}" must only have a single value`
  });
  const connection = (name) => ({
    name: 'TypeError', code: 'ERR_HTTP2_INVALID_CONNECTION_HEADERS',
    message: `HTTP/1 Connection specific headers are forbidden: "${name}"`
  });
  const expectedSingle = {
    age: singleValue('age'),
    'content-encoding': singleValue('content-encoding'),
    date: singleValue('date'),
    'user-agent': singleValue('user-agent'),
    authorization: singleValue('authorization'),
    dateDuplicated: singleValue('date')
  };
  const expectedNativeSingle = NODE_JOINS_ARRAY_CONTENT_ENCODING ? {
    ...expectedSingle,
    'content-encoding': 'ok'
  } : expectedSingle;
  // h2lean accepts an array-valued content-encoding on every runtime, matching
  // node v26.14.0 and later and differing from the older binaries.
  const expectedOursSingle = { ...expectedSingle, 'content-encoding': 'ok' };
  assert.deepStrictEqual(native.single, expectedNativeSingle,
    'the single-value refusals were read off the running node binary');
  assert.deepStrictEqual(native.connection, {
    connection: connection('connection'),
    upgrade: connection('upgrade'),
    te: connection('te'),
    'transfer-encoding': connection('transfer-encoding'),
    'proxy-connection': connection('proxy-connection'),
    'keep-alive': connection('keep-alive'),
    teTrailers: 'ok'
  }, 'the connection-header refusals were read off the running node binary');
  assert.deepStrictEqual(native.multiple, { cookie: 'ok', 'x-multi': 'ok', 'set-cookie': 'ok' });
  const codeAndMessage = (verdict) => ({ code: verdict.code, message: verdict.message });
  assert.deepStrictEqual(Object.fromEntries(Object.entries(ours.single).map(
    ([name, verdict]) => [name, codeAndMessage(verdict)]
  )), Object.fromEntries(Object.entries(expectedOursSingle).map(
    ([name, verdict]) => [name, codeAndMessage(verdict)]
  )));
  assert.deepStrictEqual(ours.multiple, native.multiple);
  assert.deepStrictEqual(ours.connection.teTrailers, 'ok');
  // The single-value rejections and every connection-field refusal (including a
  // bare `te`) match node; the array-valued content-encoding below is the one
  // older-binary verdict h2lean deliberately does not follow.
  for (const [name, verdict] of Object.entries(ours.single)) {
    if (name === 'content-encoding' && !NODE_JOINS_ARRAY_CONTENT_ENCODING) {
      // h2lean follows v26.14.0 on every runtime; older node binaries refuse it.
      continue;
    }
    assert.deepStrictEqual(verdict, native.single[name], `single-value rejection for ${name}`);
  }
  assert.deepStrictEqual(ours.connection, native.connection);
});

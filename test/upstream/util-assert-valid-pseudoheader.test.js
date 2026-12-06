// Port of node's `test/parallel/test-http2-util-assert-valid-pseudoheader.js` at
// nodejs/node SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: the internal assertValidPseudoHeader() helper accepts the
// five legal pseudo-headers and rejects ':foo' with ERR_HTTP2_INVALID_PSEUDOHEADER.
// The port re-expresses that through the public calls that invoke the helper:
// client.request() for the request-side set and stream.respond() for the
// response-side set, recording the synchronous verdict for each name on both
// stacks.
//
// Adaptations: `--expose-internals` and `internal/http2/util` are not available
// to a drop-in library, so there is no direct helper call; `common` is dropped
// and `assert.throws` predicates are replaced by recorded { name, code, message }
// facts. A compat request handler routes one stream per pseudo-header to the
// response-side probe; each stream is destroyed after its verdict. Both arms
// run the same client script, with error sinks on sessions and streams, bounded
// waits and a finally teardown. The generated `date` header is not compared.
//
// Node values pinned (read off the running v26.12.1 binary with scratch probes
// out/probe-up-pseudofinal.js and out/probe-up-pseudofinal2.js): on the request
// side all five legal names, including ':status', are accepted by
// client.request(), while ':foo' throws TypeError/ERR_HTTP2_INVALID_PSEUDOHEADER
// '":foo" is an invalid pseudoheader or is used incorrectly'. On the response
// side stream.respond() accepts ':status' and rejects ':path', ':authority',
// ':scheme', ':method' and ':foo' with the same error shape and the matching
// quoted name. h2lean agrees on every verdict.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

const cases = [
  ['status', { ':status': 200 }],
  ['path', { ':path': '/' }],
  ['authority', { ':authority': 'x' }],
  ['scheme', { ':scheme': 'http' }],
  ['method', { ':method': 'GET' }],
  ['foo', { ':foo': 'bar' }]
];

function capture(fn) {
  try {
    fn();
    return 'ok';
  } catch (err) {
    return { name: err.name, code: err.code, message: err.message };
  }
}

function refusal(name) {
  return {
    name: 'TypeError',
    code: 'ERR_HTTP2_INVALID_PSEUDOHEADER',
    message: `"${name}" is an invalid pseudoheader or is used incorrectly`
  };
}

async function withServer(impl, inspect) {
  const facts = { errors: [], streamErrors: [], client: {}, server: {} };
  const srv = impl.createServer((req, res) => {
    const stream = res.stream;
    stream.on('error', (err) => facts.streamErrors.push(err.code || err.message));
    const name = req.headers['x-case'];
    if (name !== undefined) {
      const found = cases.find((entry) => entry[0] === name);
      facts.server[name] = capture(() => stream.respond(found[1]));
    }
    stream.destroy();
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
    await inspect(client, facts);
    await new Promise((resolve) => setTimeout(resolve, 60).unref());
    return facts;
  } finally {
    client.destroy();
    await closeServer(srv);
  }
}

test('upstream assertValidPseudoHeader: request-side verdicts on client.request()', async () => {
  async function arm(impl) {
    return withServer(impl, async (client, facts) => {
      for (const [name, headers] of cases) {
        facts.client[name] = capture(() => {
          const stream = client.request({ ':method': 'GET', ':path': `/${name}`, 'x-probe': name, ...headers });
          stream.on('error', () => {});
          stream.destroy();
        });
      }
    });
  }
  const native = await arm(http2);
  const ours = await arm(h2lean);
  assert.deepStrictEqual(native.client, {
    status: 'ok', path: 'ok', authority: 'ok', scheme: 'ok', method: 'ok', foo: refusal(':foo')
  }, 'the request-side verdicts were read off the running node binary');
  assert.deepStrictEqual(native.errors, []);
  assert.deepStrictEqual(ours.errors, []);
  for (const name of ['path', 'authority', 'scheme', 'method', 'foo']) {
    assert.deepStrictEqual(ours.client[name], native.client[name]);
  }

  assert.deepStrictEqual(ours.client.status, native.client.status);
});

test('upstream assertValidPseudoHeader: response-side verdicts on stream.respond()', async () => {
  async function arm(impl) {
    return withServer(impl, async (client) => {
      for (const [name] of cases) {
        const stream = client.request({ ':method': 'GET', ':path': `/${name}`, 'x-case': name });
        stream.on('error', () => {});
        stream.destroy();
      }
    });
  }
  const native = await arm(http2);
  const ours = await arm(h2lean);
  const expected = {
    status: 'ok',
    path: refusal(':path'),
    authority: refusal(':authority'),
    scheme: refusal(':scheme'),
    method: refusal(':method'),
    foo: refusal(':foo')
  };
  assert.deepStrictEqual(native.server, expected,
    'the response-side verdicts were read off the running node binary');
  assert.deepStrictEqual(ours.server, expected);
  assert.deepStrictEqual(native.errors, []);
  assert.deepStrictEqual(native.streamErrors, []);
  assert.deepStrictEqual(ours.errors, []);
  assert.deepStrictEqual(ours.streamErrors, []);
});

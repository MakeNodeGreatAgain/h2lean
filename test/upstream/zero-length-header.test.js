// Port of node's `test/parallel/test-http2-zero-length-header.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream's single block: a client opens a stream with a zero-length header name
// (`'': 'foo'`) and a header with an empty value (`bar: ''`). The server's 'stream'
// handler inspects the delivered headers: the nameless field is dropped, `bar`
// survives as an empty string, the object has a null prototype and carries an empty
// `sensitiveHeaders` symbol.
//
// Adaptations: `common`, `common.mustCall`, `common.hasCrypto` and the connection to
// the named host are replaced by the harness helpers, which bind a loopback port.
// The dynamic `:authority` is therefore `127.0.0.1:<port>` rather than upstream's
// `localhost:<port>` and is pinned as a boolean (authority equals the bound port)
// instead of a literal. The session is not destroyed by the handler; teardown is a
// `finally` with `closeServer()` and `client.destroy()`, and the wait for the
// captured headers is bounded. No response is generated, so there is no `date`
// header in this comparison.
//
// Node values pinned (read off the running v26.12.1 binary with
// out/probe-upstream-assign-lz.js): keys `[':authority', ':method', ':path',
// ':scheme', 'bar']`, `:method` GET, `:path` '/', `:scheme` http, `bar` '', a null
// prototype, one own symbol `Symbol(sensitiveHeaders)` whose value is `[]`, and no
// nameless field. h2lean matches every recorded field.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, connect, closeServer } = require('../diff-harness');

function describeHeaders(headers) {
  const out = {
    keys: Object.keys(headers).sort(),
    protoNull: Object.getPrototypeOf(headers) === null,
    symbols: Object.getOwnPropertySymbols(headers).map(String),
    method: headers[':method'],
    path: headers[':path'],
    scheme: headers[':scheme'],
    bar: headers.bar,
    authority: headers[':authority'],
    sensitiveHeaders: headers[http2.sensitiveHeaders]
  };
  return out;
}

async function arm(impl) {
  let captured;
  const srv = impl.createServer();
  srv.on('error', () => {});
  srv.on('stream', (stream, headers) => {
    captured = describeHeaders(headers);
  });
  const port = await listen(srv);
  const client = connect(port);
  try {
    await new Promise((resolve) => {
      const req = client.request({ ':path': '/', '': 'foo', 'bar': '' });
      req.on('error', () => {});
      req.end();
      let settled = false;
      const finish = () => {
        if (settled) {
          return;
        }
        settled = true;
        clearInterval(poll);
        clearTimeout(timer);
        resolve();
      };
      const poll = setInterval(() => {
        if (captured) {
          finish();
        }
      }, 5);
      poll.unref();
      const timer = setTimeout(finish, 1500);
      timer.unref();
    });
    const { authority, ...rest } = captured || {};
    return { ...rest, authorityMatchesPort: authority === `127.0.0.1:${port}` };
  } finally {
    client.destroy();
    await closeServer(srv);
  }
}

test('upstream zero-length-header: nameless field dropped, empty value kept', async () => {
  const native = await arm(http2);
  const ours = await arm(h2lean);
  const expected = {
    keys: [':authority', ':method', ':path', ':scheme', 'bar'],
    protoNull: true,
    symbols: ['Symbol(sensitiveHeaders)'],
    method: 'GET',
    path: '/',
    scheme: 'http',
    bar: '',
    sensitiveHeaders: [],
    authorityMatchesPort: true
  };
  assert.deepStrictEqual(native, expected,
    'the delivered header shape was read off the running node v26.12.1 binary');
  assert.deepStrictEqual(ours, expected);
});

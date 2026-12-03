// Port of node's `test/parallel/test-http2-compat-get-headers.js` at nodejs/node SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: every observable rule of the compat response's header
// map -- a fresh null-prototype copy on each getHeaders(), lower-cased names
// with numeric names enumerated first, '__proto__' as an ordinary field, a
// shared mutable Set-Cookie array, removal of all names through
// getHeaderNames(), and the ':status' that flushHeaders() adds to the map.
//
// Adaptations: upstream's in-handler `assert.deepStrictEqual` calls become
// recorded snapshots of the map (prototype, key order, values and copy
// identity); the two assertions that matter to the peer (the flushed status
// and x-sent field) are read from the client's response with `date` removed.
// The arm is bounded and tears down its client and server in `finally`.
//
// Node values pinned from the running v26.12.1 binary: the initial map has no
// keys and a null prototype; after the six setHeader calls its keys are
// ['2', '10', 'x-first', '__proto__', 'constructor', 'set-cookie'] with
// '__proto__' an own field; mutating the returned object changes no other
// snapshot, while pushing into its set-cookie array makes getHeader() report
// length 3; removing x-first and setting it again moves it to the end of the
// key order; after removing every name the map is empty again; flushHeaders()
// leaves ['x-sent', ':status'] with :status 200, which is what the peer sees.
'use strict';

const test = require('node:test');
const assert = require('node:assert');
const nodeHttp2 = require('node:http2');
const h2lean = require('../../index');
const { listen, connect, closeServer, request } = require('../diff-harness');

const GET = { ':method': 'GET', ':path': '/', ':scheme': 'http', ':authority': 'localhost' };

// Object.fromEntries writes '__proto__' as an own property, so the snapshot
// stays faithful to the map the application received.
function snap(res, cookies) {
  const map = res.getHeaders();
  const keys = Object.keys(map);
  return {
    protoNull: Object.getPrototypeOf(map) === null,
    keys,
    values: Object.fromEntries(keys.map((k) => [k, Array.isArray(map[k]) ? [...map[k]] : map[k]])),
    fresh: map !== res.getHeaders(),
    cookieIsSource: map['set-cookie'] === cookies,
    cookieLength: res.getHeader('set-cookie') === undefined ? null : res.getHeader('set-cookie').length
  };
}

function arm(lib) {
  return new Promise((resolve, reject) => {
    const log = {};
    const srv = lib.createServer((req, res) => {
      const cookies = ['first=value', 'second=value'];
      log.empty = snap(res, cookies);
      res.setHeader('X-First', 'first');
      res.setHeader('10', 'ten');
      res.setHeader('2', 'two');
      res.setHeader('__proto__', 'proto');
      res.setHeader('Constructor', 'constructor');
      res.setHeader('Set-Cookie', cookies);
      const first = res.getHeaders();
      log.set = snap(res, cookies);
      log.ownProto = Object.hasOwn(first, '__proto__');
      first['x-first'] = 'changed';
      first['x-new'] = 'new';
      delete first['2'];
      log.afterMutate = snap(res, cookies);
      first['set-cookie'].push('third=value');
      log.afterCookieMutate = snap(res, cookies);
      res.removeHeader('X-First');
      res.setHeader('X-First', 'replacement');
      log.afterReplace = snap(res, cookies);
      for (const name of res.getHeaderNames()) {
        res.removeHeader(name);
      }
      log.afterRemoveAll = snap(res, cookies);
      res.setHeader('X-Sent', 'value');
      res.flushHeaders();
      log.afterFlush = snap(res, cookies);
      log.headersSent = res.headersSent;
      res.end();
    });
    srv.on('error', reject);
    let client;
    let done = false;
    const timer = setTimeout(() => {
      log.result = 'HANG';
      settle();
    }, 5000);
    const settle = () => {
      if (done) {
        return;
      }
      done = true;
      clearTimeout(timer);
      if (client) {
        client.destroy();
      }
      closeServer(srv).then(() => resolve(log), reject);
    };
    listen(srv).then((port) => {
      client = connect(port);
      request(client, GET).then((r) => {
        const headers = Object.fromEntries(
          Object.keys(r.headers).map((k) => [k, r.headers[k]]));
        delete headers.date;
        log.result = { headers, body: r.body };
        settle();
      }, reject);
    }, reject);
  });
}

test('getHeaders snapshots the map, its key order and its copy semantics', async () => {
  const native = await arm(nodeHttp2);
  const ours = await arm(h2lean);

  assert.deepStrictEqual(ours, native);

  assert.strictEqual(native.empty.protoNull, true);
  assert.deepStrictEqual(native.empty.keys, []);
  assert.strictEqual(native.empty.fresh, true);
  assert.deepStrictEqual(native.set.keys,
    ['2', '10', 'x-first', '__proto__', 'constructor', 'set-cookie']);
  assert.strictEqual(native.ownProto, true);
  assert.strictEqual(native.set.values['__proto__'], 'proto');
  assert.strictEqual(native.set.cookieIsSource, true);
  assert.deepStrictEqual(native.afterMutate.values, native.set.values);
  assert.strictEqual(native.afterCookieMutate.cookieLength, 3);
  assert.deepStrictEqual(native.afterReplace.keys,
    ['2', '10', '__proto__', 'constructor', 'set-cookie', 'x-first']);
  assert.deepStrictEqual(native.afterRemoveAll.keys, []);
  assert.deepStrictEqual(native.afterFlush.keys, ['x-sent', ':status']);
  assert.strictEqual(native.afterFlush.values[':status'], 200);
  assert.strictEqual(native.headersSent, true);
  assert.deepStrictEqual(native.result, { headers: { ':status': 200, 'x-sent': 'value' }, body: '' });
});

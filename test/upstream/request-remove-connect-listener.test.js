// Port of node's `test/parallel/test-http2-request-remove-connect-listener.js`
// at nodejs/node SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: a server stream responds and ends; the client issues request()
// while the session is still connecting, attaches its own one-shot 'connect'
// listener, and checks that the session's internal 'connect' listener has been
// removed by the time the response arrives. The observable verdict is the
// session's listenerCount('connect') after the request, at connect, at response
// and at end.
//
// Adaptations: `common.mustCall` is replaced by recorded listener counts, and
// the upstream callback-driven close is replaced by an explicit client.destroy()
// plus closeServer() in a finally block. The wait for the response is behind a
// bounded deadline and both sides get error sinks. No generated `date` header is
// part of the comparison. The probe is out/probe-upstream-ten.js (mode
// connect-listener).
//
// Node values pinned (read off the running v26.12.1 binary): before request 0,
// immediately after request() 1, at 'connect' 0, at 'response' 0, at stream
// 'end' 0 and after end 0. core.js's request() registers an internal
// once('connect') while the session is still connecting (line 1940 of the
// bundled internal/http2/core.js), which accounts for the single listener after
// request(); it is gone by the time the application's connect listener runs.
// h2lean's request() now installs the same internal once('connect') listener;
// every count agrees on the two stacks.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

function settle(onDone, ms, note) {
  return new Promise((resolve, reject) => {
    setTimeout(() => reject(new Error(`timeout: ${note}`)), ms);
    onDone(resolve);
  });
}

async function arm(impl) {
  const facts = { errors: [] };
  const srv = impl.createServer();
  srv.on('error', (err) => facts.errors.push(`server:${err.code || err.message}`));
  srv.on('stream', (stream) => {
    stream.on('error', () => {});
    stream.respond();
    stream.end();
  });
  let client;
  try {
    const port = await listen(srv);
    client = impl.connect(`http://127.0.0.1:${port}`);
    client.on('error', (err) => facts.errors.push(`client:${err.code || err.message}`));
    facts.beforeRequest = client.listenerCount('connect');
    const req = client.request();
    facts.afterRequest = client.listenerCount('connect');
    client.once('connect', () => {
      facts.atConnect = client.listenerCount('connect');
    });
    await settle((done) => {
      req.on('response', () => {
        facts.atResponse = client.listenerCount('connect');
      });
      req.on('end', () => {
        facts.atEnd = client.listenerCount('connect');
        done();
      });
      req.on('error', done);
      req.resume();
    }, 4000, 'connect listener');
    facts.afterEnd = client.listenerCount('connect');
    return facts;
  } finally {
    if (client) {
      client.destroy();
    }
    await closeServer(srv);
  }
}

test('upstream request: the internal connect listener is gone by response time', async () => {
  const native = await arm(http2);
  const ours = await arm(h2lean);
  const expected = {
    beforeRequest: 0,
    afterRequest: 1,
    atConnect: 0,
    atResponse: 0,
    atEnd: 0,
    afterEnd: 0,
    errors: []
  };
  assert.deepStrictEqual(native, expected,
    'the listener counts were read off the running node binary');

  assert.deepStrictEqual(ours, expected);
});

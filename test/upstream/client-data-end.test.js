// Port of node's `test/parallel/test-http2-client-data-end.js` at nodejs/node SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: the server answers '/' with a pushed stream whose body is written in
// two turns ('pushed by server ' now, 'data' on setImmediate) while the parent response is
// written as 'te' and ended as 'st'. The client collects both bodies, the PUSH_PROMISE
// headers and the pushed stream's response headers; a Countdown(2) closes both ends when
// the parent and pushed streams are done.
//
// Adaptations: hasCrypto/Countdown/mustCall/mustSucceed become recorded facts and bounded
// promises. The `date` header is dropped from both header snapshots: it is generated per
// response and CONTRIBUTING.md 2 lists it as a known source of differential flakiness.
// Every server/client pair is run, because server push and PUSH_PROMISE reception live on
// opposite sides of this scenario.
//
// Node values pinned from the running v26.12.1 binary: one server stream; the promise
// arrives on stream 2 with flags 4 and headers :path /foobar, :method GET, :scheme http
// and :authority 127.0.0.1:<port>; the push callback sees flags 0; the pushed stream emits
// 'push' with flags 4 and status 200, content-type text/html and x-push-data
// "pushed by server"; both streams end with ['end', 'close'] and carry
// "pushed by server data" and "test" respectively; the main response is status 200 with
// content-type text/html; no errors on either side.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const nodeHttp2 = require('node:http2');
const h2lean = require('../../index');
const { listen } = require('../diff-harness');
function withTimeout(promise, ms, label) {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error(`timeout: ${label}`)), ms);
    timer.unref();
    promise.then((value) => {
      clearTimeout(timer);
      resolve(value);
    }, (err) => {
      clearTimeout(timer);
      reject(err);
    });
  });
}
function headersOf(headers, keys) {
  const out = {};
  for (const key of keys) {
    out[key] = headers[key];
  }
  return out;
}
async function dataEndArm(serverLib, clientLib) {
  const facts = {
    serverStreams: 0, pushCallbackFlags: null, errors: [], main: null, pushed: null, port: null
  };
  const srv = serverLib.createServer();
  let client = null;
  try {
    srv.on('stream', (stream, headers) => {
      facts.serverStreams++;
      if (headers[':path'] === '/') {
        stream.pushStream({ ':path': '/foobar' }, (err, push, _headers, flags) => {
          if (err) {
            facts.errors.push(`pushStream:${err.code || err.message}`);
            return;
          }
          facts.pushCallbackFlags = flags;
          push.respond({
            'content-type': 'text/html', 'x-push-data': 'pushed by server'
          });
          push.write('pushed by server ');
          setImmediate(() => push.end('data'));
          stream.end('st');
        });
      }
      stream.respond({ 'content-type': 'text/html' });
      stream.write('te');
    });
    srv.on('error', (err) => facts.errors.push(`srv:${err.code || err.message}`));
    const port = await listen(srv);
    facts.port = port;
    client = clientLib.connect(`http://127.0.0.1:${port}`);
    client.on('error', (err) => facts.errors.push(`client:${err.code || err.message}`));
    const req = client.request();
    req.on('error', (err) => facts.errors.push(`req:${err.code || err.message}`));
    const main = { headers: null, body: '', events: [] };
    req.on('response', (headers) => {
      main.headers = headersOf(headers, [':status', 'content-type']);
    });
    req.setEncoding('utf8');
    req.on('data', (chunk) => {
      main.body += chunk;
    });
    for (const name of ['end', 'close', 'aborted']) {
      req.on(name, () => main.events.push(name));
    }
    const mainClosed = new Promise((resolve) => req.once('close', resolve));
    let resolvePushed;
    const pushedClosed = new Promise((resolve) => {
      resolvePushed = resolve;
    });
    client.on('stream', (stream, promiseHeaders, flags) => {
      const pushed = {
        id: stream.id, headers: headersOf(promiseHeaders,
          [':path', ':method', ':scheme', ':authority']),
        flags, pushHeaders: [], pushFlags: [], body: '', events: []
      };
      facts.pushed = pushed;
      stream.on('push', (headers, pushFlags) => {
        pushed.pushHeaders.push(headersOf(headers,
          [':status', 'content-type', 'x-push-data']));
        pushed.pushFlags.push(pushFlags);
      });
      stream.on('response', (headers) => pushed.events.push(['response', { ...headers }]));
      stream.setEncoding('utf8');
      stream.on('data', (chunk) => {
        pushed.body += chunk;
      });
      for (const name of ['end', 'close', 'aborted']) {
        stream.on(name, () => pushed.events.push(name));
      }
      stream.on('error', (err) => pushed.events.push(`error:${err.code}`));
      stream.once('close', resolvePushed);
      stream.resume();
    });
    req.end();
    await withTimeout(Promise.all([mainClosed, pushedClosed]), 6000, 'push round trip');
    facts.main = main;
  } finally {
    if (client !== null) {
      client.destroy();
    }
    for (const session of srv.sessions || []) {
      session.destroy();
    }
    await new Promise((resolve) => srv.close(resolve));
  }
  return facts;
}
function normalize(facts) {
  const out = { ...facts, port: null };
  out.pushed = {
    ...facts.pushed,
    headers: { ...facts.pushed.headers, ':authority': '127.0.0.1:<port>' }
  };
  return out;
}
test('upstream: a pushed body ending one turn later reaches the client whole', async () => {
  const nodeFacts = await dataEndArm(nodeHttp2, nodeHttp2);
  assert.strictEqual(nodeFacts.serverStreams, 1);
  assert.deepStrictEqual(nodeFacts.errors, []);
  assert.strictEqual(nodeFacts.pushCallbackFlags, 0);
  assert.deepStrictEqual(nodeFacts.main, {
    headers: { ':status': 200, 'content-type': 'text/html' },
    body: 'test', events: ['end', 'close']
  });
  const pushed = nodeFacts.pushed;
  assert.strictEqual(pushed.id, 2);
  assert.strictEqual(pushed.flags, 4);
  assert.strictEqual(pushed.headers[':path'], '/foobar');
  assert.strictEqual(pushed.headers[':method'], 'GET');
  assert.strictEqual(pushed.headers[':scheme'], 'http');
  assert.ok(/^127\.0\.0\.1:\d+$/.test(pushed.headers[':authority']),
    'the authority is the listening address node filled in');
  assert.deepStrictEqual(pushed.pushHeaders, [{
    ':status': 200, 'content-type': 'text/html', 'x-push-data': 'pushed by server'
  }]);
  assert.deepStrictEqual(pushed.pushFlags, [4]);
  assert.strictEqual(pushed.body, 'pushed by server data');
  assert.deepStrictEqual(pushed.events, ['end', 'close']);
  for (const [serverLib, clientLib] of [
    [h2lean, nodeHttp2], [nodeHttp2, h2lean], [h2lean, h2lean]
  ]) {
    const facts = await dataEndArm(serverLib, clientLib);
    assert.strictEqual(facts.pushed.headers[':authority'], `127.0.0.1:${facts.port}`);
    assert.deepStrictEqual(normalize(facts), normalize(nodeFacts),
      `client=${clientLib === h2lean ? 'h2lean' : 'node'} server=${serverLib === h2lean ? 'h2lean' : 'node'}`);
  }
});

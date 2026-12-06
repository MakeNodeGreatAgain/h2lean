// Port of node's `test/parallel/test-http2-server-push-disabled.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: a client opens a session with SETTINGS enablePush=false.
// The server observes that setting in its remoteSettings event, reports
// pushAllowed=false on the accepted stream, and refuses pushStream() with
// ERR_HTTP2_PUSH_DISABLED; no PUSH_PROMISE may reach the client, and the plain
// response body is still delivered.
//
// Adaptations: `common`, `common.mustCall`, `common.mustNotCall`,
// `common.hasCrypto` and the HTTP/1-style URL are replaced by recorded facts on
// a loopback port; the throw is captured as `{ name, code, message }`. The client
// is fixed to node:http2 because the SETTINGS option belongs to the client under
// test and the server implementation is varied. The request await is behind a
// bounded guard, sinks stop recording before teardown, the client is destroyed
// and the server closed in a finally. The generated `date` header is not part of
// the comparison.
//
// Node values pinned (read off the running v26.12.1 binary with
// out/probe-u-pushdisabled.js): remoteSettings carries enablePush false exactly
// once, pushAllowed is false, one pushStream call throws Error /
// ERR_HTTP2_PUSH_DISABLED "HTTP/2 client has disabled push streams", the client
// records zero pushed streams and body 'test'. h2lean pins the same values.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

function errFact(err) {
  return {
    name: err.name,
    code: err.code === undefined ? 'undefined' : err.code,
    message: err.message
  };
}

function withTimeout(promise, label, ms) {
  let timer;
  const guard = new Promise((_, reject) => {
    timer = setTimeout(() => reject(new Error(`timeout: ${label}`)), ms);
    timer.unref();
  });
  return Promise.race([promise, guard]).finally(() => clearTimeout(timer));
}

async function arm(impl) {
  const facts = {
    remoteSettings: [], streamEvents: 0, pushAllowed: null,
    pushThrows: [], sessionErrors: [], clientErrors: [], body: ''
  };
  let recording = true;
  const server = impl.createServer();
  server.on('error', () => {});
  server.on('session', (session) => {
    session.on('error', (err) => {
      if (recording) {
        facts.sessionErrors.push(err.code || err.message);
      }
    });
    session.on('remoteSettings', (settings) => {
      if (recording) {
        facts.remoteSettings.push(settings.enablePush);
      }
    });
  });
  server.on('stream', (stream) => {
    if (recording) {
      facts.pushAllowed = stream.pushAllowed;
      try {
        stream.pushStream({ ':scheme': 'http', ':path': '/foobar', ':authority': '127.0.0.1' }, () => {});
        facts.pushThrows.push(null);
      } catch (err) {
        facts.pushThrows.push(errFact(err));
      }
    }
    stream.respond({ ':status': 200 });
    stream.end('test');
  });
  let client;
  try {
    const port = await listen(server);
    client = http2.connect(`http://127.0.0.1:${port}`, { settings: { enablePush: false } });
    client.on('error', (err) => {
      if (recording) {
        facts.clientErrors.push(err.code || err.message);
      }
    });
    client.on('stream', () => {
      if (recording) {
        facts.streamEvents++;
      }
    });
    const req = client.request({ ':path': '/' });
    req.setEncoding('latin1');
    req.on('data', (chunk) => {
      if (recording) {
        facts.body += chunk;
      }
    });
    await withTimeout(new Promise((resolve, reject) => {
      req.on('end', resolve);
      req.on('error', reject);
      req.end();
    }), 'push-disabled response', 5000);
  } finally {
    recording = false;
    if (client) {
      client.destroy();
    }
    await closeServer(server);
  }
  return facts;
}

test('upstream server-push-disabled: enablePush=false is observed and push refused', async () => {
  const native = await arm(http2);
  const ours = await arm(h2lean);
  const expected = {
    remoteSettings: [false],
    streamEvents: 0,
    pushAllowed: false,
    pushThrows: [{
      name: 'Error',
      code: 'ERR_HTTP2_PUSH_DISABLED',
      message: 'HTTP/2 client has disabled push streams'
    }],
    sessionErrors: [],
    clientErrors: [],
    body: 'test'
  };
  assert.deepStrictEqual(native, expected,
    'the push-disabled transcript was read off the running node binary');
  assert.deepStrictEqual(ours, expected);
});

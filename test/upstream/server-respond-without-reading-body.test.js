// Port of node's `test/parallel/test-http2-server-respond-without-reading-body.js`
// at nodejs/node SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: a server finishes and ends its response without ever
// reading the request body. The server-side auto-drain pulls the body off the
// wire so the stream still emits 'end' and then 'close' cleanly -- no 'aborted'
// and no 'error' -- and `aborted` stays false while `destroyed` is true at
// 'close'. The client must receive the response body normally.
//
// Adaptations: `common`, `common.mustCall`, `common.mustNotCall`,
// `common.hasCrypto` and the HTTP/1-style URL are replaced by recorded facts on a
// loopback port. The private `_readableState.endEmitted` assertion is not pinned;
// the public 'end' event is the observable fact. The client is fixed to
// node:http2 and the server implementation is varied; the request await is
// behind a bounded guard, sinks stop recording before teardown, the client is
// destroyed and the server closed in a finally. The generated `date` header is
// not part of the comparison.
//
// Node values pinned (read off the running v26.12.1 binary with
// out/probe-u-nobodyread.js): with a 16 KiB POST body the server stream emits
// exactly ['end', 'close'], the close state is aborted false / destroyed true,
// no error is emitted anywhere, and the client reads body 'ok'. h2lean pins the
// same surface facts; only its private `_readableState` is absent.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer, connect } = require('../diff-harness');

function withTimeout(promise, label, ms) {
  let timer;
  const guard = new Promise((_, reject) => {
    timer = setTimeout(() => reject(new Error(`timeout: ${label}`)), ms);
    timer.unref();
  });
  return Promise.race([promise, guard]).finally(() => clearTimeout(timer));
}

async function arm(impl) {
  const facts = { events: [], closeState: null, body: '', serverErrors: [], clientErrors: [] };
  let recording = true;
  const server = impl.createServer();
  server.on('error', (err) => {
    if (recording) {
      facts.serverErrors.push(err.code || err.message);
    }
  });
  server.on('stream', (stream) => {
    stream.on('end', () => {
      if (recording) {
        facts.events.push('end');
      }
    });
    stream.on('aborted', () => {
      if (recording) {
        facts.events.push('aborted');
      }
    });
    stream.on('error', (err) => {
      if (recording) {
        facts.events.push(`error:${err.code}`);
      }
    });
    stream.on('close', () => {
      if (recording) {
        facts.events.push('close');
        facts.closeState = { aborted: stream.aborted, destroyed: stream.destroyed };
      }
    });
    stream.respond({ ':status': 200 });
    stream.end('ok');
  });
  let client;
  try {
    const port = await listen(server);
    client = connect(port);
    client.on('error', (err) => {
      if (recording) {
        facts.clientErrors.push(err.code || err.message);
      }
    });
    const req = client.request({ ':method': 'POST' });
    req.on('error', () => {});
    req.setEncoding('latin1');
    req.on('data', (chunk) => {
      if (recording) {
        facts.body += chunk;
      }
    });
    await withTimeout(new Promise((resolve, reject) => {
      req.on('end', resolve);
      req.on('error', reject);
      req.end(Buffer.alloc(16 * 1024));
    }), 'unread-body response', 5000);
  } finally {
    recording = false;
    if (client) {
      client.destroy();
    }
    await closeServer(server);
  }
  return facts;
}

test('upstream server-respond-without-reading-body: auto-drain ends and closes cleanly', async () => {
  const native = await arm(http2);
  const ours = await arm(h2lean);
  const expected = {
    events: ['end', 'close'],
    closeState: { aborted: false, destroyed: true },
    body: 'ok',
    serverErrors: [],
    clientErrors: []
  };
  assert.deepStrictEqual(native, expected,
    'the clean auto-drain transcript was read off the running node binary');
  assert.deepStrictEqual(ours, expected);
});

// Port of node's `test/parallel/test-http2-dont-lose-data.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream's block pushes a stream carrying 'a push stream', answers the parent
// with 'hello world', and on the client reads the pushed body to its end before
// attaching any data handler to the parent -- the parent handlers arrive one
// setImmediate later. Upstream's comment says removing that setImmediate makes
// the old data-loss bug disappear, so the deferred read and the event order are
// the object of the port: both bodies must survive the delay.
//
// Adaptations: mustCall/mustSucceed become recorded facts (event order, promise
// headers, both body strings), `common.hasCrypto` is not applicable (h2c), and
// localhost becomes a loopback port from the shared harness. All four
// client/server library pairs run. The generated `date` header is not compared
// and the promise's :authority carries the per-run port, so only :method and
// :path are pinned. Every client and server is destroyed in finally, waits are
// behind a ref'd deadline, and facts are snapshotted before teardown.
//
// Node values pinned (read off the running v26.12.1 binary, two rounds per pair):
// server pushAllowed true; promise :method GET and :path /file; client events
// ['push-stream', 'response', 'push-end', 'immediate', 'req-end', 'req-close'];
// pushed body 'a push stream', parent body 'hello world', no errors on either
// side. h2lean agrees on every one of those facts.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');
function withTimeout(promise, ms, label) {
  let timer;
  const deadline = new Promise((_, reject) => {
    timer = setTimeout(() => reject(new Error(`timeout: ${label}`)), ms);
  });
  return Promise.race([promise, deadline]).finally(() => clearTimeout(timer));
}
async function arm(serverLib, clientLib) {
  const facts = {
    pushAllowed: null,
    events: [],
    errors: [],
    promise: null,
    pushBody: '',
    body: ''
  };
  const srv = serverLib.createServer();
  let client;
  let req;
  let resolveClose;
  let snapshot;
  const closed = new Promise((resolve) => {
    resolveClose = resolve;
  });
  srv.on('error', (err) => facts.errors.push(`server:${err.code}`));
  srv.on('stream', (stream) => {
    facts.pushAllowed = stream.pushAllowed;
    stream.pushStream({ ':path': '/file' }, (err, pushStream) => {
      if (err) {
        facts.errors.push(`push:${err.code || err.message}`);
        return;
      }
      pushStream.respond();
      pushStream.end('a push stream');
    });
    stream.respond();
    stream.end('hello world');
  });
  const port = await listen(srv);
  try {
    client = clientLib.connect(`http://127.0.0.1:${port}`);
    client.on('error', (err) => facts.errors.push(`session:${err.code}`));
    client.on('stream', (pushStream, headers) => {
      facts.events.push('push-stream');
      facts.promise = {
        ':method': headers[':method'],
        ':path': headers[':path']
      };
      pushStream.setEncoding('utf8');
      pushStream.on('data', (chunk) => {
        facts.pushBody += chunk;
      });
      pushStream.on('error', (err) => facts.errors.push(`pushed:${err.code}`));
      pushStream.on('end', () => {
        facts.events.push('push-end');
        // The parent is read only from the next turn of the loop, as upstream.
        setImmediate(() => {
          facts.events.push('immediate');
          req.setEncoding('utf8');
          req.on('data', (chunk) => {
            facts.body += chunk;
          });
          req.on('end', () => facts.events.push('req-end'));
        });
      });
    });
    req = client.request();
    req.on('response', () => facts.events.push('response'));
    req.on('error', (err) => facts.errors.push(`request:${err.code}`));
    req.on('close', () => {
      facts.events.push('req-close');
      resolveClose();
    });
    req.end();
    await withTimeout(closed, 5000, 'parent request close');
    await new Promise((resolve) => setTimeout(resolve, 100));
    snapshot = {
      pushAllowed: facts.pushAllowed,
      events: [...facts.events],
      errors: [...facts.errors],
      promise: facts.promise,
      pushBody: facts.pushBody,
      body: facts.body
    };
  } finally {
    if (client) {
      client.destroy();
    }
    for (const session of srv.sessions || []) {
      session.destroy();
    }
    await closeServer(srv);
  }
  return snapshot;
}
const NODE_FACTS = {
  pushAllowed: true,
  events: [
    'push-stream', 'response', 'push-end', 'immediate', 'req-end', 'req-close'
  ],
  errors: [],
  promise: { ':method': 'GET', ':path': '/file' },
  pushBody: 'a push stream',
  body: 'hello world'
};
test('upstream dont-lose-data: deferred parent read after the push ends', async () => {
  for (const [label, clientLib, serverLib] of [
    ['node client / node server', http2, http2],
    ['node client / h2lean server', http2, h2lean],
    ['h2lean client / node server', h2lean, http2],
    ['h2lean client / h2lean server', h2lean, h2lean]
  ]) {
    const measured = await arm(serverLib, clientLib);
    assert.deepStrictEqual(measured, NODE_FACTS, label);
  }
});

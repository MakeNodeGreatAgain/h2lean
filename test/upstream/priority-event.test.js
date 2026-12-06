// Port of node's `test/parallel/test-http2-priority-event.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: both the server stream and the client request call the
// lower-level priority() API, and both a server-level and a stream-level
// 'priority' event are expected to stay absent because nghttp2 stopped
// signalling priority. The exchange itself must still complete normally.
//
// Adaptations: `common.mustCall`/`mustNotCall` and the deprecation-warning
// expectation are replaced by recorded counts and return values; no node
// internals are required. Both arms run the same server and client scripts,
// all waits are bounded, error sinks are installed, and the client and server
// are destroyed in a finally block. The generated `date` header is excluded
// from the comparison.
//
// Node values pinned (read off the running v26.12.1 binary): both priority()
// calls return undefined, neither 'priority' event fires on either side, the
// response is 200 with body "hello world", the request ends, and no errors
// fire. h2lean measured the same facts.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

async function arm(impl) {
  const facts = {
    serverPriority: 0, clientPriority: 0, streamReturn: null, reqReturn: null,
    status: null, body: null, ended: false, errors: []
  };
  const server = impl.createServer();
  server.on('error', (err) => facts.errors.push(`server:${err.code || err.message}`));
  server.on('priority', () => {
    facts.serverPriority += 1;
  });
  server.on('stream', (stream) => {
    const ret = stream.priority({ parent: 0, weight: 1, exclusive: false });
    facts.streamReturn = ret === undefined ? 'undefined' : ret;
    stream.respond({ 'content-type': 'text/html', ':status': 200 });
    stream.end('hello world');
  });
  let client;
  try {
    const port = await listen(server);
    client = impl.connect(`http://127.0.0.1:${port}`);
    client.on('error', (err) => facts.errors.push(`client:${err.code || err.message}`));
    await new Promise((resolve) => {
      let done = false;
      const finish = () => {
        if (done) {
          return;
        }
        done = true;
        clearTimeout(timer);
        resolve();
      };
      const timer = setTimeout(finish, 6000);
      timer.unref();
      const req = client.request({ ':path': '/' });
      req.on('priority', () => {
        facts.clientPriority += 1;
      });
      client.on('connect', () => {
        const ret = req.priority({ parent: 0, weight: 1, exclusive: false });
        facts.reqReturn = ret === undefined ? 'undefined' : ret;
      });
      req.on('response', (headers) => {
        facts.status = headers[':status'];
      });
      req.setEncoding('latin1');
      let body = '';
      req.on('data', (chunk) => {
        body += chunk;
      });
      req.on('end', () => {
        facts.ended = true;
        facts.body = body;
        finish();
      });
      req.on('error', (err) => facts.errors.push(`req:${err.code || err.message}`));
      req.end();
    });
  } finally {
    if (client) {
      client.destroy();
    }
    await closeServer(server);
  }
  return facts;
}

test('upstream priority event: priority signalling is inert but the stream works', async () => {
  const native = await arm(http2);
  const ours = await arm(h2lean);
  const expected = {
    serverPriority: 0, clientPriority: 0,
    streamReturn: 'undefined', reqReturn: 'undefined',
    status: 200, body: 'hello world', ended: true, errors: []
  };
  assert.deepStrictEqual(native, expected, 'the priority facts were read off the running node binary');
  assert.deepStrictEqual(ours, expected);
});

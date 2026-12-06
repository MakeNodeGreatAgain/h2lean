// Port of node's `test/parallel/test-http2-priority-cycle-.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: three client requests set stream dependencies forming a
// cycle (1 -> 5, 2 -> 1, 3 -> 3 in stream-id terms: parents 5, 1 and 3). The
// upstream server asserted a 'priority' event for each, but the point of the
// test was that a dependency cycle may exist without crashing either peer.
//
// Adaptations: `common`, `Countdown` and the deprecation-warning expectation are
// not portable surface API; priority() calls are made directly and their return
// values, any priority events, response statuses, bodies and errors are
// recorded instead. The 10000-byte response body is bounded. Both arms use the
// same script, every client is destroyed and the server closed in a finally
// block, and all waits have bounded timeouts with error sinks installed.
//
// Node values pinned (read off the running v26.12.1 binary): priority()
// returns undefined on every request; neither the server nor the client emits
// a 'priority' event (RFC 9113 deprecated priority signalling), all three
// requests answer 200 with body "hello world" and end, and no errors fire.
// h2lean measured the same facts.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

async function arm(impl) {
  const facts = {
    serverPriority: 0, clientPriority: 0, reqReturns: [], statuses: [],
    bodies: [], closed: 0, errors: []
  };
  const server = impl.createServer();
  server.on('error', (err) => facts.errors.push(`server:${err.code || err.message}`));
  server.on('priority', () => {
    facts.serverPriority += 1;
  });
  server.on('stream', (stream) => {
    stream.respond({ ':status': 200 });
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
      const parents = [5, 1, 3];
      let remaining = parents.length;
      parents.forEach((parent) => {
        const req = client.request({ ':path': '/' });
        req.on('priority', () => {
          facts.clientPriority += 1;
        });
        const ret = req.priority({ parent });
        facts.reqReturns.push(ret === undefined ? 'undefined' : ret);
        req.on('response', (headers) => facts.statuses.push(headers[':status']));
        req.setEncoding('latin1');
        let body = '';
        req.on('data', (chunk) => {
          body += chunk;
        });
        req.on('end', () => {
          facts.bodies.push(body);
          facts.closed += 1;
        });
        req.on('error', (err) => facts.errors.push(`req:${err.code || err.message}`));
        req.on('close', () => {
          remaining -= 1;
          if (remaining === 0) {
            finish();
          }
        });
        req.end();
      });
    });
  } finally {
    if (client) {
      client.destroy();
    }
    await closeServer(server);
  }
  return facts;
}

test('upstream priority cycle: dependencies form a cycle without breaking streams', async () => {
  const native = await arm(http2);
  const ours = await arm(h2lean);
  const expected = {
    serverPriority: 0, clientPriority: 0,
    reqReturns: ['undefined', 'undefined', 'undefined'],
    statuses: [200, 200, 200],
    bodies: ['hello world', 'hello world', 'hello world'],
    closed: 3, errors: []
  };
  assert.deepStrictEqual(native, expected, 'the priority facts were read off the running node binary');
  assert.deepStrictEqual(ours, expected);
});

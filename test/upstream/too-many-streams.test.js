// Port of node's `test/parallel/test-http2-too-many-streams.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: a server advertises maxConcurrentStreams: 1, then three
// requests are issued (two together, a third after the first closes). The
// application must never see more than one open stream at a time even though
// the client submits more than one; every request is eventually answered with
// "ok". The countdown in upstream is replaced by the number of observed closes.
//
// Adaptations: `common`, `common.mustCall` and the `common/countdown` helper are
// replaced by recorded facts; `localhost` becomes a loopback port and no
// certificate fixture is needed for h2c. Both arms run the same script. Only
// stable observables are recorded: the advertised setting, server stream ids,
// the maximum number of simultaneously open handler calls, response statuses,
// bodies and session errors. The order of 'close' on one stack versus
// 'response' on the other is credit-release timing and is deliberately not
// compared. The wait is bounded and records HANG instead of leaving the file
// silent; clients and streams have error sinks and are destroyed/closed in a
// finally block. The generated `date` header is not part of the comparison:
// only :status and the body are read.
//
// Node values pinned (read off the running v26.12.1 binary with
// out/probe-port-limits.js): the peer advertises maxConcurrentStreams 1, only
// three streams are ever opened, with ids 1, 3 and 5, the maximum concurrent
// count in the handler is exactly 1, all three responses are 200 with body
// "ok", and no session error is reported. h2lean reports the same facts in
// five of five rounds.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

async function arm(impl) {
  const facts = {
    errors: [], serverStreamIds: [], maxConcurrent: 0,
    responses: [], bodies: [], closed: 0
  };
  let open = 0;
  const server = impl.createServer({ settings: { maxConcurrentStreams: 1 } }, (req, res) => {
    facts.serverStreamIds.push(req.stream.id);
    open++;
    facts.maxConcurrent = Math.max(facts.maxConcurrent, open);
    res.on('error', () => {});
    setImmediate(() => res.end('ok'));
  });
  server.on('error', (err) => facts.errors.push(`server:${err.code || err.message}`));
  server.on('stream', (stream) => {
    stream.on('error', () => {});
    stream.on('close', () => {
      open--;
    });
  });
  let client;
  try {
    const port = await listen(server);
    client = impl.connect(`http://127.0.0.1:${port}`);
    client.on('error', (err) => facts.errors.push(`client:${err.code || err.message}`));
    await new Promise((resolve) => {
      const timer = setTimeout(() => {
        facts.errors.push('HANG');
        resolve();
      }, 3000);
      client.on('remoteSettings', (settings) => {
        facts.remoteMaxConcurrentStreams = settings.maxConcurrentStreams;
        const request = (index) => {
          const req = client.request({ ':path': '/' });
          req.on('response', (headers) => {
            facts.responses[index] = headers[':status'];
          });
          req.setEncoding('latin1');
          req.on('data', (chunk) => {
            facts.bodies[index] = (facts.bodies[index] || '') + chunk;
          });
          req.on('error', (err) => facts.errors.push(`req:${err.code || err.message}`));
          req.on('close', () => {
            facts.closed++;
            if (facts.closed === 3) {
              clearTimeout(timer);
              resolve();
            }
          });
          return req;
        };
        const first = request(0);
        request(1);
        first.on('close', () => setImmediate(() => request(2)));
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

test('upstream too-many-streams: only one stream is open at a time on both stacks', async () => {
  const native = await arm(http2);
  const ours = await arm(h2lean);
  const expected = {
    errors: [],
    remoteMaxConcurrentStreams: 1,
    serverStreamIds: [1, 3, 5],
    maxConcurrent: 1,
    responses: [200, 200, 200],
    bodies: ['ok', 'ok', 'ok'],
    closed: 3
  };
  assert.deepStrictEqual(native, expected,
    'the cap and the three answers were read off the running node binary');
  assert.deepStrictEqual(ours, expected);
});

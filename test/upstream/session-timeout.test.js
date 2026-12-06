// Port of node's `test/parallel/test-http2-session-timeout.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: the server's idle timeout starts disabled, the first request
// is timed, and `server.timeout` is then set to twice that duration (as a BigInt).
// Requests keep coming; if any round trips slower than twice the configured
// timeout the server's 'timeout' listener, which upstream makes fail unconditionally,
// would fire. The point is that fast successive requests on one session must never
// trip the idle timer.
//
// Adaptations: upstream's open-ended recursive loop is replaced by a bounded run of
// twelve requests and a fixed sub-second BigInt timeout (CONTRIBUTING.md §2: delays
// at or above 1000 ms ride the shared FastTimer clock and make timing verdicts
// flake). `common.mustCall`/`mustNotCall` become recorded facts and a bounded
// promise; `localhost` becomes a loopback port. The server and session 'timeout'
// listeners are recorded instead of being allowed to fail the process, so a late
// event lands in the transcript rather than in an uncaught throw. Every client is
// destroyed and every server closed in a finally block, with all error sinks
// installed. The generated `date` header is not part of the comparison.
//
// Node values pinned (read off the running v26.12.1 binary with scratch probe
// out/probe-session-timeout.js): with `server.timeout` set to 0n before listen and
// 200n after the first response, twelve requests all returned status 200, neither
// the server nor the session emitted 'timeout', no errors were recorded, and
// `typeof server.timeout` stayed 'bigint'. h2lean produced the same transcript.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const nodeHttp2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

const REQUESTS = 12;
const IDLE_TIMEOUT = 200n;

async function arm(impl) {
  const facts = {
    statuses: [],
    timeouts: [],
    errors: [],
    timeoutType: null,
    timeoutValue: null,
    timedOut: false
  };
  const srv = impl.createServer();
  srv.timeout = 0n;
  srv.on('error', (err) => facts.errors.push(`server:${err.code || err.message}`));
  srv.on('timeout', () => facts.timeouts.push('server'));
  srv.on('session', (session) => {
    session.on('timeout', () => facts.timeouts.push('session'));
    session.on('error', (err) => facts.errors.push(`session:${err.code || err.message}`));
  });
  srv.on('request', (req, res) => {
    res.end();
    req.on('error', () => {});
  });
  const port = await listen(srv);
  let client;
  const timer = setTimeout(() => {
    facts.timedOut = true;
  }, 6000);
  try {
    client = impl.connect(`http://127.0.0.1:${port}`);
    client.on('error', (err) => facts.errors.push(`client:${err.code || err.message}`));
    for (let i = 0; i < REQUESTS; i++) {
      const status = await new Promise((resolve) => {
        const guard = setTimeout(() => resolve('no-response'), 1500);
        const req = client.request({
          ':path': '/foobar',
          ':method': 'GET',
          ':scheme': 'http',
          ':authority': `127.0.0.1:${port}`
        });
        req.on('error', (err) => {
          facts.errors.push(`request:${err.code || err.message}`);
        });
        req.resume();
        req.end();
        req.on('response', (headers) => {
          clearTimeout(guard);
          resolve(headers[':status']);
        });
      });
      facts.statuses.push(status);
      if (i === 0) {
        srv.timeout = IDLE_TIMEOUT;
        facts.timeoutType = typeof srv.timeout;
        facts.timeoutValue = String(srv.timeout);
      }
    }
    await new Promise((resolve) => setTimeout(resolve, 50));
    return facts;
  } finally {
    clearTimeout(timer);
    if (client) {
      client.destroy();
    }
    for (const session of srv.sessions || []) {
      session.destroy();
    }
    await closeServer(srv);
  }
}

test('upstream: fast requests on one session do not trip the idle timeout', async () => {
  const expected = {
    statuses: Array(REQUESTS).fill(200),
    timeouts: [],
    errors: [],
    timeoutType: 'bigint',
    timeoutValue: String(IDLE_TIMEOUT),
    timedOut: false
  };
  for (const [name, impl] of [['node', nodeHttp2], ['h2lean', h2lean]]) {
    const facts = await arm(impl);
    assert.deepStrictEqual(facts, expected, `${name}: read off the running node binary`);
  }
});

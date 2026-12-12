// Port of node's `test/parallel/test-http2-session-timeout-cleared-on-close.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: a server with a 30 s idle timeout serves one request; the
// client then calls `session.close()`, sending GOAWAY. On the server session's
// 'close' event upstream asserts `session.timeout === 0`, i.e. that closing has
// disarmed the idle timer, and that the 'timeout' callback was never called.
//
// Adaptations: `common.mustCall`/`mustNotCall` become recorded facts behind a
// bounded promise; `localhost` becomes a loopback port. The `session.timeout`
// assertion is re-pinned from live measurements instead of copied from upstream:
// v22.24.0 and v24.24.0 report 30000 at 'close' (closeSession sets
// SESSION_FLAGS_DESTROYED before calling setTimeout(0), and setStreamTimeout's
// destroyed guard then suppresses the clear), while v26.15.0 reports 0 (the two
// lines were swapped in internal/http2/core.js:1256-1267). h2lean follows the
// reference binary and clears the property ahead of the destroyed flag, so it
// reports 0 on every major. Every client is destroyed and the server closed in a
// finally block, all error sinks are installed and the one long await is bounded.
// The generated `date` header is not part of the comparison.
//
// Node values pinned (live probes on each installed binary, this same arm):
// status 200, body 'ok', the server session emits 'session' then 'close',
// `session.timeout` reads 30000 when opened on all three binaries, reads 30000
// at 'close' on v22.24.0/v24.24.0 and 0 on v26.15.0, the GOAWAY reaches the
// server, no 'timeout' event fires on either side, and no errors are recorded.
// h2lean reads 0 at close on all three; every other field agrees with node.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const nodeHttp2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

const NODE_MAJOR = Number(process.versions.node.split('.')[0]);
const NODE_MINOR = Number(process.versions.node.split('.')[1]);
// closeSession's order changed inside v26: measured 30000 at close on v22.24.0,
// v24.24.0 and the earlier v26.12.1 pin in this file, 0 on v26.15.0. Only 26.15
// is installed here, so the gate sits at the measured point (26.15) rather than
// guessing at 26.13/26.14. h2lean follows the reference and always reports 0.
const NODE_TIMEOUT_AT_CLOSE =
  NODE_MAJOR > 26 || (NODE_MAJOR === 26 && NODE_MINOR >= 15) ? 0 : 30000;
const H2LEAN_TIMEOUT_AT_CLOSE = 0;

async function arm(serverLib, clientLib) {
  const facts = {
    status: null,
    body: '',
    timeoutAtOpen: null,
    timeoutAtOpenType: null,
    timeoutAtClose: null,
    timeoutAtCloseType: null,
    sessionEvents: [],
    goaways: 0,
    timeouts: 0,
    errors: [],
    timedOut: false
  };
  const srv = serverLib.createServer();
  srv.setTimeout(30000, () => {
    facts.timeouts++;
  });
  srv.on('error', (err) => facts.errors.push(`server:${err.code || err.message}`));
  srv.on('timeout', () => {
    facts.timeouts++;
  });
  srv.on('session', (session) => {
    facts.sessionEvents.push('session');
    facts.timeoutAtOpen = session.timeout;
    facts.timeoutAtOpenType = typeof session.timeout;
    session.on('goaway', () => {
      facts.goaways++;
    });
    session.on('timeout', () => {
      facts.timeouts++;
    });
    session.on('error', (err) => facts.errors.push(`session:${err.code || err.message}`));
    session.on('close', () => {
      facts.sessionEvents.push('close');
      facts.timeoutAtClose = session.timeout;
      facts.timeoutAtCloseType = typeof session.timeout;
    });
  });
  srv.on('stream', (stream) => {
    stream.respond({ ':status': 200 });
    stream.end('ok');
    stream.on('error', () => {});
  });
  const port = await listen(srv);
  let client;
  const timer = setTimeout(() => {
    facts.timedOut = true;
  }, 6000);
  try {
    client = clientLib.connect(`http://127.0.0.1:${port}`);
    client.on('error', (err) => facts.errors.push(`client:${err.code || err.message}`));
    await new Promise((resolve) => {
      const guard = setTimeout(resolve, 4000);
      const req = client.request();
      req.on('error', (err) => facts.errors.push(`request:${err.code || err.message}`));
      req.resume();
      req.on('response', (headers) => {
        facts.status = headers[':status'];
      });
      req.setEncoding('latin1');
      req.on('data', (chunk) => {
        facts.body += chunk === undefined ? '' : chunk;
      });
      req.on('end', () => {
        client.close();
      });
      const poll = setInterval(() => {
        if (facts.sessionEvents.includes('close')) {
          clearInterval(poll);
          clearTimeout(guard);
          resolve();
        }
      }, 10);
      poll.unref();
    });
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

test('upstream: a graceful client close leaves the server session idle timeout readable', async () => {
  const common = {
    status: 200,
    body: 'ok',
    sessionEvents: ['session', 'close'],
    goaways: true,
    timeouts: 0,
    errors: [],
    timedOut: false
  };
  for (const [name, serverLib, clientLib, timeoutAtClose] of [
    ['node', nodeHttp2, nodeHttp2, NODE_TIMEOUT_AT_CLOSE],
    ['h2lean', h2lean, h2lean, H2LEAN_TIMEOUT_AT_CLOSE],
    ['node-server', nodeHttp2, h2lean, NODE_TIMEOUT_AT_CLOSE],
    ['h2lean-server', h2lean, nodeHttp2, H2LEAN_TIMEOUT_AT_CLOSE]
  ]) {
    const facts = await arm(serverLib, clientLib);
    const expected = {
      timeoutAtOpen: 30000,
      timeoutAtOpenType: 'number',
      timeoutAtClose,
      timeoutAtCloseType: 'number'
    };
    const comparable = { ...facts, goaways: facts.goaways >= 1 };
    assert.deepStrictEqual(comparable, { ...common, ...expected },
      `${name}: the timeout values were read off the running node binary`);
  }
});

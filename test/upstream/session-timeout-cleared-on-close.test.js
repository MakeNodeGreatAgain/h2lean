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
// assertion is re-pinned from a live measurement instead of copied: on v26.12.1
// the graceful close path (`finishSessionClose` -> `emitClose` in
// internal/http2/core.js) does not call `closeSession`'s `setTimeout(0)`, so the
// property still reads 30000 at 'close' — upstream's 0 is stale for this binary.
// h2lean now writes the same plain `timeout` property. Every
// client is destroyed and the server closed in a finally block, all error sinks
// are installed and the one long await is bounded. The generated `date` header
// is not part of the comparison.
//
// Node values pinned (read off the running v26.12.1 binary with scratch probe
// out/probe-session-timeout-cleared.js): status 200, body 'ok', the server session
// emits 'session' then 'close', `session.timeout` reads 30000 both when the
// session is opened and at 'close', the GOAWAY arrives at the server, no 'timeout'
// event fires on either side, and no errors are recorded. h2lean's corresponding
// values are undefined for the timeout property; every other field agrees.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const nodeHttp2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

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
  for (const [name, serverLib, clientLib] of [
    ['node', nodeHttp2, nodeHttp2],
    ['h2lean', h2lean, h2lean],
    ['node-server', nodeHttp2, h2lean],
    ['h2lean-server', h2lean, nodeHttp2]
  ]) {
    const facts = await arm(serverLib, clientLib);
    const expected = {
      timeoutAtOpen: 30000,
      timeoutAtOpenType: 'number',
      timeoutAtClose: 30000,
      timeoutAtCloseType: 'number'
    };
    const comparable = { ...facts, goaways: facts.goaways >= 1 };
    assert.deepStrictEqual(comparable, { ...common, ...expected },
      `${name}: the timeout values were read off the running node binary`);
  }
});

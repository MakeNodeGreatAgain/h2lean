// Port of node's `test/parallel/test-http2-session-unref.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: three clients are created against one server — a plain one,
// one destroyed on 'connect', and one whose socket is a generic `duplexPair()`
// stream supplied through `createConnection`; the server also receives that
// pair's other half through a manual 'connection' emission. Every session calls
// `unref()`, the clients call `unref()` (some after destroy) and the server is
// unref'd from a Countdown. The point is that unref() neither crashes nor leaves
// the process alive.
//
// Adaptations: `common.mustCallAtLeast`, `Countdown` and the `hasCrypto` gate are
// replaced by recorded facts and a bounded promise; `localhost` becomes a
// loopback port; `duplexPair()` is taken from node:stream. The process-liveness
// half cannot be asserted inside one test file without a child process, so the
// port pins the observable half: three server sessions, the unref return values
// and the absence (or presence) of errors. Session unref outcomes are sorted
// before comparison, because which session is created first differs between the
// stacks. A throw from unref() is captured as a string, not allowed to escape the
// transcript. Every client is destroyed and the server closed in a finally block;
// error sinks are installed and no timer is left ref'd. The generated `date`
// header is not part of the comparison.
//
// Node values pinned (read off the running v26.12.1 binary with scratch probe
// out/probe-session-unref.js): three server 'session' events; `session.unref()`
// returns undefined on all three; client `unref()` returns undefined before or
// after destroy, including on a generic Duplex socket; `server.unref()` returns
// the server; no session or client errors. h2lean produced three sessions too,
// but its session and client unref() returned the session itself on ordinary
// sockets and threw TypeError "this._socket.unref is not a function" on the
// generic Duplex socket, with one session 'EPIPE' error — KNOWN DIVERGENCE, stable
// in three of three measured rounds.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const { duplexPair } = require('node:stream');
const nodeHttp2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

function outcome(fn) {
  try {
    const value = fn();
    if (value === undefined) {
      return 'undefined';
    }
    return value && value.constructor ? value.constructor.name : typeof value;
  } catch (err) {
    return `throw:${err.code || err.name}:${err.message}`;
  }
}

async function arm(impl) {
  const facts = {
    sessions: 0,
    sessionUnref: [],
    clientUnref: [],
    serverUnref: null,
    errors: [],
    clientErrors: [],
    timedOut: false
  };
  const srv = impl.createServer();
  srv.on('error', (err) => facts.errors.push(`server:${err.code || err.message}`));
  const [clientSide, serverSide] = duplexPair();
  srv.on('session', (session) => {
    facts.sessions++;
    facts.sessionUnref.push(outcome(() => session.unref()));
    session.on('error', (err) => facts.errors.push(`session:${err.code || err.message}`));
  });
  const port = await listen(srv);
  let c1;
  let c2;
  let c3;
  const timer = setTimeout(() => {
    facts.timedOut = true;
  }, 6000);
  try {
    c1 = impl.connect(`http://127.0.0.1:${port}`);
    c1.on('error', (err) => facts.clientErrors.push(`c1:${err.code || err.message}`));
    facts.clientUnref.push(outcome(() => c1.unref()));

    c2 = impl.connect(`http://127.0.0.1:${port}`);
    c2.on('error', (err) => facts.clientErrors.push(`c2:${err.code || err.message}`));
    await new Promise((resolve) => {
      const guard = setTimeout(resolve, 1500);
      c2.once('connect', () => {
        clearTimeout(guard);
        resolve();
      });
    });
    c2.destroy();
    facts.clientUnref.push(outcome(() => c2.unref()));

    c3 = impl.connect(`http://127.0.0.1:${port}`, {
      createConnection: () => clientSide
    });
    c3.on('error', (err) => facts.clientErrors.push(`c3:${err.code || err.message}`));
    await new Promise((resolve) => {
      const guard = setTimeout(resolve, 1500);
      c3.once('connect', () => {
        clearTimeout(guard);
        resolve();
      });
    });
    c3.destroy();
    facts.clientUnref.push(outcome(() => c3.unref()));

    srv.emit('connection', serverSide);
    facts.serverUnref = outcome(() => srv.unref());
    await new Promise((resolve) => setTimeout(resolve, 80));
    facts.sessionUnref.sort();
    return facts;
  } finally {
    clearTimeout(timer);
    for (const client of [c1, c2, c3]) {
      if (client) {
        client.destroy();
      }
    }
    clientSide.destroy();
    serverSide.destroy();
    for (const session of srv.sessions || []) {
      session.destroy();
    }
    await closeServer(srv);
  }
}

test('upstream: unref() on sessions and clients does not crash', async () => {
  const native = await arm(nodeHttp2);
  assert.deepStrictEqual(native, {
    sessions: 3,
    sessionUnref: ['undefined', 'undefined', 'undefined'],
    clientUnref: ['undefined', 'undefined', 'undefined'],
    serverUnref: 'Http2Server',
    errors: [],
    clientErrors: [],
    timedOut: false
  }, 'the unref values were read off the running node binary');

  // The unref values now match node. A generic Duplex socket still produces a
  // session EPIPE on h2lean (DIVERGENCES.md entry 28); it is not part of the
  // unref contract and stays pinned separately.
  const ours = await arm(h2lean);
  assert.deepStrictEqual(ours, {
    sessions: 3,
    sessionUnref: ['undefined', 'undefined', 'undefined'],
    clientUnref: ['undefined', 'undefined', 'undefined'],
    serverUnref: 'Http2Server',
    errors: ['session:EPIPE'],
    clientErrors: [],
    timedOut: false
  });
});

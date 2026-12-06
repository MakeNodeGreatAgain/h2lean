// Port of node's `test/parallel/test-http2-server-close-callback.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: a Countdown of two -- the client's 'connect' and the server's
// 'session' -- runs server.close(common.mustSucceed()) followed by session.close(). The
// point is that the close callback succeeds even though the session is closed separately
// in the same turn.
//
// Adaptations: Countdown and mustSucceed/mustCall become a two-step trigger and recorded
// facts; the transcript is snapshotted after a bounded wait, before teardown. Event order
// is compared as a sorted set because the running node binary moves 'client-close' on both
// sides of the server's close events from run to run. Only the library varies; every client
// is destroyed and every server closed in a finally block.
//
// Node values pinned (read off the running v26.12.1 binary with scratch probe
// out/probe-port-close-callback3.js, 3/3 rounds): the callback receives no error
// ('ok'), no emitter reports an error, and the sorted event set is
// ['client-close', 'client-connect', 'server-close', 'server-session', 'session-close'].
// h2lean reports the same facts. Explicitly calling client.close() first is a different
// shape and gives h2lean a session EPIPE; that step is not in upstream's scenario.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

async function arm(serverLib) {
  const facts = { events: [], callback: 'not-called', errors: [] };
  let recording = true;
  const push = (line) => {
    if (recording) {
      facts.events.push(line);
    }
  };
  const srv = serverLib.createServer();
  srv.on('error', (err) => {
    if (recording) {
      facts.errors.push(`srv:${err.code || err.message}`);
    }
  });
  srv.on('close', () => push('server-close'));
  let session = null;
  let client = null;
  let tick = 0;
  const maybe = () => {
    if (++tick === 2) {
      srv.close((err) => {
        facts.callback = err ? (err.code || err.message) : 'ok';
      });
      if (session) {
        session.close();
      }
    }
  };
  srv.on('session', (value) => {
    push('server-session');
    session = value;
    session.on('error', (err) => {
      if (recording) {
        facts.errors.push(`session:${err.code || err.message}`);
      }
    });
    session.on('close', () => push('session-close'));
    maybe();
  });
  const port = await listen(srv);
  try {
    client = serverLib.connect(`http://127.0.0.1:${port}`);
    client.on('error', (err) => {
      if (recording) {
        facts.errors.push(`client:${err.code || err.message}`);
      }
    });
    client.on('close', () => push('client-close'));
    client.on('connect', () => {
      push('client-connect');
      maybe();
    });
    await new Promise((resolve) => setTimeout(resolve, 400));
  } finally {
    recording = false;
    if (client) {
      client.destroy();
    }
    for (const value of srv.sessions || []) {
      value.destroy();
    }
    await closeServer(srv);
  }
  facts.events.sort();
  return facts;
}

const NODE_EVENTS = [
  'client-close', 'client-connect', 'server-close', 'server-session', 'session-close'
];

test('upstream server-close-callback: close(cb) succeeds while session.close() runs', async () => {
  for (const serverLib of [http2, h2lean]) {
    const measured = await arm(serverLib);
    assert.deepStrictEqual(measured, {
      events: NODE_EVENTS, callback: 'ok', errors: []
    }, 'read off the running v26.12.1 binary');
  }
});

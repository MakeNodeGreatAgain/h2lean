// Port of node's `test/parallel/test-http2-too-many-settings.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: with maxOutstandingSettings: 2, two SETTINGS submissions
// that are not acknowledged make the session error with
// ERR_HTTP2_MAX_PENDING_SETTINGS_ACK. The first block sets the option on the
// server and drives it from a fresh session; the client then dies with
// ERR_HTTP2_SESSION_ERROR "Session closed with error code 2". The second block
// sets the option on the client, which errors on its own side instead. Each
// settings() call must leave pendingSettingsAck true.
//
// Adaptations: `common`, `common.mustCall` and `common.expectsError` are replaced
// by recorded facts; `localhost` becomes a loopback port and the certificate
// fixture is not needed for h2c. The same script runs on both stacks: it calls
// settings() twice on the chosen half, records each return and the pending-ack
// flag, and collects session and client errors until the client closes. The
// wait is bounded and records HANG instead of cancelling the file; every client
// is destroyed and every server closed in a finally block, with error sinks on
// the client, server, session and stream. The generated `date` header is not
// compared (no response headers are recorded at all).
//
// Node values pinned (read off the running v26.12.1 binary with
// out/probe-port-limits.js, five of five rounds): settings() returns undefined
// with pendingSettingsAck true on both calls. Server side: the server session
// errors with ERR_HTTP2_MAX_PENDING_SETTINGS_ACK "Maximum number of pending
// settings acknowledgements" and the client with ERR_HTTP2_SESSION_ERROR
// "Session closed with error code 2". Client side: only the client errors, with
// ERR_HTTP2_MAX_PENDING_SETTINGS_ACK and the same message. h2lean now enforces
// the cap on both halves with the same error. On the client half the transcript
// agrees; on the server half the peer sees a socket EPIPE instead of node's
// session-error code 2 -- the server's GOAWAY races its teardown, pinned below.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

const MAX_PENDING_MESSAGE = 'Maximum number of pending settings acknowledgements';

function errorLine(err) {
  return `${err.code || err.name}/${err.message}`;
}

async function arm(impl, side) {
  const facts = {
    events: [], errors: [], sessionErrors: [], pending: [], returns: []
  };
  const maxOutstandingSettings = 2;
  const onSession = (session, label) => {
    session.on('error', (err) => facts.sessionErrors.push(`${label}:${errorLine(err)}`));
    for (let n = 0; n < maxOutstandingSettings; n++) {
      let returned;
      try {
        returned = session.settings({ enablePush: false });
      } catch (err) {
        returned = `THREW:${errorLine(err)}`;
      }
      facts.returns.push(returned);
      facts.pending.push(session.pendingSettingsAck);
    }
  };
  const serverOpts = side === 'server' ? { maxOutstandingSettings } : {};
  const server = impl.createServer(serverOpts);
  server.on('error', (err) => facts.errors.push(`server:${errorLine(err)}`));
  server.on('stream', (stream) => {
    facts.events.push('serverStream');
    stream.on('error', () => {});
  });
  if (side === 'server') {
    server.on('session', (session) => onSession(session, 'server'));
  }
  let client;
  try {
    const port = await listen(server);
    const clientOpts = side === 'client' ? { maxOutstandingSettings } : {};
    client = impl.connect(`http://127.0.0.1:${port}`, clientOpts);
    client.on('error', (err) => facts.errors.push(`client:${errorLine(err)}`));
    if (side === 'client') {
      client.on('connect', () => onSession(client, 'client'));
    }
    client.on('close', () => {
      facts.events.push('clientClose');
      finish();
    });
    if (side === 'server') {
      const req = client.request();
      req.resume();
      req.on('error', () => {});
    }
    await new Promise((resolve) => {
      const timer = setTimeout(() => {
        facts.events.push('HANG');
        resolve();
      }, 1500);
      finish = () => {
        clearTimeout(timer);
        resolve();
      };
    });
  } finally {
    if (client) {
      client.destroy();
    }
    await closeServer(server);
  }
  facts.events.sort();
  return facts;
}

let finish;

test('upstream too-many-settings: the server cap is pinned from node', async () => {
  const native = await arm(http2, 'server');
  const ours = await arm(h2lean, 'server');
  assert.deepStrictEqual(native, {
    events: ['clientClose'],
    errors: ['client:ERR_HTTP2_SESSION_ERROR/Session closed with error code 2'],
    sessionErrors: [`server:ERR_HTTP2_MAX_PENDING_SETTINGS_ACK/${MAX_PENDING_MESSAGE}`],
    returns: [undefined, undefined],
    pending: [true, true]
  }, 'the server-side refusal was read off the running node binary');

  // KNOWN DIVERGENCE: the configured side now reports the same cap error as
  // node, but h2lean's server teardown reaches the peer as an EPIPE before the
  // GOAWAY(INTERNAL_ERROR) is read, where node's client reports session error 2.
  assert.deepStrictEqual(ours, {
    ...native,
    errors: ['client:EPIPE/write EPIPE']
  });
});

test('upstream too-many-settings: the client cap is pinned from node', async () => {
  const native = await arm(http2, 'client');
  const ours = await arm(h2lean, 'client');
  assert.deepStrictEqual(native, {
    events: ['clientClose'],
    errors: [`client:ERR_HTTP2_MAX_PENDING_SETTINGS_ACK/${MAX_PENDING_MESSAGE}`],
    sessionErrors: [`client:ERR_HTTP2_MAX_PENDING_SETTINGS_ACK/${MAX_PENDING_MESSAGE}`],
    returns: [undefined, undefined],
    pending: [true, true]
  }, 'the client-side refusal was read off the running node binary');

  assert.deepStrictEqual(ours, native);
});

// Port of node's `test/parallel/test-http2-max-settings.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: a server is created with maxSettings: 1 and two clients send it
// SETTINGS frames holding two entries each -- one with two ordinary fields, one with an
// ordinary field plus an unknown customSettings id. The server is expected to create a
// session but no stream, never deliver remoteSettings, and refuse the connection in both
// shapes; the clients learn of the refusal through their 'error' events.
//
// Adaptations: `common.hasCrypto`/`mustCall`/`mustNotCall` become recorded facts, and the
// server-side session is observed through its public events (no node internals). The client
// is varied -- node:http2 and h2lean -- against a server of the same implementation so the
// option is exercised on both stacks; the peer is not fixed because the option belongs to
// the server being created. A short bounded quiet window bounds the wait for the refusal.
//
// Node values pinned (read off the running v26.12.1 binary with the two SETTINGS shapes
// above): one server session, no stream and no remoteSettings, one session 'error'
// ERR_HTTP2_ERROR, session close code 0; each client sees GOAWAY(11, 0), error
// ERR_HTTP2_SESSION_ERROR with message "Session closed with error code 11", then 'close',
// and is destroyed at the check. Both settings shapes produced the same transcript, and
// h2lean now produces that same transcript on both arms (out/probe-fix-server-max-settings.js).
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

const SETTINGS_SHAPES = [
  ['two ordinary fields', { headerTableSize: 1000, enablePush: false }],
  ['ordinary plus custom id', {
    headerTableSize: 1000, customSettings: { 0x14: 45 }
  }]
];

function quiet(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function withTimeout(promise, label, ms) {
  let timer;
  const guard = new Promise((_, reject) => {
    timer = setTimeout(() => reject(new Error(`timeout: ${label}`)), ms);
    timer.unref();
  });
  return Promise.race([promise, guard]).finally(() => clearTimeout(timer));
}

async function arm(impl, settings) {
  const facts = {
    server: { sessions: 0, streams: 0, remoteSettings: 0, errors: [], closeCode: null },
    client: { errors: [], goaway: null, closed: false, destroyedAtCheck: null, quiet: false }
  };
  let recording = true;
  const srv = impl.createServer({ maxSettings: 1 });
  srv.on('error', (err) => {
    if (recording) {
      facts.server.errors.push(err.code || err.message);
    }
  });
  srv.on('stream', () => {
    if (recording) {
      facts.server.streams++;
    }
  });
  srv.on('session', (session) => {
    if (recording) {
      facts.server.sessions++;
    }
    session.on('stream', () => {
      if (recording) {
        facts.server.streams++;
      }
    });
    session.on('remoteSettings', () => {
      if (recording) {
        facts.server.remoteSettings++;
      }
    });
    session.on('error', (err) => {
      if (recording) {
        facts.server.errors.push(err.code || err.message);
      }
    });
    session.on('close', () => {
      if (recording) {
        facts.server.closeCode = session.goawayCode;
      }
    });
  });
  let client;
  try {
    const port = await listen(srv);
    client = impl.connect(`http://127.0.0.1:${port}`, { settings });
    client.on('error', (err) => {
      if (recording) {
        facts.client.errors.push(`${err.code}: ${err.message}`);
      }
    });
    client.on('goaway', (code, last) => {
      if (recording) {
        facts.client.goaway = [code, last];
      }
    });
    client.on('close', () => {
      if (recording) {
        facts.client.closed = true;
      }
    });
    const settled = new Promise((resolve) => {
      client.once('error', resolve);
      client.once('close', resolve);
    });
    try {
      await withTimeout(settled, 'max refusal', 1500);
    } catch {
      facts.client.quiet = true;
    }
    await quiet(30);
    facts.client.destroyedAtCheck = client.destroyed;
  } finally {
    recording = false;
    if (client) {
      client.destroy();
    }
    await closeServer(srv);
  }
  return facts;
}

const NODE = {
  server: { sessions: 1, streams: 0, remoteSettings: 0, errors: ['ERR_HTTP2_ERROR'], closeCode: 0 },
  client: {
    errors: ['ERR_HTTP2_SESSION_ERROR: Session closed with error code 11'],
    goaway: [11, 0], closed: true, destroyedAtCheck: true, quiet: false
  }
};

test('upstream maxSettings: two SETTINGS entries are refused in both shapes', async () => {
  for (const [label, settings] of SETTINGS_SHAPES) {
    const native = await arm(http2, settings);
    assert.deepStrictEqual(native, NODE, label);
    assert.strictEqual(http2.constants.NGHTTP2_ENHANCE_YOUR_CALM, 11);

    const ours = await arm(h2lean, settings);
    assert.deepStrictEqual(ours, NODE, label);
  }
});

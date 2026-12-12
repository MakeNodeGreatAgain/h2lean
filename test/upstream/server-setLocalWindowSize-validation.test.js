// Http2Session.prototype.setLocalWindowSize is shared by the server and client halves in
// node (internal/http2/core.js:1442-1452): it checks destroyed, runs validateInt32 and
// returns undefined. The client half is pinned in test/upstream/client-setLocalWindowSize.test.js;
// this file pins the server half against the running node binary.
//
// Node values pinned below (read off the running v22.24.0 binary with
// out/probe-slws-validation.js): the eight verdict objects, the undefined return on a valid
// 2**20 setting, and the destroyed-session error. The error wording is stable across the
// versions this repository measures against.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const nodeHttp2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

function withTimeout(promise, ms, label) {
  let timer;
  const deadline = new Promise((_, reject) => {
    timer = setTimeout(() => reject(new Error(`timeout: ${label}`)), ms);
  });
  return Promise.race([promise, deadline]).finally(() => clearTimeout(timer));
}

function verdict(fn) {
  try {
    return { ok: true, returnType: typeof fn() };
  } catch (err) {
    return { name: err.constructor.name, code: err.code || null, message: err.message };
  }
}

const INVALID = [
  ['out-of-range', 2 ** 32],
  ['boolean', true],
  ['function', () => {}],
  ['object', {}],
  ['array', []],
  ['null', null],
  ['negative', -1],
  ['fraction', 1.5]
];

const NODE_INVALID = {
  'out-of-range': {
    name: 'RangeError', code: 'ERR_OUT_OF_RANGE',
    message: 'The value of "windowSize" is out of range. It must be >= 0 && <= 2147483647. Received 4294967296'
  },
  boolean: {
    name: 'TypeError', code: 'ERR_INVALID_ARG_TYPE',
    message: 'The "windowSize" argument must be of type number. Received type boolean (true)'
  },
  function: {
    name: 'TypeError', code: 'ERR_INVALID_ARG_TYPE',
    message: 'The "windowSize" argument must be of type number. Received function '
  },
  object: {
    name: 'TypeError', code: 'ERR_INVALID_ARG_TYPE',
    message: 'The "windowSize" argument must be of type number. Received an instance of Object'
  },
  array: {
    name: 'TypeError', code: 'ERR_INVALID_ARG_TYPE',
    message: 'The "windowSize" argument must be of type number. Received an instance of Array'
  },
  null: {
    name: 'TypeError', code: 'ERR_INVALID_ARG_TYPE',
    message: 'The "windowSize" argument must be of type number. Received null'
  },
  negative: {
    name: 'RangeError', code: 'ERR_OUT_OF_RANGE',
    message: 'The value of "windowSize" is out of range. It must be >= 0 && <= 2147483647. Received -1'
  },
  fraction: {
    name: 'RangeError', code: 'ERR_OUT_OF_RANGE',
    message: 'The value of "windowSize" is out of range. It must be an integer. Received 1.5'
  }
};

const NODE_VALID = { ok: true, returnType: 'undefined' };
const NODE_DESTROYED = {
  name: 'Error', code: 'ERR_HTTP2_INVALID_SESSION', message: 'The session has been destroyed'
};

async function arm(serverLib) {
  const srv = serverLib.createServer();
  srv.on('error', () => {});
  const sessions = [];
  let resolveSession;
  const gotSession = new Promise((resolve) => {
    resolveSession = resolve;
  });
  srv.on('session', (session) => {
    sessions.push(session);
    session.on('error', () => {});
    resolveSession(session);
  });
  const port = await listen(srv);
  const client = nodeHttp2.connect(`http://127.0.0.1:${port}`);
  client.on('error', () => {});
  try {
    const session = await withTimeout(gotSession, 5000, 'server session');
    const facts = { invalid: {}, valid: null, destroyed: null };
    for (const [label, value] of INVALID) {
      facts.invalid[label] = verdict(() => session.setLocalWindowSize(value));
    }
    facts.valid = verdict(() => session.setLocalWindowSize(2 ** 20));
    session.destroy();
    facts.destroyed = verdict(() => session.setLocalWindowSize(2 ** 20));
    return facts;
  } finally {
    client.destroy();
    for (const session of sessions) {
      session.destroy();
    }
    await closeServer(srv);
  }
}

test('upstream: server setLocalWindowSize rejects the same arguments as node', async () => {
  const node = await arm(nodeHttp2);
  assert.deepStrictEqual(node.invalid, NODE_INVALID, 'read off the running node binary');
  assert.deepStrictEqual(node.valid, NODE_VALID, 'read off the running node binary');
  const ours = await arm(h2lean);
  assert.deepStrictEqual(ours.invalid, node.invalid);
  assert.deepStrictEqual(ours.valid, node.valid);
});

test('upstream: server setLocalWindowSize on a destroyed session matches node', async () => {
  const node = await arm(nodeHttp2);
  assert.deepStrictEqual(node.destroyed, NODE_DESTROYED, 'read off the running node binary');
  assert.deepStrictEqual((await arm(h2lean)).destroyed, node.destroyed);
});

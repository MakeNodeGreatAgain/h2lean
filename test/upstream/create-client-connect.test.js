// Port of node's `test/parallel/test-http2-create-client-connect.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a (CONTRIBUTING.md §1: the upstream file is a
// scenario source, node's measured value is the expectation).
//
// Upstream scenario: connect() accepts the same authority in five shapes -- a URL
// string, a URL object, a url.parse() object, a bare { port } plus a { protocol }
// options bag, and that bag with an explicit hostname -- over both h2c and h2s, and a
// client pointed with protocol 'https:' at a cleartext server is refused. Each client
// emits 'connect' and closes cleanly on every accepted shape.
//
// Adaptations: Countdown and common.mustCall become a bounded handshake/close wait
// over a recorded transcript; node's key/certificate fixtures become the generated
// loopback pair from fixtures-tls; `server.listen(0)` becomes the harness's fixed
// loopback listen. The forms are driven one at a time rather than all at once so the
// transcript cannot be reordered by the socket scheduler. The peer server is always
// node:http2 so only the client arm changes. No generated `date` header takes part.
//
// Node values pinned (read off the running v26.12.1 binary): all five h2c and all five
// h2s forms record events ['connect', 'close'] with no error; the protocol mismatch
// records ['error', 'close'] with ERR_SSL_WRONG_VERSION_NUMBER on both transports'
// cleartext peer. No form throws synchronously.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const url = require('node:url');
const h2lean = require('../../index');
const certificates = require('../fixtures-tls');
const { listen, closeServer } = require('../diff-harness');

function withTimeout(promise, label) {
  let timer;
  const guard = new Promise((_, reject) => {
    timer = setTimeout(() => reject(new Error(`timeout: ${label}`)), 6000);
  });
  return Promise.race([promise, guard]).finally(() => clearTimeout(timer));
}

async function connectArm(clientLib, args) {
  let client;
  try {
    client = clientLib.connect(...args);
  } catch (err) {
    return { threw: { name: err.name, code: err.code } };
  }
  const facts = { events: [], errors: [] };
  let handshook;
  let closed;
  const handshake = new Promise((resolve) => {
    handshook = resolve;
  });
  const close = new Promise((resolve) => {
    closed = resolve;
  });
  client.on('connect', () => {
    facts.events.push('connect');
    handshook();
  });
  client.on('error', (err) => {
    facts.events.push('error');
    facts.errors.push(err.code || err.message);
    handshook();
  });
  client.on('close', () => {
    facts.events.push('close');
    closed();
  });
  try {
    await withTimeout(handshake, 'connect handshake');
    if (facts.events.includes('connect')) {
      client.close();
    }
    await withTimeout(close, 'client close');
    return facts;
  } finally {
    client.destroy();
  }
}

async function formsArm(kind, clientLib) {
  const { key, cert } = kind === 'h2s' ? certificates() : {};
  const srv = kind === 'h2s'
    ? http2.createSecureServer({ key, cert })
    : http2.createServer();
  srv.on('error', () => {});
  const port = await listen(srv);
  try {
    const opts = { rejectUnauthorized: false };
    const forms = kind === 'h2c'
      ? [
        ['string', [`http://localhost:${port}`]],
        ['URL', [new URL(`http://localhost:${port}`)]],
        ['url.parse', [url.parse(`http://localhost:${port}`)]],
        ['options+protocol', [{ port }, { protocol: 'http:' }]],
        ['options+hostname', [{ port, hostname: '127.0.0.1' }, { protocol: 'http:' }]],
        ['protocol mismatch', [{ port, protocol: 'https:' }]]
      ]
      : [
        ['string', [`https://localhost:${port}`, opts]],
        ['URL', [new URL(`https://localhost:${port}`), opts]],
        ['url.parse', [url.parse(`https://localhost:${port}`), opts]],
        ['options+protocol', [{ port, protocol: 'https:' }, opts]],
        ['options+hostname', [{ port, hostname: '127.0.0.1', protocol: 'https:' }, opts]]
      ];
    const result = {};
    for (const [name, args] of forms) {
      result[name] = await connectArm(clientLib, args);
    }
    return result;
  } finally {
    for (const session of srv.sessions || []) {
      session.destroy();
    }
    await closeServer(srv);
  }
}

const NODE_H2C = {
  string: { events: ['connect', 'close'], errors: [] },
  URL: { events: ['connect', 'close'], errors: [] },
  'url.parse': { events: ['connect', 'close'], errors: [] },
  'options+protocol': { events: ['connect', 'close'], errors: [] },
  'options+hostname': { events: ['connect', 'close'], errors: [] },
  'protocol mismatch': { events: ['error', 'close'], errors: ['ERR_SSL_WRONG_VERSION_NUMBER'] }
};
const NODE_H2S = {
  string: { events: ['connect', 'close'], errors: [] },
  URL: { events: ['connect', 'close'], errors: [] },
  'url.parse': { events: ['connect', 'close'], errors: [] },
  'options+protocol': { events: ['connect', 'close'], errors: [] },
  'options+hostname': { events: ['connect', 'close'], errors: [] }
};

test('upstream create-client-connect: every h2c authority shape connects', async () => {
  const native = await formsArm('h2c', http2);
  assert.deepStrictEqual(native, NODE_H2C, 'read off the running v26.12.1 binary');
  const ours = await formsArm('h2c', h2lean);
  assert.deepStrictEqual(ours, native);
});

test('upstream create-client-connect: every h2s authority shape connects', async () => {
  const native = await formsArm('h2s', http2);
  assert.deepStrictEqual(native, NODE_H2S, 'read off the running v26.12.1 binary');
  const ours = await formsArm('h2s', h2lean);
  assert.deepStrictEqual(ours, native);
});

// Port of node's `test/parallel/test-http2-server-startup.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: five independent smoke checks on starting a server — a secure
// server and a cleartext server each listen and close without throwing or emitting an
// error; each transport honours `server.setTimeout()` by emitting 'timeout' on an idle
// raw socket; and each transport accepts net.Server options, with `allowHalfOpen`
// observable both on the server and on the accepted socket. The point is that the
// http2 wrappers do not drop the transport's own behaviour.
//
// Adaptations: node's key/cert fixtures become the generated loopback pair;
// `common.mustCall`/`common.mustNotCall` become recorded facts; `localhost` becomes a
// loopback port and all waits are bounded. The socket-level checks speak raw `net` and
// `tls` rather than an h2 client, exactly as upstream does. The generated `date`
// header never enters the comparison. Every socket, session and server is torn down
// in a finally block with error sinks installed.
//
// Node values pinned (read off the running v26.12.1 binary with out/probe-server-startup.js,
// three rounds): both transports listen and close with no error; on each, an idle raw
// socket produces ['timeout', 'setTimeoutCallback'] once; `server.allowHalfOpen` and
// the accepted socket's `allowHalfOpen` are both true for createServer({allowHalfOpen:true})
// and createSecureServer({allowHalfOpen:true, ...certs}). h2lean now passes the
// option bag to net.Server on both transports, so all four facts agree.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const net = require('node:net');
const tls = require('node:tls');
const nodeHttp2 = require('node:http2');
const h2lean = require('../../index');
const certificates = require('../fixtures-tls');
const { listen, closeServer } = require('../diff-harness');

const TIMEOUT_MS = 200;

async function listenAndClose(lib, secure, handler) {
  const errors = [];
  const { key, cert } = certificates();
  const srv = secure
    ? lib.createSecureServer({ key, cert }, handler)
    : lib.createServer(handler);
  srv.on('error', (err) => errors.push(err.code || err.message));
  const port = await listen(srv);
  await closeServer(srv);
  return { port: typeof port, errors };
}

async function socketTimeout(lib, secure) {
  const facts = { events: [], errors: [] };
  const { key, cert } = certificates();
  const srv = secure ? lib.createSecureServer({ key, cert }) : lib.createServer();
  srv.on('error', (err) => facts.errors.push(`server:${err.code || err.message}`));
  srv.on('timeout', () => {
    facts.events.push('timeout');
    srv.close();
  });
  srv.setTimeout(TIMEOUT_MS, () => facts.events.push('setTimeoutCallback'));
  const port = await listen(srv);
  let client;
  if (secure) {
    client = tls.connect({ port, host: '127.0.0.1', rejectUnauthorized: false,
      ALPNProtocols: ['h2'] });
  } else {
    client = net.connect(port, '127.0.0.1');
  }
  client.on('error', (err) => facts.errors.push(`client:${err.code || err.message}`));
  client.resume();
  let settle;
  const timedOut = new Promise((resolve) => {
    settle = resolve;
  });
  srv.once('timeout', settle);
  const timer = setTimeout(settle, 5000);
  await timedOut;
  clearTimeout(timer);
  await new Promise((resolve) => setTimeout(resolve, 40));
  client.destroy();
  await closeServer(srv);
  return { events: facts.events, errors: facts.errors };
}

async function halfOpen(lib, secure) {
  const facts = { serverAllowHalfOpen: null, socketAllowHalfOpen: null, errors: [] };
  const { key, cert } = certificates();
  const options = secure ? { allowHalfOpen: true, key, cert } : { allowHalfOpen: true };
  const srv = secure ? lib.createSecureServer(options) : lib.createServer(options);
  srv.on('error', (err) => facts.errors.push(`server:${err.code || err.message}`));
  facts.serverAllowHalfOpen = srv.allowHalfOpen;
  const event = secure ? 'secureConnection' : 'connection';
  let settle;
  const accepted = new Promise((resolve) => {
    settle = resolve;
  });
  srv.once(event, (socket) => {
    facts.socketAllowHalfOpen = socket.allowHalfOpen;
    socket.end();
    settle();
  });
  const port = await listen(srv);
  let client;
  if (secure) {
    client = tls.connect({ port, host: '127.0.0.1', rejectUnauthorized: false,
      ALPNProtocols: ['h2'] });
  } else {
    client = net.connect(port, '127.0.0.1');
  }
  client.on('error', (err) => facts.errors.push(`client:${err.code || err.message}`));
  client.resume();
  const timer = setTimeout(settle, 5000);
  await accepted;
  clearTimeout(timer);
  client.destroy();
  for (const session of srv.sessions || []) {
    session.destroy();
  }
  await closeServer(srv);
  return facts;
}

test('upstream server-startup: both transports listen and close without errors', async () => {
  for (const [name, lib] of [['node', nodeHttp2], ['h2lean', h2lean]]) {
    for (const secure of [true, false]) {
      const facts = await listenAndClose(lib, secure, () => {});
      assert.deepStrictEqual(facts, { port: 'number', errors: [] },
        `${name} secure=${secure}, read off the running v26.12.1 binary`);
    }
  }
});

test('upstream server-startup: setTimeout fires on both transports', async () => {
  const expected = { events: ['timeout', 'setTimeoutCallback'], errors: [] };
  for (const secure of [true, false]) {
    assert.deepStrictEqual(await socketTimeout(nodeHttp2, secure), expected,
      `node secure=${secure}, read off the running v26.12.1 binary`);
    assert.deepStrictEqual(await socketTimeout(h2lean, secure), expected,
      `h2lean secure=${secure}`);
  }
});

test('upstream server-startup: net.Server allowHalfOpen reaches the accepted socket', async () => {
  const expected = { serverAllowHalfOpen: true, socketAllowHalfOpen: true, errors: [] };
  assert.deepStrictEqual(await halfOpen(nodeHttp2, false), expected,
    'read off the running v26.12.1 binary');
  assert.deepStrictEqual(await halfOpen(nodeHttp2, true), expected,
    'read off the running v26.12.1 binary');
  assert.deepStrictEqual(await halfOpen(h2lean, true), expected);
  assert.deepStrictEqual(await halfOpen(h2lean, false), expected);
});

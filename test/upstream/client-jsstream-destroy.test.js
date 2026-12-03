// Port of node's `test/parallel/test-http2-client-jsstream-destroy.js` at nodejs/node SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: a secure server, a raw tls.connect() socket wrapped in a
// JS Duplex handed to connect() through createConnection, and the server
// destroying that raw socket from its 'request' handler. The client request
// must close cleanly; upstream ends the test from that 'close'.
//
// Adaptations: fixtures-tls replaces node's fixtures/*.pem, mustCall becomes
// recorded facts plus a bounded close promise, and the single node-only round
// trip runs over all four server/client pairs. The raw socket and every session
// are destroyed in finally so a late error cannot fail the file.
//
// Node values pinned (read off the running v26.12.1 binary): one server request,
// client request events ['end', 'close'], no request or client error, and one
// session 'close'. All four server/client pairs produced the same facts in the
// same session.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const nodeHttp2 = require('node:http2');
const tls = require('node:tls');
const { Duplex } = require('node:stream');
const h2lean = require('../../index');
const certificates = require('../fixtures-tls');
const { listen, closeServer } = require('../diff-harness');

class JSSocket extends Duplex {
  constructor(socket) {
    super({ emitClose: true });
    socket.on('close', () => this.destroy());
    socket.on('data', (data) => this.push(data));
    this.socket = socket;
  }

  _write(data, encoding, callback) {
    this.socket.write(data, encoding, callback);
  }

  _read() {
  }

  _final(callback) {
    callback();
  }
}

function withTimeout(promise, ms, label) {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error(`timeout: ${label}`)), ms);
    timer.unref();
    promise.then(resolve, reject);
  });
}

async function jsStreamDestroyArm(serverLib, clientLib) {
  const cert = certificates();
  const srv = serverLib.createSecureServer({ key: cert.key, cert: cert.cert });
  const facts = {
    serverRequests: 0,
    reqEvents: [],
    reqErrors: [],
    sessionEvents: [],
    clientErrors: []
  };
  let raw;
  let client;
  let resolveClose;
  const closed = new Promise((resolve) => {
    resolveClose = resolve;
  });
  srv.on('error', () => {});
  srv.on('request', () => {
    facts.serverRequests++;
    raw.destroy();
  });
  const port = await listen(srv);
  try {
    raw = tls.connect({
      rejectUnauthorized: false,
      host: 'localhost',
      port,
      ALPNProtocols: ['h2']
    }, () => {
      const proxy = new JSSocket(raw);
      client = clientLib.connect(`https://localhost:${port}`, {
        createConnection: () => proxy
      });
      client.on('error', (err) => facts.clientErrors.push(err.code));
      client.on('close', () => facts.sessionEvents.push('close'));
      const req = client.request();
      req.on('error', (err) => {
        facts.reqEvents.push('error');
        facts.reqErrors.push(err.code);
      });
      for (const name of ['response', 'aborted', 'end', 'close']) {
        req.on(name, () => {
          facts.reqEvents.push(name);
          if (name === 'close') {
            resolveClose();
          }
        });
      }
      req.resume();
      req.end();
    });
    raw.on('error', () => {});
    await withTimeout(closed, 6000, 'jsstream request close');
    await new Promise((resolve) => setTimeout(resolve, 20));
  } finally {
    if (client) {
      client.destroy();
    }
    if (raw) {
      raw.destroy();
    }
    for (const session of srv.sessions || []) {
      session.destroy();
    }
    await closeServer(srv);
  }
  return facts;
}

const nodeFacts = {
  serverRequests: 1,
  reqEvents: ['end', 'close'],
  reqErrors: [],
  sessionEvents: ['close'],
  clientErrors: []
};

test('upstream: a JS socket proxy survives the peer tearing it down', async () => {
  const measured = await jsStreamDestroyArm(nodeHttp2, nodeHttp2);
  assert.deepStrictEqual(measured, nodeFacts, 'read off the running v26.12.1 binary');
  for (const [serverLib, clientLib] of [
    [h2lean, nodeHttp2], [nodeHttp2, h2lean], [h2lean, h2lean]
  ]) {
    const ours = await jsStreamDestroyArm(serverLib, clientLib);
    assert.deepStrictEqual(ours, nodeFacts,
      `client=${clientLib === h2lean ? 'h2lean' : 'node'} server=${serverLib === h2lean ? 'h2lean' : 'node'}`);
  }
});

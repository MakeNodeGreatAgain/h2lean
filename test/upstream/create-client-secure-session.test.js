// Port of node's `test/parallel/test-http2-create-client-secure-session.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a (CONTRIBUTING.md §1: the upstream file is a
// scenario source, node's measured value is the expectation).
//
// Upstream scenario: a TLS session connects with a CA installed through
// secureContext, the client and the server both report encrypted / 'h2', both keep a
// one-entry originSet keyed by servername, the server-side stream sees an authority
// beginning with that servername, and the response JSON carries the negotiated
// servername and ALPN. The same is repeated with a custom servername and with an empty
// one, where node falls back to 'localhost'.
//
// Adaptations: the internal kSocket import is replaced with the public
// session.socket proxy, and `--expose-internals`, node's static key fixtures and
// common.mustCall are irrelevant or become recorded facts; the certificate pair comes
// from fixtures-tls and rejectUnauthorized:false stands in for the pinned CA because
// the generated certificate is not signed by any bundled fixture root. The peer server
// is always node:http2 so only the client arm changes. Ports are read from the live
// server / socket instead of being pinned, and only the presence of the generated
// `date` header is recorded, never its value. Client and sessions are destroyed and
// the server closed in a finally block.
//
// Node values pinned (read off the running v26.12.1 binary, per variant): one
// 'secureConnect' listener at creation; encrypted true and alpnProtocol 'h2' on both
// ends; a one-entry Array originSet of `https://<servername>:<port>` on the client and
// `https://<socket.servername>:<socket.remotePort>` on the server; response 200 with
// content-type application/json and a date header; body {"servername":"<name>",
// "alpnProtocol":"h2"}. With servername 'alternate' the authority is
// "alternate:<port>"; with no option or '' it is "localhost:<port>".
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const tls = require('node:tls');
const http2 = require('node:http2');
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

async function secureArm(clientLib, servernameOption) {
  const { key, cert } = certificates();
  const facts = {
    secureConnectListeners: null, client: null, server: null,
    authority: null, response: null, body: null, errors: []
  };
  const srv = http2.createSecureServer({ key, cert });
  srv.on('error', (err) => facts.errors.push(`server:${err.code || err.message}`));
  srv.on('stream', (stream, headers) => {
    const socket = stream.session.socket;
    const originSet = stream.session.originSet;
    facts.server = {
      encrypted: stream.session.encrypted,
      alpnProtocol: stream.session.alpnProtocol,
      originIsArray: Array.isArray(originSet),
      originMatchesSocket: Array.isArray(originSet)
        && originSet.length === 1
        && originSet[0] === `https://${socket.servername}:${socket.remotePort}`,
      servername: socket.servername
    };
    facts.authority = headers[':authority'];
    stream.respond({ 'content-type': 'application/json' });
    stream.end(JSON.stringify({
      servername: socket.servername,
      alpnProtocol: socket.alpnProtocol
    }));
  });
  const port = await listen(srv);
  const expectedName = servernameOption || 'localhost';
  const opts = {
    rejectUnauthorized: false,
    secureContext: tls.createSecureContext({ ca: cert })
  };
  if (servernameOption !== null) {
    opts.servername = servernameOption;
  }
  let client;
  try {
    client = clientLib.connect(`https://localhost:${port}`, opts);
    facts.secureConnectListeners = client.socket.listenerCount('secureConnect');
    client.on('error', (err) => facts.errors.push(`client:${err.code || err.message}`));
    client.on('connect', () => {
      const originSet = client.originSet;
      facts.client = {
        encrypted: client.encrypted,
        alpnProtocol: client.alpnProtocol,
        originIsArray: Array.isArray(originSet),
        originLength: Array.isArray(originSet) ? originSet.length : null,
        originIsExpected: Array.isArray(originSet)
          && originSet[0] === `https://${expectedName}:${port}`
      };
    });
    const req = client.request();
    req.on('response', (headers) => {
      facts.response = {
        status: headers[':status'],
        contentType: headers['content-type'],
        hasDate: Boolean(headers.date)
      };
    });
    req.on('error', (err) => facts.errors.push(`req:${err.code || err.message}`));
    let data = '';
    req.setEncoding('utf8');
    req.on('data', (chunk) => {
      data += chunk;
    });
    await withTimeout(new Promise((resolve) => {
      req.on('end', resolve);
      req.on('close', resolve);
      client.on('error', resolve);
    }), 'secure response end');
    facts.body = data;
    return facts;
  } finally {
    if (client) {
      client.destroy();
    }
    for (const session of srv.sessions || []) {
      session.destroy();
    }
    await closeServer(srv);
  }
}

const SERVER = {
  encrypted: true,
  alpnProtocol: 'h2',
  originIsArray: true,
  originMatchesSocket: true,
  servername: 'localhost'
};
const CLIENT = {
  encrypted: true,
  alpnProtocol: 'h2',
  originIsArray: true,
  originLength: 1,
  originIsExpected: true
};
const RESPONSE = { status: 200, contentType: 'application/json', hasDate: true };

function withoutAuthority(facts) {
  return {
    secureConnectListeners: facts.secureConnectListeners,
    client: facts.client,
    server: facts.server,
    response: facts.response,
    body: facts.body,
    errors: facts.errors
  };
}

test('upstream create-client-secure-session: default and empty servername agree', async () => {
  for (const option of [null, '']) {
    const native = await secureArm(http2, option);
    const expected = {
      secureConnectListeners: 1,
      client: CLIENT,
      server: SERVER,
      response: RESPONSE,
      body: '{"servername":"localhost","alpnProtocol":"h2"}',
      errors: []
    };
    assert.deepStrictEqual(withoutAuthority(native), expected,
      'read off the running v26.12.1 binary');
    assert.strictEqual(native.authority.startsWith('localhost:'), true);
    const ours = await secureArm(h2lean, option);
    assert.deepStrictEqual(withoutAuthority(ours), withoutAuthority(native));
    assert.strictEqual(ours.authority.startsWith('localhost:'), true);
  }
});

test('upstream create-client-secure-session: custom servername agrees on :authority', async () => {
  const native = await secureArm(http2, 'alternate');
  assert.deepStrictEqual(withoutAuthority(native), {
    secureConnectListeners: 1,
    client: CLIENT,
    server: { ...SERVER, servername: 'alternate' },
    response: RESPONSE,
    body: '{"servername":"alternate","alpnProtocol":"h2"}',
    errors: []
  }, 'read off the running v26.12.1 binary');
  assert.strictEqual(native.authority.startsWith('alternate:'), true);
  const ours = await secureArm(h2lean, 'alternate');
  assert.deepStrictEqual(withoutAuthority(ours), withoutAuthority(native));
  assert.strictEqual(ours.authority.startsWith('alternate:'), true,
    'read off the running v26.12.1 binary');
});

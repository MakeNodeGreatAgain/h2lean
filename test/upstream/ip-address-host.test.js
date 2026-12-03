// Port of node's `test/parallel/test-http2-ip-address-host.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: a secure server sees two connections to numeric-IP hosts, 127.0.0.1 and
// [::1] where IPv6 is available. Each handler asserts that session.servername is undefined,
// responds with the session's servername and originSet as JSON, and the client asserts that
// its own session.originSet begins with the exact URL it connected to. The point is that an
// IP literal host is not turned into a TLS servername and that the client's default origin
// set is seeded from the URL.
//
// Adaptations: node's key fixtures become the repository's generated certificate pair, the
// hasCrypto/hasIPv6 gates become a live bind probe on ::1, and common.mustCall becomes recorded
// facts. The listening port is replaced by PORT in every recorded URL so two arms on different
// ports can be compared. Each client is destroyed on end and the server closed in a finally
// block, with a bounded wait per request; no generated `date` header takes part.
//
// Node values pinned (read off the running v26.12.1 binary): session.servername is undefined
// on every server stream, the client's session.originSet is [url] for both the IPv4 and the
// IPv6 URL, and the echoed body carries no servername property and a one-element originSet.
// The server-side originSet is seeded from the socket's remote address and port, so only its
// shape is pinned, not its address text.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const net = require('node:net');
const http2 = require('node:http2');
const h2lean = require('../../index');
const certificates = require('../fixtures-tls');
const { closeServer } = require('../diff-harness');

async function hasIPv6Loopback() {
  return await new Promise((resolve) => {
    const srv = net.createServer();
    srv.once('error', () => resolve(false));
    srv.listen(0, '::1', () => {
      srv.close(() => resolve(true));
    });
  });
}

async function oneRequest(lib, url) {
  return await new Promise((resolve) => {
    const client = lib.connect(url, { rejectUnauthorized: false });
    client.on('error', (err) => resolve({ error: err.code || err.message }));
    const req = client.request();
    req.on('error', (err) => resolve({ error: err.code || err.message }));
    req.setEncoding('utf8');
    let raw = '';
    req.on('data', (chunk) => {
      raw += chunk;
    });
    const timer = setTimeout(() => {
      client.destroy();
      resolve({ error: 'timeout' });
    }, 5000);
    timer.unref();
    req.on('end', () => {
      clearTimeout(timer);
      resolve({ originSet: client.originSet && [...client.originSet], body: raw });
      client.destroy();
    });
  });
}

function normaliseUrl(url) {
  return url.replace(/:\d+$/, ':PORT');
}

function normaliseBody(raw) {
  const parsed = JSON.parse(raw);
  return {
    hasServername: Object.hasOwn(parsed, 'servername'),
    servername: parsed.servername === undefined ? 'undefined' : parsed.servername,
    originSetLength: parsed.originSet.length,
    originSetIsString: typeof parsed.originSet[0] === 'string'
  };
}

async function arm(serverLib, certs, hosts) {
  const facts = { streams: [], clients: [], errors: [] };
  const srv = serverLib.createSecureServer({ key: certs.key, cert: certs.cert });
  srv.on('stream', (stream) => {
    facts.streams.push({
      servername: stream.session.servername === undefined
        ? 'undefined' : stream.session.servername,
      originSetLength: stream.session.originSet ? stream.session.originSet.length : 0,
      originSetIsString: Boolean(stream.session.originSet &&
        typeof stream.session.originSet[0] === 'string')
    });
    stream.respond({ 'content-type': 'application/json' });
    stream.end(JSON.stringify({
      servername: stream.session.servername,
      originSet: stream.session.originSet
    }));
  });
  srv.on('error', (err) => facts.errors.push(err.code || err.message));
  await new Promise((resolve) => srv.listen(0, resolve));
  const port = srv.address().port;
  try {
    for (const host of hosts) {
      const url = `https://${host.includes(':') ? `[${host}]` : host}:${port}`;
      const result = await oneRequest(serverLib, url);
      facts.clients.push({
        url: normaliseUrl(url),
        originSet: result.originSet && result.originSet.map(normaliseUrl),
        body: result.body && normaliseBody(result.body),
        error: result.error || null
      });
    }
    return facts;
  } finally {
    await closeServer(srv);
  }
}

test('upstream ip-address-host: numeric hosts have no servername and seed originSet', async () => {
  const certs = certificates();
  const ipv6 = await hasIPv6Loopback();
  const hosts = ipv6 ? ['127.0.0.1', '::1'] : ['127.0.0.1'];
  const node = await arm(http2, certs, hosts);
  const ours = await arm(h2lean, certs, hosts);
  assert.deepStrictEqual(ours, node);
  assert.deepStrictEqual(node.errors, []);
  assert.strictEqual(node.streams.length, hosts.length);
  for (const stream of node.streams) {
    assert.deepStrictEqual(stream, {
      servername: 'undefined', originSetLength: 1, originSetIsString: true
    }, 'read off the running v26.12.1 binary');
  }
  assert.deepStrictEqual(node.clients.map((client) => ({
    url: client.url, originSet: client.originSet, error: client.error
  })), hosts.map((host) => {
    const url = `https://${host.includes(':') ? `[${host}]` : host}:PORT`;
    return { url, originSet: [url], error: null };
  }), 'read off the running v26.12.1 binary');
  for (const client of node.clients) {
    assert.deepStrictEqual(client.body, {
      hasServername: false, servername: 'undefined',
      originSetLength: 1, originSetIsString: true
    });
  }
});

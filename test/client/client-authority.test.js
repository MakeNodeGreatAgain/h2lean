// Default :authority for an IPv6 literal. RFC 9113 8.3.1 requires the authority
// component of the target URI, and RFC 3986 3.2 brackets an IP-literal host.
// The paired probe below pins node v26.15.0's measured unbracketed "::1:<port>"
// next to h2lean's RFC-compliant "[::1]:<port>": the arms are intentionally not
// equal here, so this is a node:test assertion, not a diff-harness equality.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

function request(impl, host, port) {
  return new Promise((resolve, reject) => {
    const client = impl.connect(`http://${host}:${port}`);
    client.on('error', (err) => {
      client.destroy();
      reject(err);
    });
    const req = client.request({ ':method': 'GET', ':path': '/' });
    req.on('response', () => {});
    req.on('data', () => {});
    req.on('error', (err) => {
      client.destroy();
      reject(err);
    });
    req.on('end', () => {
      client.destroy();
      resolve();
    });
    req.end();
  });
}

async function captureBoth(host, listenFn) {
  const seen = [];
  const srv = http2.createServer();
  srv.on('stream', (stream, headers) => {
    seen.push(headers[':authority']);
    stream.respond({ ':status': 200 });
    stream.end('ok');
  });
  srv.on('error', () => {});
  const port = await listenFn(srv);
  try {
    await request(http2, host, port);
    await request(h2lean, host, port);
    assert.strictEqual(seen.length, 2, 'the two arms did not send one request each');
    return { seen, port };
  } finally {
    await closeServer(srv);
  }
}

test('IPv6 literal default :authority is bracketed per RFC 9113 8.3.1', async (t) => {
  const host = '[::1]';
  let result;
  try {
    result = await captureBoth(host, (srv) => new Promise((resolve, reject) => {
      srv.listen(0, '::1', () => resolve(srv.address().port));
      srv.once('error', reject);
    }));
  } catch (err) {
    if (err.code === 'EADDRNOTAVAIL' || err.code === 'EAFNOSUPPORT') {
      t.skip(`IPv6 loopback unavailable: ${err.code}`);
      return;
    }
    throw err;
  }
  // node sends the unbracketed form (measured); h2lean sends the URI authority.
  assert.deepStrictEqual(result.seen,
    [`::1:${result.port}`, `[::1]:${result.port}`]);
});

test('IPv4 default :authority stays unbracketed', async () => {
  const { seen, port } = await captureBoth('127.0.0.1', listen);
  assert.deepStrictEqual(seen, [`127.0.0.1:${port}`, `127.0.0.1:${port}`]);
});

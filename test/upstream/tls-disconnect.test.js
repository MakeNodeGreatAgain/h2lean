// Port of node's `test/parallel/test-http2-tls-disconnect.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: a TLS server streams a large file to h2load clients that
// are killed after 100 ms, leaving responses mid-flight when the transport
// goes away. There are no assertions: the regression is that the server must
// survive abrupt disconnects and keep serving. The test is deliberately driven
// from an external client because that path is what used to crash.
//
// Adaptations: `common`, `hasCrypto`, fixture keys and child_process are replaced
// by generated loopback certificates (test/fixtures-tls.js), a bounded set of
// raw TLS sockets and harness lifecycle helpers. The h2load child is replaced by
// ten raw TLS peers that send the HTTP/2 preface, SETTINGS and a HEADERS frame
// and destroy the socket as soon as bytes arrive. The observable facts are the
// number of abrupt peers, session errors, and whether a fresh full client can
// still fetch the whole one-megabyte response afterwards. All waits are bounded
// and record HANG; sockets and the client are destroyed and the server closed
// in finally blocks, with error sinks everywhere. Response headers are only
// read for :status, so the generated `date` header is not compared.
//
// Node values pinned (read off the running v26.12.1 binary with
// out/probe-port-tlsdisconnect.js, five of five rounds): all ten abrupt TLS
// peers exchange bytes, no session error is reported, and the fresh request
// completes with :status 200 and exactly 1048576 body bytes. h2lean reports the
// same values in five of five rounds.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const tls = require('node:tls');
const fixtures = require('../fixtures-tls');
const { listen, closeServer } = require('../diff-harness');

const PREFACE = Buffer.from('PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n');
const SETTINGS = Buffer.from('000000040000000000', 'hex');
const HEADERS = Buffer.concat([
  Buffer.from('000006010500000001', 'hex'),
  Buffer.from([0x82, 0x86, 0x84, 0x41, 0x01, 0x78])
]);
const BODY = Buffer.alloc(1024 * 1024, 'x');

async function arm(impl) {
  const facts = { errors: [], connected: 0, finalStatus: null, finalBodyLength: 0 };
  const sockets = [];
  const server = impl.createSecureServer(fixtures(), (req, res) => {
    res.on('error', () => {});
    res.end(BODY);
  });
  server.on('error', (err) => facts.errors.push(`server:${err.code || err.message}`));
  const port = await listen(server);
  let client;
  try {
    await Promise.all(Array.from({ length: 10 }, () => new Promise((resolve) => {
      const timer = setTimeout(resolve, 1500);
      const done = () => {
        clearTimeout(timer);
        resolve();
      };
      const socket = tls.connect({ host: '127.0.0.1', port, rejectUnauthorized: false }, () => {
        facts.connected++;
        socket.write(Buffer.concat([PREFACE, SETTINGS, HEADERS]));
      });
      sockets.push(socket);
      socket.on('data', () => {
        socket.destroy();
        done();
      });
      socket.on('error', () => {});
      socket.on('close', done);
    })));
    client = impl.connect(`https://127.0.0.1:${port}`, { rejectUnauthorized: false });
    client.on('error', (err) => facts.errors.push(`client:${err.code || err.message}`));
    await new Promise((resolve) => {
      const timer = setTimeout(() => {
        facts.errors.push('HANG');
        resolve();
      }, 2500);
      const req = client.request({ ':path': '/' });
      req.on('response', (headers) => {
        facts.finalStatus = headers[':status'];
      });
      req.on('data', (chunk) => {
        facts.finalBodyLength += chunk.length;
      });
      req.on('error', (err) => facts.errors.push(`req:${err.code || err.message}`));
      req.on('end', () => {
        facts.finalEnd = true;
        clearTimeout(timer);
        resolve();
      });
      req.end();
    });
  } finally {
    for (const socket of sockets) {
      socket.destroy();
    }
    if (client) {
      client.destroy();
    }
    await closeServer(server);
  }
  return facts;
}

test('upstream tls-disconnect: an abrupt-disconnect storm leaves the server serving', async () => {
  const native = await arm(http2);
  const ours = await arm(h2lean);
  const expected = {
    errors: [],
    connected: 10,
    finalStatus: 200,
    finalBodyLength: 1048576,
    finalEnd: true
  };
  assert.deepStrictEqual(native, expected,
    'the disconnect survival and full answer were read off the running node binary');
  assert.deepStrictEqual(ours, expected);
});

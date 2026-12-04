// Port of node's `test/parallel/test-http2-onping.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: a server session sends an 8-byte PING from its 'session'
// event and listens for a PING from the client; the client listens for the
// server's PING and sends one of its own from 'connect', both callbacks check
// the echoed payload. A request is opened so the session has a stream, and the
// stream's 'close' ends both sides. The scenario pins PING delivery in both
// directions and the payload seen by each 'ping' listener and each callback.
//
// Adaptations: `common.hasCrypto`, `common.mustCall` and the assertion inside
// each callback become recorded facts; the request's end/close is awaited behind
// a bounded guard that resolves once every listener and callback has fired,
// instead of a countdown that closes the server from inside 'close'. Both arms
// use an h2c server and client with loopback addresses from listen(). Every
// client is destroyed and every server closed in a finally block and all errors
// are recorded, so no late 'error' event can escape the test body. The generated
// `date` header is not part of the comparison.
//
// Node values pinned (read off the running v26.12.1 binary with scratch probe
// out/probe-api-onping.js): both 'ping' listeners and both ping callbacks see
// the payload 0102030405060708; each callback receives err null, a number
// duration and the same eight bytes; ping() returns true on both sides; the
// response is status 200 with body "ok" and exactly one stream close. No error
// events were observed; the order of the two PING directions is a race and is
// deliberately not pinned.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

const CHECK = Buffer.from([1, 2, 3, 4, 5, 6, 7, 8]);

function callbackFact(err, duration, ret) {
  return [err === null || err === undefined ? null : err.code || err.message,
    typeof duration, Buffer.from(ret).toString('hex')];
}

async function arm(impl) {
  const facts = {
    serverPayloads: [], clientPayloads: [], serverCallbacks: [], clientCallbacks: [],
    streamCloses: 0, errors: []
  };
  const srv = impl.createServer();
  srv.on('error', (err) => facts.errors.push(`server:${err.code || err.message}`));
  srv.on('stream', (stream) => {
    stream.respond();
    stream.end('ok');
  });
  srv.on('session', (session) => {
    session.on('error', (err) => facts.errors.push(`session:${err.code || err.message}`));
    session.on('ping', (payload) => facts.serverPayloads.push(Buffer.from(payload).toString('hex')));
    facts.serverPingReturned = session.ping(CHECK, (err, duration, ret) => {
      facts.serverCallbacks.push(callbackFact(err, duration, ret));
    });
  });
  let client;
  try {
    const port = await listen(srv);
    client = impl.connect(`http://127.0.0.1:${port}`);
    client.on('error', (err) => facts.errors.push(`client:${err.code || err.message}`));
    await new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error('timeout: ping listeners')), 6000);
      const poll = setInterval(() => {
        if (facts.serverPayloads.length && facts.clientPayloads.length &&
            facts.serverCallbacks.length && facts.clientCallbacks.length && facts.response) {
          clearInterval(poll);
          clearTimeout(timer);
          resolve();
        }
      }, 10);
      poll.unref();
      client.on('ping', (payload) => {
        facts.clientPayloads.push(Buffer.from(payload).toString('hex'));
      });
      client.on('connect', () => {
        facts.clientPingReturned = client.ping(CHECK, (err, duration, ret) => {
          facts.clientCallbacks.push(callbackFact(err, duration, ret));
        });
      });
      const req = client.request();
      req.on('response', (headers) => {
        facts.response = { status: headers[':status'] };
      });
      req.setEncoding('latin1');
      let body = '';
      req.on('data', (chunk) => {
        body += chunk;
      });
      req.on('end', () => {
        facts.response.body = body;
      });
      req.on('error', reject);
      req.on('close', () => {
        facts.streamCloses++;
      });
    });
  } finally {
    if (client) {
      client.destroy();
    }
    await closeServer(srv);
  }
  return facts;
}

test('upstream onping: an 8-byte ping is echoed in both directions', async () => {
  const native = await arm(http2);
  const ours = await arm(h2lean);
  const expected = {
    serverPayloads: ['0102030405060708'],
    clientPayloads: ['0102030405060708'],
    serverCallbacks: [[null, 'number', '0102030405060708']],
    clientCallbacks: [[null, 'number', '0102030405060708']],
    serverPingReturned: true,
    clientPingReturned: true,
    response: { status: 200, body: 'ok' },
    streamCloses: 1,
    errors: []
  };
  assert.deepStrictEqual(native, expected,
    'the ping payloads, callbacks and response were read off the running node binary');
  assert.deepStrictEqual(ours, native);
});

// Port of node's `test/parallel/test-http2-client-http1-server.js` at nodejs/node SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream's scenario: an HTTP/1 server whose clientError handler recognises the
// HTTP/2 preface (HPE_PAUSED_H2_UPGRADE at byte 24), answers 400 and destroys the
// socket before the client can send a SETTINGS frame. The client's request and
// session both report ERR_HTTP2_ERROR / Protocol error and close, and the HTTP/1
// server never sees a request.
//
// Adaptations: the internal NghttpError constructor from --expose-internals is
// not available here, so the public code, name and message are recorded instead;
// common.hasCrypto/mustCall/mustNotCall/expectsError become recorded facts and a
// bounded close promise. Both clients are driven against the same node:http
// server (the server is the fixed half of this scenario).
//
// Node values pinned (read off the running v26.12.1 binary): clientError code
// HPE_PAUSED_H2_UPGRADE, bytesParsed 24, message 'Parse Error: Pause on PRI/Upgrade';
// events in order req error, req close, client error, client close; both errors
// ERR_HTTP2_ERROR / Error / 'Protocol error'; no HTTP/1 request.
//
// h2lean reports the same code, name, message and event order on v26.12.1. Only
// the wire differs (a second GOAWAY on h2lean's destroy path), which is outside
// this scenario; DIVERGENCES.md §2 records why that half stays as it is.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http = require('node:http');
const nodeHttp2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

function withTimeout(promise, ms, label) {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error(`timeout: ${label}`)), ms);
    timer.unref();
    promise.then(resolve, reject);
  });
}

async function http1ServerArm(clientLib) {
  const facts = { requests: 0, clientError: null, events: [] };
  const srv = http.createServer(() => {
    facts.requests++;
  });
  srv.on('clientError', (err, socket) => {
    facts.clientError = { code: err.code, bytesParsed: err.bytesParsed, message: err.message };
    socket.write('HTTP/1.1 400 No H2 support\r\n\r\n');
    socket.destroy();
  });
  const port = await listen(srv);
  const client = clientLib.connect(`http://127.0.0.1:${port}`);
  try {
    client.on('error', (err) => {
      facts.events.push(`client:error:${err.code}:${err.name}:${err.message}`);
    });
    client.on('close', () => {
      facts.events.push('client:close');
    });
    const req = client.request();
    req.on('error', (err) => {
      facts.events.push(`req:error:${err.code}:${err.name}:${err.message}`);
    });
    req.on('close', () => {
      facts.events.push('req:close');
    });
    await withTimeout(new Promise((resolve) => client.once('close', resolve)),
      6000, 'http1 server client close');
  } finally {
    client.destroy();
    await closeServer(srv);
  }
  return facts;
}

const CLIENT_ERROR = { code: 'HPE_PAUSED_H2_UPGRADE', bytesParsed: 24,
  message: 'Parse Error: Pause on PRI/Upgrade' };

test('upstream: an HTTP/2 client against an HTTP/1 server fails with Protocol error', async () => {
  const expected = {
    requests: 0,
    clientError: CLIENT_ERROR,
    events: [
      'req:error:ERR_HTTP2_ERROR:Error:Protocol error',
      'req:close',
      'client:error:ERR_HTTP2_ERROR:Error:Protocol error',
      'client:close'
    ]
  };
  const nodeFacts = await http1ServerArm(nodeHttp2);
  assert.deepStrictEqual(nodeFacts, expected, 'read off the running v26.12.1 binary');
  assert.deepStrictEqual(await http1ServerArm(h2lean), expected,
    'h2lean: measured on v26.12.1');
});

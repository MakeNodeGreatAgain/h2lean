// Port of node's `test/parallel/test-http2-premature-close.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: a raw TCP client sends the HTTP/2 preface, an empty
// SETTINGS frame, a valid HEADERS frame for a GET / request and a DATA frame
// carrying "Hello", then shuts the socket down without waiting for a reply.
// The server must still observe the session, deliver the request with its body
// and close the session cleanly.
//
// Adaptations: no node internals or `common` helpers are used; the frames are
// written on a plain net.Socket and the observable events, request fields and
// errors are recorded. `common.hasIPv6` is n/a because the harness binds the
// loopback address directly. The raw peer is destroyed and the server closed in
// a finally block, all waits are bounded, and error sinks are installed. The
// generated `date` header is not compared.
//
// Node values pinned (read off the running v26.12.1 binary): events are exactly
// session, stream, stream:end, stream:close, session:close; the stream reports
// method GET, path / and body "Hello"; no server or session error fires.
// h2lean measured the same facts in repeated rounds.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const net = require('node:net');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

const PREFACE = Buffer.from('PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n');
const SETTINGS = Buffer.from('000000040000000000', 'hex');
const HEADERS = Buffer.concat([
  Buffer.from([0x00, 0x00, 0x0e, 0x01, 0x04, 0, 0, 0, 1]),
  Buffer.from([0x82, 0x84, 0x86, 0x41, 0x09, ...Buffer.from('localhost')])
]);
const DATA = Buffer.concat([
  Buffer.from([0x00, 0x00, 0x05, 0x00, 0x00, 0, 0, 0, 1]),
  Buffer.from('Hello')
]);

async function arm(impl) {
  const facts = { events: [], errors: [], request: null };
  const server = impl.createServer();
  server.on('error', (err) => facts.errors.push(`server:${err.code || err.message}`));
  server.on('session', (session) => {
    facts.events.push('session');
    session.on('error', (err) => facts.events.push(`session:error:${err.code || err.message}`));
    session.on('close', () => facts.events.push('session:close'));
    session.on('stream', (stream, headers) => {
      facts.events.push('stream');
      const chunks = [];
      stream.setEncoding('latin1');
      stream.on('data', (chunk) => chunks.push(chunk));
      stream.on('end', () => {
        facts.events.push('stream:end');
        facts.request = {
          method: headers[':method'], path: headers[':path'], body: chunks.join('')
        };
      });
      stream.on('error', (err) => facts.events.push(`stream:error:${err.code || err.message}`));
      stream.on('close', () => facts.events.push('stream:close'));
      stream.respond({ ':status': 200 });
      stream.end('ok');
    });
  });
  let client;
  try {
    const port = await listen(server);
    client = net.connect(port, '127.0.0.1');
    client.on('error', (err) => facts.errors.push(`client:${err.code || err.message}`));
    await new Promise((resolve) => {
      const timer = setTimeout(resolve, 3000);
      timer.unref();
      client.on('connect', () => {
        client.write(PREFACE);
        client.write(SETTINGS);
        client.write(HEADERS);
        client.write(DATA);
        client.end();
        clearTimeout(timer);
        resolve();
      });
    });
    await new Promise((resolve) => setTimeout(resolve, 150).unref());
  } finally {
    if (client) {
      client.destroy();
    }
    await closeServer(server);
  }
  return facts;
}

test('upstream premature close: the request is delivered before the socket ends', async () => {
  const native = await arm(http2);
  const ours = await arm(h2lean);
  const expected = {
    events: ['session', 'stream', 'stream:end', 'stream:close', 'session:close'],
    errors: [],
    request: { method: 'GET', path: '/', body: 'Hello' }
  };
  assert.deepStrictEqual(native, expected, 'the event order was read off the running node binary');
  assert.deepStrictEqual(ours, expected);
});

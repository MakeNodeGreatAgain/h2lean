// Port of node's `test/parallel/test-http2-perform-server-handshake.js` at
// nodejs/node SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: a duplexPair links a client created with
// createConnection to a server session created by performServerHandshake over
// the other half. The server session's 'stream' handler checks :path '/test',
// responds 200 and ends with "hi!", while the client observes a 'response'.
// The second block binds a generic Duplex with performServerHandshake and
// checks that binding it a second time throws ERR_HTTP2_SOCKET_BOUND.
//
// Adaptations: `common`, `common.hasCrypto`, `common.mustCall` and assert.throws
// predicates become recorded facts compared as plain objects. Both blocks run
// once against node:http2 and once against h2lean with the same socket setup;
// the request is awaited behind a bounded guard instead of ending the process
// when the response arrives. LIMITATION: only the first argument and the arity
// of the server session's 'connect' event are comparable across the two stacks
// — node wraps a generic Duplex in a JSStreamSocket, h2lean passes it through —
// so the wrapper identity is not pinned here. All clients, sessions and sockets
// are destroyed in a finally block, with error sinks installed; no `date`
// header enters the comparison.
//
// Node values pinned (read off the running v26.12.1 binary with scratch probe
// out/probe-api-perform-server-handshake.js): the observable event order is
// connect, stream, response; the server sees one stream with :path '/test';
// the response status is 200 with body "hi!"; and the double bind throws
// Error/ERR_HTTP2_SOCKET_BOUND with message "The socket is already bound to an
// Http2Session". h2lean matched all of these values in the same probe.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { Duplex, duplexPair } = require('node:stream');

async function roundTrip(impl) {
  const facts = { order: [], paths: [], statuses: [], streamCount: 0 };
  const [clientSide, serverSide] = duplexPair();
  const client = impl.connect('http://example.com', { createConnection: () => clientSide });
  client.on('error', () => {});
  const session = impl.performServerHandshake(serverSide);
  session.on('error', () => {});
  session.on('connect', () => {
    facts.order.push('connect');
  });
  session.on('stream', (stream, headers) => {
    facts.order.push('stream');
    facts.streamCount++;
    facts.paths.push(headers[':path']);
    stream.respond({ ':status': 200 });
    stream.end('hi!');
  });
  try {
    await new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error('timeout: handshake response')), 6000);
      const req = client.request({ ':path': '/test' });
      req.on('response', (headers) => {
        facts.order.push('response');
        facts.statuses.push(headers[':status']);
      });
      req.setEncoding('latin1');
      let body = '';
      req.on('data', (chunk) => {
        body += chunk;
      });
      req.on('end', () => {
        facts.body = body;
        clearTimeout(timer);
        resolve();
      });
      req.on('error', (err) => {
        clearTimeout(timer);
        reject(err);
      });
      req.end();
    });
  } finally {
    client.destroy();
    session.destroy();
    clientSide.destroy();
    serverSide.destroy();
  }
  return facts;
}

test('upstream perform-server-handshake: a duplexPair serves /test', async () => {
  const native = await roundTrip(http2);
  const ours = await roundTrip(h2lean);
  assert.deepStrictEqual(native, {
    order: ['connect', 'stream', 'response'],
    paths: ['/test'],
    statuses: [200],
    streamCount: 1,
    body: 'hi!'
  }, 'the event order, path, status and body were read off the running node binary');
  assert.deepStrictEqual(ours, native);
});

function doubleBind(impl) {
  const socket = new Duplex({ read() {}, write() {} });
  const session = impl.performServerHandshake(socket);
  session.on('error', () => {});
  let thrown = null;
  try {
    impl.performServerHandshake(socket);
  } catch (err) {
    thrown = { name: err.name, code: err.code, message: err.message };
  }
  session.destroy();
  socket.destroy();
  return thrown;
}

test('upstream perform-server-handshake: binding a socket twice throws', () => {
  const native = doubleBind(http2);
  const ours = doubleBind(h2lean);
  assert.deepStrictEqual(native, {
    name: 'Error', code: 'ERR_HTTP2_SOCKET_BOUND',
    message: 'The socket is already bound to an Http2Session'
  }, 'the error name, code and message were read off the running node binary');
  assert.deepStrictEqual(ours, native);
});

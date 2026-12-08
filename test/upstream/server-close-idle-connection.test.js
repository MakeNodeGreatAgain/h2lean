// Port of node's `test/parallel/test-http2-server-close-idle-connection.js` at nodejs/node
// SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: a server session answers one request with 'hello', checks that the
// stream finishes written, and the application closes the server from a setImmediate in
// the request's 'end' without ever closing the client. The client's own 'close' is the
// proof that the server closed the now-idle connection.
//
// Adaptations: mustCall and the assertions become recorded facts; a bounded deadline
// resolves the arm on the client's 'close' so a missing teardown fails as a value, and the
// transcript is snapshotted before the finally block. Events are compared as a sorted set
// -- only the node server's stream-close ordering moves between runs. Every client is
// destroyed and every server closed in a finally block, and no timer survives the body.
// Only :status is read from the response, so the generated `date` header is absent.
//
// Node values pinned (read off the running v26.12.1 binary with scratch probe
// out/probe-port-close-idle.js, 3/3 rounds): the body is 'hello', the client closes without
// an explicit client.close(), the sorted event set is
// ['client-close', 'server-close', 'session-close', 'stream-close'], and no server, session,
// stream or client error is emitted. h2lean reports the same facts.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');
const { NODE_MAJOR } = require('../node-version');

async function arm(serverLib) {
  const facts = { body: null, events: [], errors: [], clientClosed: false };
  let recording = true;
  const push = (line) => {
    if (recording) {
      facts.events.push(line);
    }
  };
  const srv = serverLib.createServer();
  srv.on('error', (err) => {
    if (recording) {
      facts.errors.push(`srv:${err.code || err.message}`);
    }
  });
  srv.on('close', () => push('server-close'));
  srv.on('session', (session) => {
    session.on('error', (err) => {
      if (recording) {
        facts.errors.push(`session:${err.code || err.message}`);
      }
    });
    session.on('close', () => push('session-close'));
    session.on('stream', (stream) => {
      stream.on('error', (err) => {
        if (recording) {
          facts.errors.push(`stream:${err.code || err.message}`);
        }
      });
      stream.on('close', () => push('stream-close'));
      stream.respond({ 'content-type': 'text/plain', ':status': 200 });
      stream.end('hello');
    });
  });
  const port = await listen(srv);
  let client = null;
  let timer;
  let snapshot;
  try {
    client = serverLib.connect(`http://127.0.0.1:${port}`);
    client.on('error', (err) => {
      if (recording) {
        facts.errors.push(`client:${err.code || err.message}`);
      }
    });
    client.on('close', () => {
      push('client-close');
      facts.clientClosed = true;
    });
    await new Promise((resolve, reject) => {
      timer = setTimeout(() => reject(new Error('timeout: idle client close')), 2000);
      const req = client.request({ ':path': '/' });
      req.setEncoding('utf8');
      let body = '';
      req.on('data', (chunk) => {
        body += chunk;
      });
      req.on('end', () => {
        facts.body = body;
        setImmediate(() => srv.close());
      });
      req.on('error', reject);
      const poll = setInterval(() => {
        if (facts.clientClosed) {
          clearInterval(poll);
          clearTimeout(timer);
          setTimeout(resolve, 80);
        }
      }, 10);
      poll.unref();
    });
    snapshot = {
      body: facts.body, events: [...facts.events].sort(),
      errors: [...facts.errors], clientClosed: facts.clientClosed
    };
  } finally {
    recording = false;
    clearTimeout(timer);
    if (client) {
      client.destroy();
    }
    await closeServer(srv);
  }
  return snapshot;
}

const NODE_EVENTS = [
  'client-close', 'server-close', 'session-close', 'stream-close'
];

test('upstream server-close-idle-connection: server.close() closes the idle client', async () => {
  // Measured on 22.23.5: the native client stays open after srv.close(), so the
  // native arm hits the 'idle client close' deadline; 24/26 close it. h2lean runs on all.
  for (const serverLib of NODE_MAJOR >= 24 ? [http2, h2lean] : [h2lean]) {
    const measured = await arm(serverLib);
    assert.deepStrictEqual(measured, {
      body: 'hello', events: NODE_EVENTS, errors: [], clientClosed: true
    }, 'read off the running v26.12.1 binary');
  }
});

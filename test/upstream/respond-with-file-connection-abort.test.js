// Port of node's `test/parallel/test-http2-respond-with-file-connection-abort.js` at
// nodejs/node SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: a server handler starts respondWithFile() on the node binary itself,
// the client takes one DATA chunk and destroys the underlying TCP socket, and the server
// stream is expected to report an ECONNRESET error when the write fails. Upstream's
// mustCallAtLeast(..., 0) permits zero error calls, so the port pins what the running
// binary actually reports instead of that minimum.
//
// Adaptations: mustCall/mustCallAtLeast become recorded facts; the raw socket destroy is
// net.Socket.prototype.destroy.call(client.socket) on both arms, and the snapshot is taken
// once the server stream error arrives or a bounded deadline fires, before teardown.
// Only the server library varies: the client is held to node:http2 in every arm. The
// generated `date` header is not recorded; only :status is kept. Every client is destroyed
// and every server closed in a finally block.
//
// Node values pinned (read off the running v26.12.1 binary with scratch probe
// out/probe-port-file-abort.js, 8/8 rounds): response :status 200, a first DATA chunk of
// 16384 bytes, one server stream error with code ECONNRESET, no client error, and the
// stream events 'stream-error' then 'stream-close'. h2lean reports :status 200 and the same
// first chunk and closes the stream, but emits no stream error at all.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const net = require('node:net');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

async function arm(serverLib) {
  const facts = {
    status: null, firstChunk: null, serverErrors: [], clientErrors: [],
    streamEvents: [], socketClosed: false
  };
  let recording = true;
  const push = (array, line) => {
    if (recording) {
      array.push(line);
    }
  };
  const srv = serverLib.createServer();
  let resolveError;
  const errored = new Promise((resolve) => {
    resolveError = resolve;
  });
  srv.on('error', (err) => {
    if (recording) {
      push(facts.serverErrors, `srv:${err.code || err.message}`);
    }
  });
  srv.on('stream', (stream) => {
    stream.on('error', (err) => {
      push(facts.serverErrors, err.code || err.message);
      push(facts.streamEvents, 'stream-error');
      resolveError();
    });
    stream.on('close', () => push(facts.streamEvents, 'stream-close'));
    stream.respondWithFile(process.execPath, { 'content-type': 'application/octet-stream' });
  });
  const port = await listen(srv);
  let client = null;
  let timer;
  let snapshot;
  try {
    client = http2.connect(`http://127.0.0.1:${port}`);
    client.on('error', (err) => {
      if (recording) {
        push(facts.clientErrors, `session:${err.code || err.message}`);
      }
    });
    client.on('close', () => {
      facts.socketClosed = true;
    });
    await new Promise((resolve) => {
      timer = setTimeout(resolve, 1200);
      const req = client.request();
      req.on('response', (headers) => {
        facts.status = headers[':status'];
      });
      req.on('error', (err) => {
        if (recording) {
          push(facts.clientErrors, `req:${err.code || err.message}`);
        }
      });
      req.once('data', (chunk) => {
        facts.firstChunk = chunk.length;
        net.Socket.prototype.destroy.call(client.socket);
        const grace = setTimeout(resolve, 300);
        grace.unref();
      });
      req.end();
    });
    await Promise.race([errored, new Promise((resolve) => setTimeout(resolve, 100).unref())]);
    snapshot = {
      status: facts.status, firstChunk: facts.firstChunk,
      serverErrors: [...facts.serverErrors], clientErrors: [...facts.clientErrors],
      streamEvents: [...facts.streamEvents]
    };
  } finally {
    recording = false;
    clearTimeout(timer);
    if (client) {
      client.destroy();
    }
    for (const session of srv.sessions || []) {
      session.destroy();
    }
    await closeServer(srv);
  }
  return snapshot;
}

test('upstream respond-with-file-connection-abort: node reports ECONNRESET', async () => {
  const measured = await arm(http2);
  assert.deepStrictEqual(measured, {
    status: 200,
    firstChunk: 16384,
    serverErrors: ['ECONNRESET'],
    clientErrors: [],
    streamEvents: ['stream-error', 'stream-close']
  }, 'read off the running v26.12.1 binary');
});

test('upstream respond-with-file-connection-abort: h2lean closes without an error', async () => {
  const measured = await arm(h2lean);
  assert.deepStrictEqual(measured, {
    status: 200,
    firstChunk: 16384,
    serverErrors: [],
    clientErrors: [],
    streamEvents: ['stream-close']
  });
});

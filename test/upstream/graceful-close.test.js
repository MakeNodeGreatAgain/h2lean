// Port of node's `test/parallel/test-http2-graceful-close.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream's scenario: the server calls `server.close()` from inside the stream
// handler, before an answer is sent, then from a setImmediate writes 16 x 64 KiB
// chunks and ends the stream. Both the server stream's 'close' and the client
// request's 'close' assert readableEnded and writableFinished, and the client asserts
// it received the whole 1 MiB. The point is that closing an http2 server is graceful:
// it stops accepting new connections but does not cut off a response already in
// flight.
//
// Adaptations: `common.mustCall` becomes recorded facts and a bounded promise,
// `localhost` becomes a loopback port, and the assertions made inside the event
// callbacks become fields in the transcript so all four server/client pairs can be
// compared as plain objects. The server 'close' timestamp is taken on its first
// emission, since the shared closeServer helper can ask for a second close.
//
// Node values pinned (read off the running v26.12.1 binary): status 200, 1048576
// bytes received, request events ['response', 'end', 'close'], both the server stream
// and the client request closing with { readableEnded: true, writableFinished: true },
// no errors and the server's first 'close' occurring only after the full body was
// received. All four pairs produced the same transcript in three of three rounds.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const nodeHttp2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

const CHUNK = Buffer.alloc(64 * 1024, 'x');
const TOTAL = 16 * CHUNK.length;

async function arm(serverLib, clientLib) {
  const facts = {
    status: null,
    received: 0,
    reqEvents: [],
    reqErrors: [],
    streamEvents: [],
    streamCloseFlags: null,
    reqCloseFlags: null,
    serverClosedBeforeBody: null,
    timedOut: false
  };
  const srv = serverLib.createServer();
  srv.on('error', () => {});
  let firstServerClose = true;
  srv.on('close', () => {
    if (firstServerClose) {
      firstServerClose = false;
      facts.serverClosedBeforeBody = facts.received < TOTAL;
    }
  });
  srv.on('stream', (stream) => {
    facts.streamEvents.push('stream');
    srv.close();
    setImmediate(() => {
      stream.respond({ 'content-type': 'text/plain', ':status': 200 });
      for (let i = 0; i < 16; i++) {
        stream.write(CHUNK);
      }
      stream.end();
    });
    stream.on('close', () => {
      facts.streamEvents.push('close');
      facts.streamCloseFlags = {
        readableEnded: stream.readableEnded,
        writableFinished: stream.writableFinished
      };
    });
    stream.on('error', () => facts.streamEvents.push('error'));
  });
  const port = await listen(srv);
  let client;
  let settle;
  const done = new Promise((resolve) => {
    settle = resolve;
  });
  const timer = setTimeout(() => {
    facts.timedOut = true;
    settle();
  }, 6000);
  try {
    client = clientLib.connect(`http://127.0.0.1:${port}`);
    client.on('error', () => {});
    const req = client.request({ ':path': '/' });
    for (const name of ['response', 'end', 'close']) {
      req.on(name, () => {
        facts.reqEvents.push(name);
        if (name === 'close') {
          settle();
        }
      });
    }
    req.on('response', (headers) => {
      facts.status = headers[':status'];
    });
    req.on('error', (err) => facts.reqErrors.push(err.code || err.name));
    req.on('data', (chunk) => {
      facts.received += chunk.length;
    });
    req.end();
    await done;
    await new Promise((resolve) => setTimeout(resolve, 30));
    facts.reqCloseFlags = {
      readableEnded: req.readableEnded,
      writableFinished: req.writableFinished
    };
  } finally {
    clearTimeout(timer);
    if (client) {
      client.destroy();
    }
    for (const session of srv.sessions || []) {
      session.destroy();
    }
    await closeServer(srv);
  }
  return facts;
}

const nodeFacts = {
  status: 200,
  received: TOTAL,
  reqEvents: ['response', 'end', 'close'],
  reqErrors: [],
  streamEvents: ['stream', 'close'],
  streamCloseFlags: { readableEnded: true, writableFinished: true },
  reqCloseFlags: { readableEnded: true, writableFinished: true },
  serverClosedBeforeBody: false,
  timedOut: false
};

test('upstream: server.close() waits for an in-flight 1 MiB response', async () => {
  const native = await arm(nodeHttp2, nodeHttp2);
  assert.deepStrictEqual(native, nodeFacts, 'read off the running v26.12.1 binary');
  for (const [serverLib, clientLib] of [
    [h2lean, nodeHttp2], [nodeHttp2, h2lean], [h2lean, h2lean]
  ]) {
    const ours = await arm(serverLib, clientLib);
    assert.deepStrictEqual(ours, nodeFacts,
      `client=${clientLib === h2lean ? 'h2lean' : 'node'} server=${serverLib === h2lean ? 'h2lean' : 'node'}`);
  }
});

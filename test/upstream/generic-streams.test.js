// Port of node's `test/parallel/test-http2-generic-streams.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream's scenario: an HTTP/2 server is handed an in-memory `duplexPair()` half
// through `server.emit('connection', serverSide)` and a client is given the other half
// through `connect(..., { createConnection })`, with no listening socket at all. The
// server answers with a small HTML body; upstream checks that the response arrives in
// a single data event and that the body equals the string it wrote. The point is that
// both ends accept an arbitrary Duplex, not only a net/tls socket.
//
// Adaptations: the original tears the duplex down from its own in-memory half by
// calling `clientSide.destroy(); clientSide.end()` in the request's 'end'. Measured on
// the running v26.12.1 binary, destroying that JS duplex while the http2 session still
// has a write outstanding aborts node in JSStreamSocket.doWrite with
// ERR_INTERNAL_ASSERTION (the same transport failure recorded in backpressure.test.js);
// the client session is node's on both stacks, so this is not an h2lean artefact. The
// teardown therefore goes through `client.destroy()` in `finally`, leaving the duplex
// halves alone. Upstream's `common.mustCall` becomes recorded facts, the generated
// `date` header is dropped, and every server/client pair is exercised.
//
// Node values pinned (read off the running v26.12.1 binary): one server stream,
// headers { ':status': 200, 'content-type': 'text/html' }, one data event whose payload
// is exactly '<h1>Hello World</h1>', request events ['response', 'end', 'close'] and no
// request, client or duplex error. All four pairs produced the same facts.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const nodeHttp2 = require('node:http2');
const { duplexPair } = require('node:stream');
const h2lean = require('../../index');

const BODY = '<h1>Hello World</h1>';

async function arm(serverLib, clientLib) {
  const facts = {
    serverStreams: 0,
    headers: null,
    chunks: [],
    reqEvents: [],
    reqErrors: [],
    clientErrors: [],
    duplexErrors: [],
    timedOut: false
  };
  const server = serverLib.createServer();
  server.on('error', () => {});
  server.on('stream', (stream) => {
    facts.serverStreams++;
    stream.respond({ 'content-type': 'text/html', ':status': 200 });
    stream.end(BODY);
    stream.on('error', () => {});
  });
  const [clientSide, serverSide] = duplexPair();
  clientSide.on('error', () => facts.duplexErrors.push('clientSide'));
  serverSide.on('error', () => facts.duplexErrors.push('serverSide'));
  server.emit('connection', serverSide);

  let client;
  let settle;
  const done = new Promise((resolve) => {
    settle = resolve;
  });
  const timer = setTimeout(() => {
    facts.timedOut = true;
    settle();
  }, 5000);
  try {
    client = clientLib.connect('http://localhost:80', {
      createConnection: () => clientSide
    });
    client.on('error', (err) => facts.clientErrors.push(err.code || err.name));
    const req = client.request({ ':path': '/' });
    for (const name of ['response', 'end', 'close']) {
      req.on(name, () => {
        facts.reqEvents.push(name);
        if (name === 'end') {
          settle();
        }
      });
    }
    req.on('response', (headers) => {
      // node's response object also carries a sensitiveHeaders symbol; only the
      // string-keyed, wire-visible fields are part of this scenario.
      const pinned = {};
      for (const key of Object.keys(headers)) {
        if (key !== 'date') {
          pinned[key] = headers[key];
        }
      }
      facts.headers = pinned;
    });
    req.on('error', (err) => {
      facts.reqErrors.push(err.code || err.name);
      settle();
    });
    req.setEncoding('utf8');
    req.on('data', (chunk) => facts.chunks.push(chunk));
    req.end();
    await done;
    await new Promise((resolve) => setTimeout(resolve, 20));
  } finally {
    clearTimeout(timer);
    if (client) {
      client.destroy();
    }
    for (const session of server.sessions || []) {
      session.destroy();
    }
    server.close();
  }
  return facts;
}

const nodeFacts = {
  serverStreams: 1,
  headers: { ':status': 200, 'content-type': 'text/html' },
  chunks: [BODY],
  reqEvents: ['response', 'end', 'close'],
  reqErrors: [],
  clientErrors: [],
  duplexErrors: [],
  timedOut: false
};

test('upstream: an HTTP/2 session runs over a generic Duplex on both ends', async () => {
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

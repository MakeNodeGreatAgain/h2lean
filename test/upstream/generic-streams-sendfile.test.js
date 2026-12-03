// Port of node's `test/parallel/test-http2-generic-streams-sendfile.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream's scenario: the same in-memory `duplexPair()` transport as generic-streams,
// but the server answers with `stream.respondWithFile(__filename)` and the client reads
// the entire file back. The point is that the file pump works over a generic Duplex,
// so the body is byte-for-byte the source file and the file's length is published as
// the content-length.
//
// Adaptations: `__filename` (the upstream test source) becomes a small generated text
// file in a per-run temp directory, removed in `finally`; node's generated `date`
// header and its sensitiveHeaders symbol are dropped from the recorded response. The
// duplex halves are not destroyed directly -- measured on the running v26.12.1 binary,
// destroying a JS duplex under a live http2 session aborts node in
// JSStreamSocket.doWrite (see generic-streams.test.js) -- so teardown goes through the
// client session and the server in `finally`. Every server/client pair is exercised.
//
// Node values pinned (read off the running v26.12.1 binary): one server stream,
// headers { ':status': 200, 'content-length': '<file byte length>' } with no
// content-type, the exact file body in one client buffer, request events
// ['response', 'end', 'close'] and no request, client or duplex error.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const nodeHttp2 = require('node:http2');
const { duplexPair } = require('node:stream');
const h2lean = require('../../index');

const CONTENT = 'hello from a temporary file\n'.repeat(3);

async function arm(serverLib, clientLib) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'h2-up-generic-sendfile-'));
  const file = path.join(dir, 'doc.txt');
  fs.writeFileSync(file, CONTENT);
  const facts = {
    serverStreams: 0,
    headers: null,
    body: '',
    reqEvents: [],
    reqErrors: [],
    clientErrors: [],
    duplexErrors: [],
    streamErrors: [],
    timedOut: false
  };
  const server = serverLib.createServer();
  server.on('error', () => {});
  server.on('stream', (stream) => {
    facts.serverStreams++;
    stream.respondWithFile(file);
    stream.on('error', (err) => facts.streamErrors.push(err.code || err.name));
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
    const req = client.request();
    for (const name of ['response', 'end', 'close']) {
      req.on(name, () => {
        facts.reqEvents.push(name);
        if (name === 'end') {
          settle();
        }
      });
    }
    req.on('response', (headers) => {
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
    req.on('data', (chunk) => {
      facts.body += chunk;
    });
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
    fs.rmSync(dir, { recursive: true, force: true });
  }
  facts.matchesFile = facts.body === CONTENT;
  return facts;
}

function nodeFacts() {
  return {
    serverStreams: 1,
    headers: { ':status': 200, 'content-length': String(Buffer.byteLength(CONTENT)) },
    body: CONTENT,
    matchesFile: true,
    reqEvents: ['response', 'end', 'close'],
    reqErrors: [],
    clientErrors: [],
    duplexErrors: [],
    streamErrors: [],
    timedOut: false
  };
}

test('upstream: respondWithFile over a generic Duplex delivers the whole file', async () => {
  const native = await arm(nodeHttp2, nodeHttp2);
  assert.deepStrictEqual(native, nodeFacts(), 'read off the running v26.12.1 binary');
  for (const [serverLib, clientLib] of [
    [h2lean, nodeHttp2], [nodeHttp2, h2lean], [h2lean, h2lean]
  ]) {
    const ours = await arm(serverLib, clientLib);
    assert.deepStrictEqual(ours, nodeFacts(),
      `client=${clientLib === h2lean ? 'h2lean' : 'node'} server=${serverLib === h2lean ? 'h2lean' : 'node'}`);
  }
});

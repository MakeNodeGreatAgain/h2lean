// Port of node's `test/parallel/test-http2-client-upload.js` at nodejs/node SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: a client POSTs a large file through a Readable piped into a request;
// the server collects every chunk, asserts it equals the file, and answers after 'end'.
// Upstream requires the request to end, the source stream to end and close, and the
// server stream to close (the latter avoids a spurious ECONNRESET in CI).
//
// Adaptations: the fixtures person-large.jpg is replaced by a generated 256 KiB buffer
// (the scenario is the byte-for-byte upload, not the fixture); mustCall/Countdown/
// mustSucceed become recorded facts and a bounded promise. Client, server sessions and
// server are destroyed in finally.
//
// Node values pinned (read off the running v26.12.1 binary over three rounds): status
// [200], request 'end' and 'close', source ended, server ['close','end','stream'] with
// rstCode 0, all 262144 bytes received byte-for-byte, no request, stream, session or
// client error.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const { Readable } = require('node:stream');
const nodeHttp2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

const BODY = Buffer.alloc(256 * 1024, 0x61);

function upload(lib) {
  const facts = {};
  const srv = lib.createServer();
  let client;
  let done;
  const finished = new Promise((resolve) => {
    done = () => resolve(facts);
  });
  const timer = setTimeout(() => {
    facts.hang = true;
    done();
  }, 6000);
  const settle = () => {
    clearTimeout(timer);
    setTimeout(done, 200);
  };
  srv.on('error', () => {});
  facts.status = [];
  facts.request = [];
  facts.requestErrors = [];
  facts.clientErrors = [];
  facts.server = [];
  facts.serverErrors = [];
  facts.serverRstCode = null;
  facts.chunks = [];
  facts.sourceEnded = false;
  srv.on('stream', (st) => {
    facts.server.push('stream');
    st.on('error', (e) => facts.serverErrors.push(`${e.code}/${e.name}`));
    st.on('data', (chunk) => facts.chunks.push(Buffer.from(chunk)));
    st.on('end', () => {
      facts.server.push('end');
      st.respond();
      st.end();
    });
    st.on('close', () => {
      facts.server.push('close');
      facts.serverRstCode = st.rstCode;
    });
  });
  return listen(srv).then((port) => {
    client = lib.connect(`http://127.0.0.1:${port}`);
    client.on('error', (e) => facts.clientErrors.push(`${e.code}/${e.name}`));
    const req = client.request({ ':method': 'POST' });
    req.on('error', (e) => facts.requestErrors.push(`${e.code}/${e.name}`));
    req.on('response', (headers) => facts.status.push(headers[':status']));
    req.resume();
    req.on('end', () => facts.request.push('end'));
    req.on('close', () => {
      facts.request.push('close');
      settle();
    });
    const source = Readable.from([BODY]);
    source.on('end', () => {
      facts.sourceEnded = true;
    });
    source.pipe(req);
    return finished;
  }).finally(async () => {
    clearTimeout(timer);
    if (client) {
      client.destroy();
    }
    for (const session of srv.sessions || []) {
      session.destroy();
    }
    await closeServer(srv);
  }).then(() => {
    facts.bytes = facts.chunks.reduce((n, c) => n + c.length, 0);
    facts.equal = Buffer.concat(facts.chunks).equals(BODY);
    delete facts.chunks;
    return facts;
  });
}

const shape = (f) => ({
  status: [...f.status].sort(),
  request: [...f.request].sort(),
  requestErrors: f.requestErrors,
  clientErrors: f.clientErrors,
  server: [...f.server].sort(),
  serverErrors: f.serverErrors,
  serverRstCode: f.serverRstCode,
  bytes: f.bytes,
  equal: f.equal,
  sourceEnded: f.sourceEnded
});

const PINNED = {
  status: [200],
  request: ['close', 'end'],
  requestErrors: [],
  clientErrors: [],
  server: ['close', 'end', 'stream'],
  serverErrors: [],
  serverRstCode: 0,
  bytes: BODY.length,
  equal: true,
  sourceEnded: true
};

test('upstream client-upload: a full body arrives byte-for-byte', async () => {
  const native = await upload(nodeHttp2);
  assert.deepStrictEqual(shape(native), PINNED, 'read off the running v26.12.1 binary');
  const ours = await upload(h2lean);
  assert.deepStrictEqual(shape(ours), PINNED);
});

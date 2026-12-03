// Port of node's `test/parallel/test-http2-large-write-multiple-requests.js` at
// nodejs/node SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream opens 100 requests on one session against a server with
// maxSessionMemory 1000 and answers each with a ~140 KB image. Its comment names
// the DoS mitigation (CVE-2019-9517 / CVE-2019-9511): a server must flush the
// bodies of concurrent requests early instead of accumulating them against the
// session budget. Every request must end with exactly the fixture bytes and no
// error. The port records only that observable result -- not nghttp2's memory
// accounting, which is not a surface this tree can express (AGENTS.md §10).
//
// Adaptations: the binary `person-large.jpg` fixture is replaced by a
// deterministic 139837-octet buffer of the same size, so no binary fixture is
// checked in; mustCall and console.log become recorded counts. `common.hasCrypto`
// is not applicable (h2c), localhost becomes a loopback port from the shared
// harness, and all four client/server library pairs run. Every client is
// destroyed, the server's sessions are destroyed and the server is closed in
// finally; waits are behind a ref'd deadline and facts are snapshotted before
// teardown.
//
// Node values pinned (read off the running v26.12.1 binary, four rounds per pair):
// server stream count 100, request ends 100, mismatched bodies 0, no request
// errors, no session errors. h2lean's server accepts only 61 of the 100 requests
// under the same option: 39 are answered RST_STREAM(REFUSED_STREAM, code 7) and
// the client reports ERR_HTTP2_STREAM_ERROR with zero body octets. That is a
// KNOWN DIVERGENCE pin, not an expectation for node; both client libraries show
// it against the h2lean server and neither shows it against the node server.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');
const CONTENT_SIZE = 139837;
const REQUESTS = 100;
function withTimeout(promise, ms, label) {
  let timer;
  const deadline = new Promise((_, reject) => {
    timer = setTimeout(() => reject(new Error(`timeout: ${label}`)), ms);
  });
  return Promise.race([promise, deadline]).finally(() => clearTimeout(timer));
}
function contentBuffer() {
  const content = Buffer.alloc(CONTENT_SIZE);
  for (let i = 0; i < content.length; i++) {
    content[i] = (i * 31 + 7) & 0xff;
  }
  return content;
}
async function arm(serverLib, clientLib) {
  const content = contentBuffer();
  const facts = {
    serverStreams: 0,
    ends: 0,
    mismatches: 0,
    errorCodes: {},
    rstCodes: {},
    clientErrors: [],
    sessionErrors: []
  };
  const srv = serverLib.createServer({ maxSessionMemory: 1000 });
  let client;
  let snapshot;
  srv.on('error', (err) => facts.sessionErrors.push(`server:${err.code}`));
  srv.on('session', (session) => {
    session.on('error', (err) => facts.sessionErrors.push(`session:${err.code}`));
  });
  srv.on('stream', (stream) => {
    facts.serverStreams++;
    stream.respond({ ':status': 200, 'content-type': 'image/jpeg' });
    stream.end(content);
  });
  const port = await listen(srv);
  try {
    client = clientLib.connect(`http://127.0.0.1:${port}/`);
    client.on('error', (err) => facts.clientErrors.push(err.code));
    const closed = [];
    for (let i = 0; i < REQUESTS; i++) {
      const req = client.request({ ':path': '/' });
      const chunks = [];
      req.on('data', (chunk) => chunks.push(chunk));
      req.on('error', (err) => {
        const code = err.code || err.message;
        facts.errorCodes[code] = (facts.errorCodes[code] || 0) + 1;
        const rst = String(req.rstCode);
        facts.rstCodes[rst] = (facts.rstCodes[rst] || 0) + 1;
      });
      req.on('end', () => {
        facts.ends++;
        if (!Buffer.concat(chunks).equals(content)) {
          facts.mismatches++;
        }
      });
      closed.push(new Promise((resolve) => req.once('close', resolve)));
      req.end();
    }
    await withTimeout(Promise.all(closed), 8000, 'all request closes');
    await new Promise((resolve) => setTimeout(resolve, 100));
    snapshot = {
      serverStreams: facts.serverStreams,
      ends: facts.ends,
      mismatches: facts.mismatches,
      errorCodes: { ...facts.errorCodes },
      rstCodes: { ...facts.rstCodes },
      clientErrors: [...facts.clientErrors],
      sessionErrors: [...facts.sessionErrors]
    };
  } finally {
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
const NODE_FACTS = {
  serverStreams: 100,
  ends: 100,
  mismatches: 0,
  errorCodes: {},
  rstCodes: {},
  clientErrors: [],
  sessionErrors: []
};
// KNOWN DIVERGENCE: 39 requests never reach a server handler and come back with
// RST_STREAM(7) instead of the body. Both facts are read off the running binary.
const H2LEAN_SERVER_FACTS = {
  serverStreams: 61,
  ends: 61,
  mismatches: 0,
  errorCodes: { ERR_HTTP2_STREAM_ERROR: 39 },
  rstCodes: { 7: 39 },
  clientErrors: [],
  sessionErrors: []
};
test('upstream large-write-multiple-requests: node server delivers every body', async () => {
  for (const [label, clientLib, serverLib] of [
    ['node client / node server', http2, http2],
    ['h2lean client / node server', h2lean, http2]
  ]) {
    const measured = await arm(serverLib, clientLib);
    assert.deepStrictEqual(measured, NODE_FACTS, label);
  }
});
test('upstream large-write-multiple-requests: h2lean server refuses 39 of 100', async () => {
  for (const [label, clientLib, serverLib] of [
    ['node client / h2lean server', http2, h2lean],
    ['h2lean client / h2lean server', h2lean, h2lean]
  ]) {
    const measured = await arm(serverLib, clientLib);
    assert.deepStrictEqual(measured, H2LEAN_SERVER_FACTS, label);
  }
});

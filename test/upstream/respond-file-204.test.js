// Port of node's `test/parallel/test-http2-respond-file-204.js` at nodejs/node
// SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: a stream handler asks respondWithFile() to send a file
// with :status 204, which must be refused with ERR_HTTP2_PAYLOAD_FORBIDDEN;
// it then starts a normal empty response and the client sees a bodyless reply.
//
// Adaptations: node's `common/fixtures` elipses.txt is replaced by a checked-in
// text file in this repository (the fixture's contents are irrelevant because
// the call is refused); `common.mustCall`/`mustNotCall` become recorded facts;
// teardown is explicit with error sinks and a bounded wait. Only :status and
// body bytes are compared, so the generated `date` header is out of scope. The
// probe is out/probe-upstream-ten.js (mode respond-file-204).
//
// Node values pinned (read off the running v26.12.1 binary): respondWithFile()
// throws Error/ERR_HTTP2_PAYLOAD_FORBIDDEN "Responses with 204 status must not
// have a payload"; the client receives :status 200 with no data events and an
// empty body. h2lean agrees on every fact.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const path = require('node:path');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

const FILE = path.join(__dirname, '..', 'fixtures-tls.js');

async function arm(impl) {
  const facts = { throws: [], chunks: [], errors: [] };
  const srv = impl.createServer();
  srv.on('error', (err) => facts.errors.push(`server:${err.code || err.message}`));
  srv.on('stream', (stream) => {
    stream.on('error', (err) => facts.errors.push(`stream:${err.code || err.message}`));
    try {
      stream.respondWithFile(FILE, {
        ':status': 204,
        'content-type': 'text/plain'
      });
    } catch (err) {
      facts.throws.push({
        name: err.name, code: err.code, message: err.message
      });
    }
    stream.respond({});
    stream.end();
  });
  let client;
  try {
    const port = await listen(srv);
    client = impl.connect(`http://127.0.0.1:${port}`);
    client.on('error', (err) => facts.errors.push(`client:${err.code || err.message}`));
    await new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error('timeout: respondWithFile 204')), 4000);
      const req = client.request();
      req.on('response', (headers) => {
        facts.status = headers[':status'];
      });
      req.on('data', (chunk) => facts.chunks.push(chunk.length));
      req.on('end', () => {
        clearTimeout(timer);
        resolve();
      });
      req.on('error', () => {});
    });
    return facts;
  } finally {
    if (client) {
      client.destroy();
    }
    await closeServer(srv);
  }
}

test('upstream respondWithFile(): 204 refuses a payload', async () => {
  const native = await arm(http2);
  const ours = await arm(h2lean);
  const expected = {
    throws: [{
      name: 'Error',
      code: 'ERR_HTTP2_PAYLOAD_FORBIDDEN',
      message: 'Responses with 204 status must not have a payload'
    }],
    status: 200,
    chunks: [],
    errors: []
  };
  assert.deepStrictEqual(native, expected,
    'the refusal and response were read off the running node binary');
  assert.deepStrictEqual(ours, expected);
});

// Port of node's `test/parallel/test-http2-respond-file-304.js` at nodejs/node
// SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: respondWithFile() is given a statCheck callback that starts
// a 304 response itself and returns false to cancel the file send; the client
// must see :status 304 with no content-type and no body.
//
// Adaptations: node's `common/fixtures` elipses.txt is replaced by a checked-in
// text file in this repository; `common.mustCall`/`mustNotCall` become recorded
// facts; teardown is explicit with error sinks and bounded waits. Only :status,
// content-type and body bytes are compared, so the generated `date` header is
// out of scope. The probe is out/probe-upstream-ten.js (mode respond-file-304).
//
// Node values pinned (read off the running v26.12.1 binary): statCheck sees a
// regular file with content-type text/plain and :status 200; the client receives
// :status 304, no content-type, an empty body and 'end'. h2lean agrees on the
// statCheck and response facts but never emits 'end' (the cancelled file send
// leaves the stream half open), which is pinned below as a KNOWN DIVERGENCE.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const path = require('node:path');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

const FILE = path.join(__dirname, '..', 'fixtures-tls.js');

async function arm(impl) {
  const facts = { chunks: [], errors: [], ended: false };
  const srv = impl.createServer();
  srv.on('error', (err) => facts.errors.push(`server:${err.code || err.message}`));
  srv.on('stream', (stream) => {
    stream.on('error', (err) => facts.errors.push(`stream:${err.code || err.message}`));
    stream.respondWithFile(FILE, { 'content-type': 'text/plain' }, {
      statCheck(stat, headers) {
        facts.statCheck = {
          isFile: stat.isFile(),
          contentType: headers['content-type'],
          status: headers[':status']
        };
        stream.respond({ ':status': 304 });
        return false;
      }
    });
  });
  let client;
  try {
    const port = await listen(srv);
    client = impl.connect(`http://127.0.0.1:${port}`);
    client.on('error', (err) => facts.errors.push(`client:${err.code || err.message}`));
    await new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error('timeout: respondWithFile 304')), 4000);
      let settled = false;
      const finish = () => {
        if (settled) {
          return;
        }
        settled = true;
        clearTimeout(shortTimer);
        clearTimeout(timer);
        resolve();
      };
      // A response HEADERS on node ends the stream immediately; h2lean leaves it
      // open. Bound the wait so the missing end is a recorded fact, not a hang.
      const shortTimer = setTimeout(finish, 600);
      const req = client.request();
      req.on('response', (headers) => {
        facts.status = headers[':status'];
        facts.contentType = headers['content-type'];
      });
      req.on('data', (chunk) => {
        if (!settled) {
          facts.chunks.push(chunk.length);
        }
      });
      // Teardown destroys the request after the bounded wait; on h2lean that
      // destruction itself emits 'end'. Only events before the wait expires are
      // facts about the response, so ignore anything the cleanup triggers.
      req.on('end', () => {
        if (settled) {
          return;
        }
        facts.ended = true;
        finish();
      });
      req.on('error', (err) => {
        if (settled) {
          return;
        }
        facts.errors.push(`stream:${err.code || err.message}`);
        finish();
      });
    });
    return facts;
  } finally {
    if (client) {
      client.destroy();
    }
    await closeServer(srv);
  }
}

test('upstream respondWithFile(): statCheck cancels with a 304', async () => {
  const native = await arm(http2);
  const ours = await arm(h2lean);
  const statCheck = {
    isFile: true, contentType: 'text/plain', status: 200
  };
  const expected = {
    status: 304,
    contentType: undefined,
    statCheck,
    chunks: [],
    ended: true,
    errors: []
  };
  assert.deepStrictEqual(native, expected,
    'the statCheck and 304 response were read off the running node binary');
  assert.deepStrictEqual(ours, {
    status: 304,
    contentType: undefined,
    statCheck,
    chunks: [],
    ended: false,
    errors: []
  });

  // KNOWN DIVERGENCE: after the cancelled file send, node ends the response;
  // h2lean's client stream never receives END_STREAM for it.
  assert.notStrictEqual(ours.ended, native.ended);
});

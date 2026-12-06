// Port of node's `test/parallel/test-http2-serve-file.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: a createSecureServer handler stats the path from :path, answers 404
// for a missing path or a directory, and otherwise answers 200 and pipes a
// fs.createReadStream into the stream. The client checks that the file arrives byte for
// byte and that the missing path gives an empty 404.
//
// Adaptations: node's fixture keys, CA and a.js fixture become the repository's generated
// certificate pair, a loopback address with rejectUnauthorized:false and this repository's
// package.json as the served file. mustCall/mustNotCall become recorded facts; the body is
// compared to the bytes read from that file, so no fixture path or generated `date` header
// enters the transcript. Both stack combinations run the same server handler and client
// script; every client is destroyed and every server closed in a finally block.
//
// Node values pinned (read off the running v26.12.1 binary with scratch probe
// out/probe-port-serve-file.js): the existing file returns :status 200 with the exact file
// bytes and events ['end', 'close']; the missing path returns :status 404 with an empty
// body and the same events; no server, session or stream error is emitted.
// h2lean agrees on every field.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const fs = require('node:fs');
const path = require('node:path');
const http2 = require('node:http2');
const h2lean = require('../../index');
const certificates = require('../fixtures-tls');
const { listen, closeServer } = require('../diff-harness');

const FILE = path.join(__dirname, '..', '..', 'package.json');
const EXPECTED = fs.readFileSync(FILE, 'utf8');

async function arm(serverLib) {
  const facts = { responses: [], errors: [] };
  let recording = true;
  const push = (array, line) => {
    if (recording) {
      array.push(line);
    }
  };
  const srv = serverLib.createSecureServer(certificates());
  srv.on('error', (err) => {
    if (recording) {
      push(facts.errors, `srv:${err.code || err.message}`);
    }
  });
  srv.on('stream', (stream, headers) => {
    stream.on('error', (err) => {
      if (recording) {
        push(facts.errors, `stream:${err.code || err.message}`);
      }
    });
    const name = headers[':path'].slice(1);
    const file = path.join(__dirname, '..', '..', name);
    fs.stat(file, (err, stat) => {
      if (err !== null || stat.isDirectory()) {
        stream.respond({ ':status': 404 });
        stream.end();
      } else {
        stream.respond({ ':status': 200 });
        fs.createReadStream(file).pipe(stream);
      }
    });
  });
  const port = await listen(srv);
  let client = null;
  let timer;
  let snapshot;
  try {
    client = serverLib.connect(`https://127.0.0.1:${port}`, { rejectUnauthorized: false });
    client.on('error', (err) => {
      if (recording) {
        push(facts.errors, `client:${err.code || err.message}`);
      }
    });
    await new Promise((resolve) => {
      timer = setTimeout(resolve, 2000);
      let done = 0;
      for (const pathname of ['/package.json', '/does_not_exist']) {
        const req = client.request({ ':path': pathname }, { endStream: true });
        const entry = { path: pathname, status: null, body: '', events: [] };
        facts.responses.push(entry);
        req.on('response', (headers) => {
          entry.status = headers[':status'];
        });
        req.setEncoding('utf8');
        req.on('data', (chunk) => {
          entry.body += chunk;
        });
        req.on('end', () => push(entry.events, 'end'));
        req.on('error', (err) => {
          if (recording) {
            push(facts.errors, `req:${err.code || err.message}`);
          }
        });
        req.on('close', () => {
          push(entry.events, 'close');
          if (++done === 2) {
            clearTimeout(timer);
            resolve();
          }
        });
      }
    });
    snapshot = {
      responses: facts.responses.map((entry) => ({ ...entry })),
      errors: [...facts.errors]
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

const NODE_RESPONSES = [
  { path: '/package.json', status: 200, body: EXPECTED, events: ['end', 'close'] },
  { path: '/does_not_exist', status: 404, body: '', events: ['end', 'close'] }
];

test('upstream serve-file: a secure server serves a file and a 404', async () => {
  for (const serverLib of [http2, h2lean]) {
    const measured = await arm(serverLib);
    assert.deepStrictEqual(measured.responses, NODE_RESPONSES,
      'read off the running v26.12.1 binary: exact file bytes and an empty 404');
    assert.deepStrictEqual(measured.errors, []);
  }
});

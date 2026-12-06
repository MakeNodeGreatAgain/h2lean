// Port of node's `test/parallel/test-http2-respond-file-range.js` at
// nodejs/node SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: respondWithFile() is given offset 8 and length 3 and its
// statCheck adds last-modified from the stat. The client must see a 200 with
// content-length 3, the matching last-modified and exactly the three bytes at
// that offset. It pins that the statCheck sees the unmodified headers and that
// the pump copies the requested slice rather than the whole file.
//
// Adaptations: node's fixtures/printA.js is replaced by a generated file with
// known contents, common.mustCall by recorded facts and the callback chain by
// a bounded promise. `localhost` becomes a loopback port; the generated `date`
// header is stripped from every header block, and last-modified is computed
// from statSync of the generated file in the same run rather than pinned as a
// wall-clock literal. Clients are destroyed, servers closed and the directory
// removed in finally; error events go through sinks.
//
// Node values pinned (read off the running v26.12.1 binary with
// out/probe-respond-file.js): statCheck sees stat.size equal to the file length
// and headers with only 'content-type': 'text/plain' and ':status': 200. The
// client sees :status 200, content-type text/plain, content-length '3',
// last-modified equal to stat.mtime.toUTCString(), the three bytes at offset 8
// and both 'end' and 'close', with no error events. h2lean recorded the same
// facts in the same session.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

const DATA = Buffer.from('The quick brown fox jumps over the lazy dog.\n'.repeat(8));

function errorFact(err) {
  return err === null || err === undefined ? null : {
    name: err.name, code: err.code, message: err.message
  };
}

function observe(client) {
  return new Promise((resolve, reject) => {
    const facts = { headers: null, body: '', end: false, close: false, errors: [] };
    const req = client.request();
    const timer = setTimeout(() => reject(new Error('timeout: range response')), 6000);
    req.on('response', (h) => {
      const copy = { ...h };
      delete copy.date;
      facts.headers = copy;
    });
    req.on('data', (chunk) => {
      facts.body += chunk.toString('latin1');
    });
    req.on('end', () => {
      facts.end = true;
    });
    req.on('error', (err) => {
      facts.errors.push(errorFact(err));
    });
    req.on('close', () => {
      facts.close = true;
      clearTimeout(timer);
      resolve(facts);
    });
    req.end();
  });
}

async function arm(impl) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'h2-up-rrange-'));
  const file = path.join(dir, 'file');
  fs.writeFileSync(file, DATA);
  const facts = { errors: [] };
  const srv = impl.createServer();
  srv.on('error', (err) => facts.errors.push(`server:${errorFact(err)}`));
  srv.on('stream', (stream) => {
    stream.on('error', (err) => facts.errors.push(`stream:${errorFact(err)}`));
    stream.respondWithFile(file, { 'content-type': 'text/plain' }, {
      statCheck(stat, headers) {
        const seen = { ...headers };
        delete seen.date;
        facts.statCheck = { size: stat.size, headers: seen };
        headers['last-modified'] = stat.mtime.toUTCString();
      },
      offset: 8,
      length: 3
    });
  });
  let client;
  try {
    const port = await listen(srv);
    client = impl.connect(`http://127.0.0.1:${port}`);
    client.on('error', (err) => facts.errors.push(`client:${errorFact(err)}`));
    facts.mtime = fs.statSync(file).mtime.toUTCString();
    const observed = await observe(client);
    return JSON.parse(JSON.stringify({
      statCheck: facts.statCheck,
      mtime: facts.mtime,
      headers: observed.headers,
      body: observed.body,
      end: observed.end,
      close: observed.close,
      errors: [...facts.errors, ...observed.errors.map((e) => `req:${JSON.stringify(e)}`)]
    }));
  } finally {
    if (client) {
      client.destroy();
    }
    await closeServer(srv);
    fs.rmSync(dir, { recursive: true, force: true });
  }
}

test('upstream respondWithFile: offset and length send only the requested slice', async () => {
  const native = await arm(http2);
  const ours = await arm(h2lean);
  const expected = {
    statCheck: {
      size: DATA.length,
      headers: { 'content-type': 'text/plain', ':status': 200 }
    },
    mtime: native.mtime,
    headers: {
      ':status': 200,
      'content-type': 'text/plain',
      'content-length': '3',
      'last-modified': native.mtime
    },
    body: DATA.toString('utf8', 8, 11),
    end: true,
    close: true,
    errors: []
  };
  assert.strictEqual(native.headers['last-modified'], native.mtime,
    'last-modified was read off the stat in the same run');
  assert.deepStrictEqual(native, expected,
    'the byte range was read off the running node binary');
  assert.deepStrictEqual(ours, native);
});

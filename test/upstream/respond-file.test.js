// Port of node's `test/parallel/test-http2-respond-file.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: a server answers with respondWithFile() and uses statCheck
// to add last-modified and content-length from the stat it is handed; the client
// checks that the statCheck saw the file's size, that both headers arrive and
// that the body is the whole file. It is the baseline for the file-pump path:
// the response is a normal 200 with no onError call.
//
// Adaptations: node's fixtures/elipses.txt is replaced by a generated file in a
// per-run temporary directory, `common.mustCall` by recorded facts and the
// callback chain by a bounded promise. The generated `date` header is deleted
// from the observed response block (it is wall-clock output, not a protocol
// value). No wall-clock value is pinned: last-modified is read from statSync of
// the generated file in the same run. `localhost` becomes a loopback port. The
// client is the impl under test on both arms, so the transcript is a full
// round trip. Every client is destroyed, every server closed and the temporary
// directory removed in finally; all error events are recorded through sinks.
//
// Node values pinned (read off the running v26.12.1 binary with
// out/probe-respond-file.js): statCheck is called once with (stat, headers),
// stat.size equals the file length, stat.isFile() is true and the headers it
// receives contain only 'content-type': 'text/plain' and ':status': 200. The
// client sees :status 200, content-type text/plain, content-length equal to the
// file length and a last-modified equal to stat.mtime.toUTCString(); the body is
// the entire file and both 'end' and 'close' fire. No error event fires on
// either side. h2lean recorded the same facts in the same session.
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
    const facts = {
      headers: null, body: '', end: false, close: false, errors: []
    };
    const req = client.request();
    const timer = setTimeout(() => reject(new Error('timeout: respondWithFile response')), 6000);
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
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'h2-up-rfile-'));
  const file = path.join(dir, 'elipses.txt');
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
        facts.statCheck = {
          size: stat.size,
          isFile: stat.isFile(),
          headers: seen
        };
        headers['last-modified'] = stat.mtime.toUTCString();
        headers['content-length'] = stat.size;
      }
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

test('upstream respondWithFile: statCheck headers and the whole file body', async () => {
  const native = await arm(http2);
  const ours = await arm(h2lean);
  const expected = {
    statCheck: {
      size: DATA.length,
      isFile: true,
      headers: { 'content-type': 'text/plain', ':status': 200 }
    },
    mtime: native.mtime,
    headers: {
      ':status': 200,
      'content-type': 'text/plain',
      'content-length': String(DATA.length),
      'last-modified': native.mtime
    },
    body: DATA.toString('latin1'),
    end: true,
    close: true,
    errors: []
  };
  assert.strictEqual(native.headers['last-modified'], native.mtime,
    'last-modified was read off the stat in the same run');
  assert.deepStrictEqual(native, expected,
    'the file response was read off the running node binary');
  assert.deepStrictEqual(ours, native);
});

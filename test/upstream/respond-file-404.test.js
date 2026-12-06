// Port of node's `test/parallel/test-http2-respond-file-404.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: respondWithFile() is given a path that does not exist.
// options.onError receives the open error, statCheck must not be called, the
// handler falls back to a 404 and the client sees the 404 with an empty body.
// It pins the error-routing rule: a failed open goes to onError, not to a
// stream error, and the application decides what to answer.
//
// Adaptations: `common.expectsError` and `common.mustCall`/`mustNotCall` become
// recorded facts, node's fixtures/ is replaced by a generated temporary
// directory and `localhost` by a loopback port. The generated absolute path is
// normalised to '<path>' in the transcript (and to its basename for err.path),
// so the pin keeps node's measured message template without a machine-specific
// value. The generated
// `date` header is stripped from the response block. Every client is destroyed,
// every server closed and the directory removed in finally; all error events
// go through sinks and the wait is behind a bounded timer.
//
// Node values pinned (read off the running v26.12.1 binary with
// out/probe-respond-file.js): onError receives Error/ENOENT with message
// "ENOENT: no such file or directory, open '<path>'" and err.path equal to the
// requested path; statCheck is not called; the client receives :status 404, an
// empty body, 'end' and 'close'; no error event fires on either side. h2lean
// recorded the same facts in the same session.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

function errorFact(err) {
  return err === null || err === undefined ? null : {
    name: err.name, code: err.code, message: err.message
  };
}

function observe(client) {
  return new Promise((resolve, reject) => {
    const facts = { headers: null, body: '', end: false, close: false, errors: [] };
    const req = client.request();
    const timer = setTimeout(() => reject(new Error('timeout: 404 response')), 6000);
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
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'h2-up-r404-'));
  const missing = path.join(dir, 'not-a-file');
  const facts = { missing, errors: [] };
  const srv = impl.createServer();
  srv.on('error', (err) => facts.errors.push(`server:${errorFact(err)}`));
  srv.on('stream', (stream) => {
    stream.on('error', (err) => facts.errors.push(`stream:${errorFact(err)}`));
    stream.respondWithFile(missing, { 'content-type': 'text/plain' }, {
      onError(err) {
        facts.onError = errorFact(err);
        facts.onErrorPath = err.path;
        stream.respond({ ':status': 404 });
        stream.end();
      },
      statCheck() {
        facts.statCheckCalled = true;
      }
    });
  });
  let client;
  try {
    const port = await listen(srv);
    client = impl.connect(`http://127.0.0.1:${port}`);
    client.on('error', (err) => facts.errors.push(`client:${errorFact(err)}`));
    const observed = await observe(client);
    // The path is generated per arm; normalise it so the two transcripts can be
    // compared while keeping node's message template and the error's path field.
    return JSON.parse(JSON.stringify({
      onError: facts.onError === undefined ? undefined : {
        ...facts.onError,
        message: facts.onError.message.replace(missing, '<path>')
      },
      onErrorPath: facts.onErrorPath === undefined ? undefined : path.basename(facts.onErrorPath),
      statCheckCalled: facts.statCheckCalled === true,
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

test('upstream respondWithFile: a missing file routes ENOENT to onError and answers 404', async () => {
  const native = await arm(http2);
  const ours = await arm(h2lean);
  const expected = {
    onError: {
      name: 'Error',
      code: 'ENOENT',
      message: "ENOENT: no such file or directory, open '<path>'"
    },
    onErrorPath: 'not-a-file',
    statCheckCalled: false,
    headers: { ':status': 404 },
    body: '',
    end: true,
    close: true,
    errors: []
  };
  assert.deepStrictEqual(native, expected,
    'the ENOENT fallback was read off the running node binary');
  assert.deepStrictEqual(ours, native);
});

// Port of node's `test/parallel/test-http2-respond-file-with-pipe.js` at
// nodejs/node SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: respondWithFile() is given a FIFO with no offset or
// length. A non-regular file is allowed on this path: statCheck is called even
// though isFile() is false, onError must not fire, and the bytes written to the
// FIFO by a separate writer become the response body with status 200.
//
// Adaptations: node's common/tmpdir, hasCrypto, isWindows and missing-mkfifo
// gates are replaced by a generated temporary directory and a bounded spawnSync
// of mkfifo with a skip when it is unavailable. The FIFO writer is scheduled on
// a short bounded timer, tolerates EPIPE and holds no handle after the test.
// common.mustCall becomes recorded facts, `localhost` becomes a loopback port,
// and the generated `date` header is stripped from each header block. Clients
// are destroyed, servers closed and directories removed in finally; errors are
// recorded through sinks.
//
// Node values pinned (read off the running v26.12.1 binary with
// out/probe-respond-file.js): statCheck is called once with stat.isFile() false
// and headers containing only 'content-type': 'text/plain' and ':status': 200;
// onError is not called; the client sees :status 200 with the same content-type
// and the body "Hello, world!\n", followed by 'end' and 'close'; no error
// events fire on either side. h2lean recorded the same facts in the same
// session.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { spawnSync } = require('node:child_process');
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
    const timer = setTimeout(() => reject(new Error('timeout: pipe response')), 6000);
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

async function arm(impl, dir, pipe) {
  const facts = { errors: [], writerErrors: [] };
  const srv = impl.createServer();
  srv.on('error', (err) => facts.errors.push(`server:${errorFact(err)}`));
  srv.on('stream', (stream) => {
    stream.on('error', (err) => facts.errors.push(`stream:${errorFact(err)}`));
    stream.respondWithFile(pipe, { 'content-type': 'text/plain' }, {
      onError(err) {
        facts.onError = errorFact(err);
      },
      statCheck(stat, headers) {
        const seen = { ...headers };
        delete seen.date;
        facts.statCheck = { isFile: stat.isFile(), headers: seen };
      }
    });
  });
  const writerTimer = setTimeout(() => {
    try {
      const fd = fs.openSync(pipe, 'w');
      try {
        fs.writeSync(fd, 'Hello, world!\n');
      } finally {
        fs.closeSync(fd);
      }
    } catch (err) {
      // EPIPE is possible when the reader has already closed on an error.
      if (err.code !== 'EPIPE') {
        facts.writerErrors.push(errorFact(err));
      }
    }
  }, 30);
  writerTimer.unref();
  let client;
  try {
    const port = await listen(srv);
    client = impl.connect(`http://127.0.0.1:${port}`);
    client.on('error', (err) => facts.errors.push(`client:${errorFact(err)}`));
    const observed = await observe(client);
    return JSON.parse(JSON.stringify({
      statCheck: facts.statCheck,
      onError: facts.onError === undefined ? null : facts.onError,
      writerErrors: facts.writerErrors,
      headers: observed.headers,
      body: observed.body,
      end: observed.end,
      close: observed.close,
      errors: [...facts.errors, ...observed.errors.map((e) => `req:${JSON.stringify(e)}`)]
    }));
  } finally {
    clearTimeout(writerTimer);
    if (client) {
      client.destroy();
    }
    await closeServer(srv);
    fs.rmSync(dir, { recursive: true, force: true });
  }
}

test('upstream respondWithFile: a FIFO is streamed without statCheck refusal', async (t) => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'h2-up-rwithpipe-'));
  const pipe = path.join(dir, 'pipe');
  const made = spawnSync('mkfifo', [pipe], { timeout: 2000 });
  if (made.error || made.status !== 0 || !fs.existsSync(pipe)) {
    fs.rmSync(dir, { recursive: true, force: true });
    t.skip('mkfifo is not available');
    return;
  }
  const native = await arm(http2, dir, pipe);
  fs.rmSync(dir, { recursive: true, force: true });
  fs.mkdirSync(dir);
  const created = spawnSync('mkfifo', [pipe], { timeout: 2000 });
  assert.strictEqual(created.status, 0, 'the second FIFO must be created');
  const ours = await arm(h2lean, dir, pipe);
  const expected = {
    statCheck: {
      isFile: false,
      headers: { 'content-type': 'text/plain', ':status': 200 }
    },
    onError: null,
    writerErrors: [],
    headers: { ':status': 200, 'content-type': 'text/plain' },
    body: 'Hello, world!\n',
    end: true,
    close: true,
    errors: []
  };
  assert.deepStrictEqual(native, expected,
    'the FIFO response was read off the running node binary');
  assert.deepStrictEqual(ours, native);
});

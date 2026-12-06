// Port of node's `test/parallel/test-http2-respond-file-error-pipe-offset.js`
// at nodejs/node SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: respondWithFile() is given a FIFO and options.offset;
// because the stat is not a regular file the seek options are refused with
// ERR_HTTP2_SEND_FILE_NOSEEK through options.onError, statCheck is not called
// and the application answers 404. A writer is opened on the FIFO so the
// server's open() can complete; EPIPE from that writer is tolerated because
// the refusal may close the read end before the write finishes.
//
// Adaptations: node's common/tmpdir, hasCrypto and isWindows gates, expectsError
// and mustCall/mustNotCall are replaced by a generated temporary directory,
// recorded facts and a skip when mkfifo is not installed. The child process is
// a bounded spawnSync with a timeout; the FIFO writer is an asynchronous open
// with an error sink and no references held after the test. `localhost`
// becomes a loopback port, the generated `date` header is stripped from the
// response block, clients are destroyed and servers closed in finally.
//
// Node values pinned (read off the running v26.12.1 binary with
// out/probe-respond-file.js): onError receives Error/ERR_HTTP2_SEND_FILE_NOSEEK
// with message "Offset or length can only be specified for regular files",
// statCheck is not called, the client sees :status 404, an empty body, 'end'
// and 'close', and no error events fire on either side. h2lean recorded the
// same facts in the same session.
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
    const timer = setTimeout(() => reject(new Error('timeout: noseek response')), 6000);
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
  const facts = { errors: [] };
  const srv = impl.createServer();
  srv.on('error', (err) => facts.errors.push(`server:${errorFact(err)}`));
  srv.on('stream', (stream) => {
    stream.on('error', (err) => facts.errors.push(`stream:${errorFact(err)}`));
    stream.respondWithFile(pipe, { 'content-type': 'text/plain' }, {
      offset: 10,
      onError(err) {
        facts.onError = errorFact(err);
        stream.respond({ ':status': 404 });
        stream.end();
      },
      statCheck() {
        facts.statCheckCalled = true;
      }
    });
  });
  // The reader of a FIFO blocks until a writer arrives; open one shortly after
  // the request starts. A refusal can close the read end first, so EPIPE is
  // not a failure and must not become an uncaught late error.
  const writerTimer = setTimeout(() => {
    fs.open(pipe, 'w', (err, fd) => {
      if (err) {
        return;
      }
      fs.write(fd, 'Hello, world!\n', () => fs.close(fd, () => {}));
    });
  }, 20);
  writerTimer.unref();
  let client;
  try {
    const port = await listen(srv);
    client = impl.connect(`http://127.0.0.1:${port}`);
    client.on('error', (err) => facts.errors.push(`client:${errorFact(err)}`));
    const observed = await observe(client);
    return JSON.parse(JSON.stringify({
      onError: facts.onError,
      statCheckCalled: facts.statCheckCalled === true,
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

test('upstream respondWithFile: an offset on a FIFO is refused with NOSEEK', async (t) => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'h2-up-rpipe-'));
  const pipe = path.join(dir, 'pipe');
  const made = spawnSync('mkfifo', [pipe], { timeout: 2000 });
  if (made.error || made.status !== 0 || !fs.existsSync(pipe)) {
    fs.rmSync(dir, { recursive: true, force: true });
    t.skip('mkfifo is not available');
    return;
  }
  const native = await arm(http2, dir, pipe);
  // The FIFO is consumed by the first arm; make a fresh one for the h2lean arm.
  fs.rmSync(dir, { recursive: true, force: true });
  fs.mkdirSync(dir);
  const created = spawnSync('mkfifo', [pipe], { timeout: 2000 });
  assert.strictEqual(created.status, 0, 'the second FIFO must be created');
  const ours = await arm(h2lean, dir, pipe);
  const expected = {
    onError: {
      name: 'Error',
      code: 'ERR_HTTP2_SEND_FILE_NOSEEK',
      message: 'Offset or length can only be specified for regular files'
    },
    statCheckCalled: false,
    headers: { ':status': 404 },
    body: '',
    end: true,
    close: true,
    errors: []
  };
  assert.deepStrictEqual(native, expected,
    'the non-regular-file refusal was read off the running node binary');
  assert.deepStrictEqual(ours, native);
});

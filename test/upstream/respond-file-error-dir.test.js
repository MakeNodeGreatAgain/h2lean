// Port of node's `test/parallel/test-http2-respond-file-error-dir.js` at
// nodejs/node SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: respondWithFile() is given a directory. Instead of an
// open error, options.onError receives ERR_HTTP2_SEND_FILE
// "Directories cannot be sent"; statCheck must not be called, and the handler
// answers 404 with no body. It pins the directory check on the file-pump path
// separately from the missing-file path of the sibling port.
//
// Adaptations: node's process.cwd() directory and fixtures/ are replaced by a
// generated temporary directory; mustCall/mustNotCall and expectsError become
// recorded facts, `localhost` becomes a loopback port and the generated `date`
// header is stripped from the observed response block. Clients are the impl
// under test on both arms. All clients are destroyed, servers closed and the
// directory removed in finally; error events go through sinks and the wait is
// bounded.
//
// Node values pinned (read off the running v26.12.1 binary with
// out/probe-respond-file.js): onError receives Error/ERR_HTTP2_SEND_FILE with
// message "Directories cannot be sent"; statCheck is not called; the client
// sees :status 404, an empty body, 'end' and 'close', with no error events on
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

function errorFact(err) {
  return err === null || err === undefined ? null : {
    name: err.name, code: err.code, message: err.message
  };
}

function observe(client) {
  return new Promise((resolve, reject) => {
    const facts = { headers: null, body: '', end: false, close: false, errors: [] };
    const req = client.request();
    const timer = setTimeout(() => reject(new Error('timeout: directory response')), 6000);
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
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'h2-up-rdir-'));
  const facts = { errors: [] };
  const srv = impl.createServer();
  srv.on('error', (err) => facts.errors.push(`server:${errorFact(err)}`));
  srv.on('stream', (stream) => {
    stream.on('error', (err) => facts.errors.push(`stream:${errorFact(err)}`));
    stream.respondWithFile(dir, { 'content-type': 'text/plain' }, {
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
    if (client) {
      client.destroy();
    }
    await closeServer(srv);
    fs.rmSync(dir, { recursive: true, force: true });
  }
}

test('upstream respondWithFile: a directory is refused before statCheck', async () => {
  const native = await arm(http2);
  const ours = await arm(h2lean);
  const expected = {
    onError: {
      name: 'Error', code: 'ERR_HTTP2_SEND_FILE', message: 'Directories cannot be sent'
    },
    statCheckCalled: false,
    headers: { ':status': 404 },
    body: '',
    end: true,
    close: true,
    errors: []
  };
  assert.deepStrictEqual(native, expected,
    'the directory refusal was read off the running node binary');
  assert.deepStrictEqual(ours, native);
});

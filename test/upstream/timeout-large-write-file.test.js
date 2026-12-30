// Port of node's `test/sequential/test-http2-timeout-large-write-file.js` (CONTRIBUTING.md
// §1: the upstream file is a scenario source, node's measured value is the expectation).
//
// Upstream's single block: a 3 MB file leaves through respondWithFD() to a client with a
// 65535-octet initial window, and the client pauses reading for longer than the server
// timeout once 500 KB have arrived, in cycles, until the file is done. The server has a
// 500 ms timeout and asserts on every 'timeout' event that data was not still flowing --
// the timeout must never fire while the backing stream is mid-write, because the
// in-flight response is what the timer is measuring against. The client is node's on
// both arms because the server's timeout-vs-write interaction is what is under test.
//
// Adaptations: the file is written into a per-run temp directory instead of the shared
// tmpdir fixture; the TLS pair comes from test/fixtures-tls.js (node's agent1 pair is
// not available here; the client connects with rejectUnauthorized:false exactly as
// upstream does); the mustCallAtLeast(0) semantics become facts recorded outside the
// 'timeout' handler (asserting inside an emitter callback can escape the test's
// promise); platformTimeout is 1:1 (the multipliers apply to slow CI platforms,
// not to this run). Per-arm state is local to arm() so the two arms never share it,
// and the client exchange is behind a guard timer with bounded teardown.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const h2lean = require('../../index');
const certificates = require('../fixtures-tls');
const { closeServer } = require('../diff-harness');

const writeSize = 3000000;
const minReadSize = 500000;
const serverTimeout = 500;
const content = Buffer.alloc(writeSize, 0x44);

async function arm(serverLib) {
  let offsetTimeout = 100;
  let didReceiveData = false;
  const facts = { timeouts: 0, timeoutWhileData: 0, pauses: 0, totalReceived: 0 };
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'h2-up-tlw-'));
  const filepath = path.join(dir, 'http2-large-write.tmp');
  fs.writeFileSync(filepath, content);
  const fd = fs.openSync(filepath, 'r');
  const { key, cert } = certificates();
  const server = serverLib.createSecureServer({
    key,
    cert
  });
  server.on('stream', (stream) => {
    stream.respondWithFD(fd, {
      'content-type': 'application/octet-stream',
      'content-length': content.length.toString(),
      'vary': 'Accept-Encoding'
    });
    stream.end();
  });
  server.setTimeout(serverTimeout);
  server.on('timeout', () => {
    facts.timeouts++;
    if (didReceiveData) {
      facts.timeoutWhileData++;
    }
  });
  const port = await new Promise((resolve, reject) => {
    server.listen(0, '127.0.0.1', () => resolve(server.address().port));
    server.once('error', reject);
  });
  let client;
  const resumeTimers = new Set();
  try {
    await new Promise((resolve, reject) => {
      client = http2.connect(`https://localhost:${port}`, {
        rejectUnauthorized: false,
        settings: { initialWindowSize: 65535 }
      });
      client.on('error', reject);
      const timer = setTimeout(() => {
        client.destroy();
        reject(new Error('timeout: large write'));
      }, 10000);
      const clear = () => clearTimeout(timer);
      const req = client.request({ ':path': '/' });
      req.end();
      const resume = () => {
        facts.pauses++;
        req.resume();
      };
      let receivedBufferLength = 0;
      let firstReceivedAt;
      req.on('data', (buf) => {
        if (receivedBufferLength === 0) {
          didReceiveData = false;
          firstReceivedAt = Date.now();
        }
        receivedBufferLength += buf.length;
        facts.totalReceived += buf.length;
        if (receivedBufferLength >= minReadSize &&
            receivedBufferLength < writeSize) {
          didReceiveData = true;
          receivedBufferLength = 0;
          req.pause();
          const t = setTimeout(
            () => {
              resumeTimers.delete(t);
              resume();
            },
            serverTimeout + offsetTimeout - (Date.now() - firstReceivedAt)
          );
          resumeTimers.add(t);
          offsetTimeout = 0;
        }
      });
      req.on('end', () => {
        clear();
        client.close();
        resolve();
      });
      req.on('error', (err) => {
        clear();
        reject(err);
      });
    });
  } finally {
    for (const t of resumeTimers) {
      clearTimeout(t);
    }
    resumeTimers.clear();
    client.destroy();
    await closeServer(server);
    fs.closeSync(fd);
    fs.rmSync(dir, { recursive: true, force: true });
  }
  return facts;
}

test('upstream: a large write outlives the server timeout without firing it', async () => {
  const native = await arm(http2);
  const ours = await arm(h2lean);
  // Read off the running node v26.15.0 binary: no timeout in any pause cycle,
  // all 3000000 bytes delivered, five 500 KB pause cycles.
  assert.deepStrictEqual(native, {
    timeouts: 0, timeoutWhileData: 0, pauses: 5, totalReceived: writeSize
  });
  assert.deepStrictEqual(ours, native);
});

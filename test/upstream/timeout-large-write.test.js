// Port of node's `test/parallel/test-http2-timeout-large-write.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream's single block: a secure server writes a 3 MB buffer with `stream.write()`
// and ends the stream, with a 500 ms timeout on both the stream and the server. The
// client reads 500 KB at a time and then pauses for longer than the timeout before
// resuming. Neither timeout handler may fire while data is paused: a long write must
// keep the backing stream alive rather than look idle to the session timer.
//
// Adaptations: `common`, `common.mustCall`, `common.mustCallAtLeast` and
// `common.platformTimeout` are replaced by `node:test`, recorded facts and literal
// sub-second values; the agent1 certificate pair comes from `test/fixtures-tls.js`.
// The client is pinned to `node:http2` on both arms because the server's
// timeout-vs-write interaction is what is under test. Every client is closed on
// 'end', the server is closed in `finally` via `closeServer()`, and the wait is
// bounded. No `date` header takes part in the comparison.
//
// Node values pinned (read off the running v26.12.1 binary with
// out/probe-lz-timeout.js, three rounds): 3000000 bytes received, 'end' observed,
// no errors, zero server and stream timeouts, and no timeout while data was paused.
// h2lean now applies node's write-in-progress guard and reports the same facts.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const certificates = require('../fixtures-tls');
const { closeServer } = require('../diff-harness');

const WRITE_SIZE = 3000000;
const MIN_READ_SIZE = 500000;
const SERVER_TIMEOUT = 500;

async function arm(serverLib) {
  const { key, cert } = certificates();
  const server = serverLib.createSecureServer({ key, cert });
  const facts = {
    serverTimeouts: 0,
    streamTimeouts: 0,
    flowingAtTimeout: false,
    bytes: 0,
    ended: false,
    errors: []
  };
  let didReceiveData = false;
  let offsetTimeout = 100;

  server.on('error', (err) => facts.errors.push(`server:${err.code || err.message}`));
  server.on('stream', (stream) => {
    const content = Buffer.alloc(WRITE_SIZE, 0x44);
    stream.respond({
      'Content-Type': 'application/octet-stream',
      'Content-Length': content.length.toString(),
      'Vary': 'Accept-Encoding'
    });
    stream.on('error', (err) => facts.errors.push(`stream:${err.code || err.message}`));
    stream.setTimeout(SERVER_TIMEOUT);
    stream.on('timeout', () => {
      facts.streamTimeouts++;
      if (didReceiveData) {
        facts.flowingAtTimeout = true;
      }
    });
    stream.write(content);
    stream.end();
  });
  server.setTimeout(SERVER_TIMEOUT);
  server.on('timeout', () => {
    facts.serverTimeouts++;
    if (didReceiveData) {
      facts.flowingAtTimeout = true;
    }
  });

  await new Promise((resolve, reject) => {
    server.listen(0, '127.0.0.1', resolve);
    server.once('error', reject);
  });
  const port = server.address().port;
  try {
    await new Promise((resolve, reject) => {
      const client = http2.connect(`https://localhost:${port}`, {
        rejectUnauthorized: false,
        settings: { initialWindowSize: 65535 }
      });
      client.on('error', (err) => facts.errors.push(`client:${err.code || err.message}`));
      const req = client.request({ ':path': '/' });
      req.end();
      const resume = () => req.resume();
      let received = 0;
      let firstReceivedAt;
      let settled = false;
      const done = () => {
        if (settled) {
          return;
        }
        settled = true;
        clearTimeout(guard);
        client.close();
        resolve();
      };
      req.on('data', (chunk) => {
        if (received === 0) {
          didReceiveData = false;
          firstReceivedAt = Date.now();
        }
        received += chunk.length;
        facts.bytes += chunk.length;
        if (received >= MIN_READ_SIZE && received < WRITE_SIZE) {
          didReceiveData = true;
          received = 0;
          req.pause();
          setTimeout(resume,
            SERVER_TIMEOUT + offsetTimeout - (Date.now() - firstReceivedAt)).unref();
          offsetTimeout = 0;
        }
      });
      req.on('end', () => {
        facts.ended = true;
        done();
      });
      req.on('error', reject);
      const guard = setTimeout(() => reject(new Error('bounded wait: timeout-large-write')), 10000);
      guard.unref();
    });
    return facts;
  } finally {
    await closeServer(server);
  }
}

test('upstream timeout-large-write: a long write outlives the server timeout', async () => {
  const native = await arm(http2);
  const ours = await arm(h2lean);
  const shared = (fact) => ({ bytes: fact.bytes, ended: fact.ended, errors: fact.errors });

  assert.deepStrictEqual(shared(native), { bytes: 3000000, ended: true, errors: [] },
    'the completed transfer was read off the running node v26.12.1 binary');
  assert.deepStrictEqual(shared(ours), shared(native));

  // The timeout must not fire while data is paused: the write-in-progress
  // guard in callTimeout (core.js:2622) is now on both stacks. On h2lean the
  // guard reads _dataSentBytes, so DATA released on credit by _release()
  // (Http2ServerSession.js) must advance it too, not just sendData()'s first
  // window. Before that accounting was added the session fired one spurious
  // timeout in 6/12 runs on v22 and none afterwards.
  assert.strictEqual(native.flowingAtTimeout, false);
  assert.strictEqual(native.serverTimeouts, 0);
  assert.strictEqual(native.streamTimeouts, 0);
  assert.deepStrictEqual(ours.flowingAtTimeout, native.flowingAtTimeout);
  assert.deepStrictEqual(ours.serverTimeouts, native.serverTimeouts);
  assert.deepStrictEqual(ours.streamTimeouts, native.streamTimeouts);
});

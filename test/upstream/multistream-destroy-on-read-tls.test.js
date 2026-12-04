// Port of node's `test/parallel/test-http2-multistream-destroy-on-read-tls.js`
// at nodejs/node SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: an HTTP/2 over TLS server opens ten streams and, from each
// one, writes a 10 KiB chunk and rewrites on every 'drain'. A client requests
// the ten paths and destroys each stream as soon as its first DATA chunk
// arrives. The regression being covered is that destroying a server stream
// while it is still being read must not tear the session down or leak an
// unhandled error: all ten first chunks must arrive and all ten destroys must
// be safe.
//
// Adaptations: `common`, `common.hasCrypto`, `common.mustCall` and node's
// fixture key/certificate reader are replaced by recorded facts and the
// repository's generated certificate pair; the `servername: 'agent2'` fixture
// name becomes 'localhost', which matches the generated certificate's SAN.
// The countdown in the client's 'data' callback is replaced by a bounded poll
// that settles when all ten streams have been destroyed. The write loop skips
// destroyed streams so teardown is explicit. Both arms run the same script
// against their own server and client; every client is destroyed and every
// server closed in a finally block, and all error channels are sinks. The
// generated `date` response header is not involved: no headers are resent.
// LIMITATION: the exact number of rewrite iterations is a scheduling property
// (measured 10 on node, 14 on h2lean) and is deliberately not pinned.
//
// Node values pinned (read off the running v26.12.1 binary with scratch probe
// out/probe-api-multistream-destroy-on-read-tls.js, repeated three times): the
// server sees the paths /a through /j exactly once each, the client receives a
// first DATA chunk on all ten streams and destroys all ten, and no client,
// stream, session or server error events occur. h2lean produced the same paths,
// counts and empty error lists on all three runs.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const certificates = require('../fixtures-tls');
const { listen, closeServer } = require('../diff-harness');

const NAMES = ['a', 'b', 'c', 'd', 'e', 'f', 'g', 'h', 'i', 'j'];

async function arm(impl) {
  const facts = {
    paths: [], firstData: 0, destroyed: 0, clientErrors: [],
    streamErrors: [], sessionErrors: [], serverErrors: []
  };
  const { key, cert } = certificates();
  const srv = impl.createSecureServer({ key, cert });
  srv.on('error', (err) => facts.serverErrors.push(err.code || err.message));
  srv.on('session', (session) => {
    session.on('error', (err) => facts.sessionErrors.push(err.code || err.message));
  });
  srv.on('stream', (stream, headers) => {
    facts.paths.push(headers[':path']);
    stream.on('error', (err) => facts.streamErrors.push(err.code || err.message));
    const write = () => {
      if (stream.destroyed) {
        return;
      }
      stream.write('a'.repeat(10240));
      stream.once('drain', write);
    };
    write();
  });
  let client;
  try {
    const port = await listen(srv);
    client = impl.connect(`https://localhost:${port}`, { ca: cert, servername: 'localhost' });
    client.on('error', (err) => facts.clientErrors.push(err.code || err.message));
    await new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error('timeout: stream destroys')), 6000);
      const poll = setInterval(() => {
        if (facts.destroyed === NAMES.length) {
          clearInterval(poll);
          clearTimeout(timer);
          resolve();
        }
      }, 10);
      poll.unref();
      for (const entry of NAMES) {
        const stream = client.request({ ':path': `/${entry}` });
        stream.on('error', (err) => facts.clientErrors.push(err.code || err.message));
        stream.once('data', () => {
          facts.firstData++;
          stream.destroy();
          facts.destroyed++;
        });
      }
    });
    await new Promise((resolve) => setTimeout(resolve, 50));
  } finally {
    if (client) {
      client.destroy();
    }
    await closeServer(srv);
  }
  facts.paths.sort();
  return facts;
}

test('upstream multistream-destroy-on-read-tls: ten streams are destroyed safely', async () => {
  const native = await arm(http2);
  const ours = await arm(h2lean);
  const paths = NAMES.map((entry) => `/${entry}`);
  assert.deepStrictEqual(native, {
    paths, firstData: 10, destroyed: 10,
    clientErrors: [], streamErrors: [], sessionErrors: [], serverErrors: []
  }, 'the paths, first-chunk counts and empty error lists were read off the running node binary');
  assert.deepStrictEqual(ours, native);
});

// Port of node's `test/parallel/test-http2-write-callbacks.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: each side writes 'abc' with a callback that ends its
// stream with 'xyz', and each side reads its peer's bytes and expects 'abcxyz'
// on 'end'. The callbacks are the point: the second write must happen from the
// first write's callback, not from the caller's turn of the loop.
//
// Adaptations: `common`, `common.mustCall`, `common.hasCrypto` and the inline
// assert.strictEqual calls are replaced with recorded event and chunk facts;
// the server uses the public 'stream' API exactly as upstream does. Both arms
// run the same client/server script, resolve on the client stream's 'close'
// event behind a bounded timer, install error sinks on every stream and session
// and destroy the client and close the server in finally. No generated header
// is part of the comparison.
//
// Node values pinned (read off the running v26.12.1 binary with scratch probe
// out/probe-up-writecb.js, four rounds): both write() calls return true, both
// callbacks run before either 'end', each side receives the two chunks
// ['abc', 'xyz'] with no errors, and all six events are present. The cross-side
// order was stable in those four idle rounds but inverted under full-suite load,
// so events are sorted before comparison. The callback invariant is still proven
// by the presence of both *-write-cb events and the abcxyz chunks.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

async function arm(impl) {
  const facts = { events: [], chunks: { server: [], client: [] }, errors: [] };
  const srv = impl.createServer();
  srv.on('error', (err) => facts.errors.push(`server:${err.code || err.message}`));
  srv.on('session', (session) => {
    session.on('error', (err) => facts.errors.push(`session:${err.code || err.message}`));
  });
  srv.on('stream', (stream) => {
    stream.on('error', (err) => facts.errors.push(`server-stream:${err.code || err.message}`));
    facts.events.push(`server-write-return:${stream.write('abc', () => {
      facts.events.push('server-write-cb');
      stream.end('xyz');
    })}`);
    stream.setEncoding('utf8');
    stream.on('data', (chunk) => facts.chunks.server.push(chunk));
    stream.on('end', () => facts.events.push(`server-end:${facts.chunks.server.join('')}`));
  });
  const port = await listen(srv);
  const client = impl.connect(`http://127.0.0.1:${port}`);
  client.on('error', (err) => facts.errors.push(`client:${err.code || err.message}`));
  try {
    await new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error('timeout: close')), 6000);
      client.once('connect', () => {
        const req = client.request({ ':method': 'POST' });
        req.on('error', reject);
        facts.events.push(`client-write-return:${req.write('abc', () => {
          facts.events.push('client-write-cb');
          req.end('xyz');
        })}`);
        req.setEncoding('utf8');
        req.on('data', (chunk) => facts.chunks.client.push(chunk));
        req.on('end', () => facts.events.push(`client-end:${facts.chunks.client.join('')}`));
        req.once('close', () => {
          clearTimeout(timer);
          resolve();
        });
      });
    });
    // Cross-side order is a scheduling race under load (see header); normalize
    // to the set of events so the callback/chunk invariant is what is pinned.
    facts.events.sort();
    return facts;
  } finally {
    client.destroy();
    await closeServer(srv);
  }
}

test('upstream write callbacks: both write callbacks end their stream', async () => {
  const native = await arm(http2);
  const ours = await arm(h2lean);
  const expected = {
    events: [
      'client-end:abcxyz',
      'client-write-cb',
      'client-write-return:true',
      'server-end:abcxyz',
      'server-write-cb',
      'server-write-return:true'
    ],
    chunks: { server: ['abc', 'xyz'], client: ['abc', 'xyz'] },
    errors: []
  };
  assert.deepStrictEqual(native, expected,
    'the callback order and echoed bytes were read off the running node binary');
  assert.deepStrictEqual(ours, expected);
});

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
// Node values pinned (read off the running v26.15.0 binary): both write() calls
// return true, both callbacks run, each side receives the two chunks
// ['abc', 'xyz'] with no errors, and all six events are present. Cross-side
// *causal* order is asserted as a partial order instead of sorting the array:
// the server handler starts after the client's write, and each side's 'end'
// depends on the peer's write callback. The one relative order left unpinned is
// server-write-cb vs server-end: on node v26.15.0 all 8 measured rounds put
// server-end first (server's write callback is deferred until the DATA is
// flushed), while h2lean's 8 rounds put server-write-cb first. That scheduling
// divergence is not a protocol violation and is reported separately.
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
    return facts;
  } finally {
    client.destroy();
    await closeServer(srv);
  }
}

// Every name in `sequence` must appear in `events`, strictly in that order.
function assertOrder(events, sequence, label) {
  const positions = sequence.map((name) => {
    const at = events.indexOf(name);
    assert.notStrictEqual(at, -1, `${label}: missing ${name}: ${events.join(' | ')}`);
    return at;
  });
  for (let i = 1; i < positions.length; i++) {
    assert.ok(positions[i - 1] < positions[i],
      `${label}: ${sequence[i - 1]} must precede ${sequence[i]}: ${events.join(' | ')}`);
  }
}

test('upstream write callbacks: both write callbacks end their stream', async () => {
  const native = await arm(http2);
  const ours = await arm(h2lean);
  const expected = {
    chunks: { server: ['abc', 'xyz'], client: ['abc', 'xyz'] },
    errors: []
  };
  for (const [name, arm] of [['node', native], ['h2lean', ours]]) {
    assert.deepStrictEqual({ chunks: arm.chunks, errors: arm.errors }, expected,
      `${name}: the echoed bytes were read off the running node binary`);
    assert.strictEqual(arm.events.length, 6, `${name}: ${arm.events.join(' | ')}`);
    // Per-side order: a write returns, its callback runs, and that side ends.
    assertOrder(arm.events, [
      'client-write-return:true', 'client-write-cb', 'client-end:abcxyz'
    ], name);
    assertOrder(arm.events, [
      'server-write-return:true', 'server-write-cb'
    ], name);
    assertOrder(arm.events, [
      'server-write-return:true', 'server-end:abcxyz'
    ], name);
    // Cross-side causality, preserved rather than sorted away.
    assertOrder(arm.events, [
      'client-write-return:true', 'server-write-return:true'
    ], name);
    assertOrder(arm.events, [
      'client-write-cb', 'server-end:abcxyz'
    ], name);
    assertOrder(arm.events, [
      'server-write-cb', 'client-end:abcxyz'
    ], name);
  }
});

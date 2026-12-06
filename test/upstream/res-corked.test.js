// Port of node's `test/parallel/test-http2-res-corked.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: a compat (req, res) handler writes four 1024-byte chunks,
// corking once after each write and then uncorking four times, checking
// writableCorked at every step; the client expects two 'data' events and an
// 'end'. The scenario pins the compat response's delegation of cork/uncork to
// its wrapped stream and the resulting wire coalescing.
//
// Adaptations: `common.mustCall` becomes recorded facts; the upstream close in
// the end callback becomes client.destroy() plus closeServer() in a finally
// block, with error sinks and a bounded wait. Only the body is compared, so the
// generated `date` header is out of scope. The probe is out/probe-upstream-ten.js
// (mode corked).
//
// Node values pinned (read off the running v26.12.1 binary): writableCorked runs
// 0,1,2,3,4,3,2,1,0; all four write() calls return true; the client receives
// [1024, 3072] bytes in two data events, totalling 4096. h2lean matches the
// counts, the write returns and the total, but delivers [1024,1024,1024,1024]:
// its stream cork is a counting stub rather than Writable's deferred flush
// (test/cork-parity.test.js). That is pinned below as a KNOWN DIVERGENCE.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

async function arm(impl) {
  const facts = { cork: [], writeReturns: [], chunks: [], errors: [] };
  const srv = impl.createServer((req, res) => {
    req.resume();
    res.on('error', () => {});
    const snap = (step) => facts.cork.push([step, res.writableCorked]);
    snap('start');
    const block = Buffer.from('1'.repeat(1024));
    facts.writeReturns.push(res.write(block));
    res.cork(); snap('cork1');
    facts.writeReturns.push(res.write(block));
    res.cork(); snap('cork2');
    facts.writeReturns.push(res.write(block));
    res.cork(); snap('cork3');
    facts.writeReturns.push(res.write(block));
    res.cork(); snap('cork4');
    res.uncork(); snap('uncork1');
    res.uncork(); snap('uncork2');
    res.uncork(); snap('uncork3');
    res.uncork(); snap('uncork4');
    res.end();
  });
  srv.on('error', (err) => facts.errors.push(`server:${err.code || err.message}`));
  let client;
  try {
    const port = await listen(srv);
    client = impl.connect(`http://127.0.0.1:${port}`);
    client.on('error', (err) => facts.errors.push(`client:${err.code || err.message}`));
    await new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error('timeout: corked response')), 4000);
      const req = client.request();
      req.on('data', (chunk) => facts.chunks.push(chunk.length));
      req.on('end', () => {
        clearTimeout(timer);
        resolve();
      });
      req.on('error', () => {});
    });
    return facts;
  } finally {
    if (client) {
      client.destroy();
    }
    await closeServer(srv);
  }
}

test('upstream res.cork(): counts, write returns and delivered bytes', async () => {
  const native = await arm(http2);
  const ours = await arm(h2lean);
  const counts = [
    ['start', 0], ['cork1', 1], ['cork2', 2], ['cork3', 3], ['cork4', 4],
    ['uncork1', 3], ['uncork2', 2], ['uncork3', 1], ['uncork4', 0]
  ];
  const shared = (facts) => ({
    cork: facts.cork,
    writeReturns: facts.writeReturns,
    total: facts.chunks.reduce((a, b) => a + b, 0),
    errors: facts.errors
  });
  const expected = {
    cork: counts,
    writeReturns: [true, true, true, true],
    total: 4096,
    errors: []
  };
  assert.deepStrictEqual(shared(native), expected,
    'the cork counts and delivery were read off the running node binary');
  assert.deepStrictEqual(shared(ours), expected);
  assert.deepStrictEqual(native.chunks, [1024, 3072]);

  // KNOWN DIVERGENCE: node's Writable flushes the three corked writes as one
  // DATA frame; h2lean's counting stub sends each write separately.
  assert.deepStrictEqual(ours.chunks, [1024, 1024, 1024, 1024]);
  assert.notDeepStrictEqual(ours.chunks, native.chunks);
});

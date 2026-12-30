// Actual bytes deferred by client stream cork()/uncork(), not just the writableCorked
// counter (test/client/client-stream-surface.test.js:475 checks only the count).
// The server arm is fixed to node:http2 so only the client arm varies. Both verdicts
// were measured live against node v26.15.0 in the same session:
//   * node's client stream extends Duplex (internal/http2/core.js:2128): while corked
//     it buffers write() in the Writable state (writableLength 3, no peer DATA until
//     uncork reaches 0), then flushes 'AAA' and finally 'AAABBB'.
//   * h2lean's client stream is a hand-written Stream (lib/Http2Stream.js header):
//     cork()/uncork() count, but write() puts 'AAA' on the wire immediately.
//     This is the client-side twin of the server KNOWN DIVERGENCE pinned in
//     test/cork-parity.test.js.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

const DEADLINE = 2000;
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

function waitUntil(fn, what) {
  return new Promise((resolve, reject) => {
    const started = Date.now();
    const tick = () => {
      if (fn()) {
        resolve();
        return;
      }
      if (Date.now() - started > DEADLINE) {
        reject(new Error(`deadline waiting for ${what}`));
        return;
      }
      setTimeout(tick, 5);
    };
    tick();
  });
}

// The fixed node:http2 server reports what its stream actually received.
async function driveCork(clientImpl, t) {
  let got = '';
  let onStream;
  const streamSeen = new Promise((r) => {
    onStream = r;
  });
  const srv = http2.createServer();
  srv.on('stream', (stream) => {
    stream.on('error', () => {});
    stream.on('data', (d) => {
      got += d.toString('latin1');
    });
    stream.on('end', () => {
      stream.respond({ ':status': 200 });
      stream.end('ok');
    });
    onStream();
  });
  const port = await listen(srv);
  const client = clientImpl.connect(`http://127.0.0.1:${port}`);
  client.on('error', () => {});
  t.after(async () => {
    client.destroy();
    for (const s of [...(srv.sessions || [])]) {
      s.destroy();
    }
    await closeServer(srv);
  });

  const req = client.request({ ':method': 'POST', ':path': '/cork' });
  req.on('error', () => {});
  req.setEncoding('latin1');
  await Promise.race([
    streamSeen,
    sleep(DEADLINE).then(() => {
      throw new Error('server stream never arrived');
    })
  ]);

  const timeline = [];
  const snap = (step) => timeline.push({
    step,
    corked: req.writableCorked,
    len: req.writableLength,
    got
  });
  req.cork();
  req.cork();
  req.write('AAA');
  snap('corked2');
  // Give any un-deferred bytes time to cross the loopback before snapshotting.
  await sleep(60);
  snap('corked2-later');
  req.uncork();
  await sleep(60);
  snap('corked1');
  req.uncork();
  await waitUntil(() => got.length >= 3, 'AAA after final uncork');
  snap('corked0');
  req.end('BBB');
  await waitUntil(() => got === 'AAABBB', 'final body');
  return { timeline, finalGot: got };
}

test('node client defers DATA while corked and flushes when uncork reaches 0', async (t) => {
  const { timeline, finalGot } = await driveCork(http2, t);
  assert.strictEqual(timeline[0].corked, 2, 'two corks counted');
  assert.strictEqual(timeline[0].len, 3, 'node buffers the corked write');
  assert.strictEqual(timeline[1].got, '', `node held DATA at corked=2: ${JSON.stringify(timeline)}`);
  assert.strictEqual(timeline[2].corked, 1, 'one uncork leaves one cork');
  assert.strictEqual(timeline[2].len, 3, 'DATA still buffered at corked=1');
  assert.strictEqual(timeline[2].got, '', `node held DATA at corked=1: ${JSON.stringify(timeline)}`);
  assert.strictEqual(timeline[3].corked, 0, 'second uncork releases the cork');
  assert.strictEqual(timeline[3].got, 'AAA', `node flushed at corked=0: ${JSON.stringify(timeline)}`);
  assert.strictEqual(finalGot, 'AAABBB', 'node delivered the complete body');
});

test('KNOWN DIVERGENCE: h2lean client counts corks but writes through', async (t) => {
  const { timeline, finalGot } = await driveCork(h2lean, t);
  assert.strictEqual(timeline[0].corked, 2, 'two corks counted');
  assert.strictEqual(timeline[0].len, 0, 'no Writable cork buffer');
  assert.strictEqual(timeline[1].got, 'AAA',
    `h2lean wrote through while corked=2: ${JSON.stringify(timeline)}`);
  assert.strictEqual(timeline[2].corked, 1, 'one uncork leaves one cork');
  assert.strictEqual(timeline[3].corked, 0, 'second uncork releases the cork');
  assert.strictEqual(finalGot, 'AAABBB', 'h2lean delivered the complete body');
});

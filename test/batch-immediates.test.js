// Pins the single setImmediate site h2lean routes through the batched pump:
// Http2ServerStream._maybeAutoClose's deferredAutoCloseNT on an unread upload.
// node defers that close one check phase; the pump coalesces our immediates into
// one generation, so the 'finish' -> 'end' -> 'close' order and the exactly-once
// firing must survive both the default route and the opt-in pump. The option is
// passed explicitly so the test is unchanged whether or not the suite gate sets
// H2LEAN_BATCH_IMMEDIATES.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const h2lean = require('../index');

const N = 4;
const BODY = Buffer.alloc(32768, 0x61);

function run(batched) {
  return new Promise((resolve, reject) => {
    const perStream = new Map();
    const server = h2lean.createServer({ batchImmediates: batched });
    server.on('error', reject);
    server.on('stream', (stream) => {
      const log = [];
      perStream.set(stream.id, log);
      for (const ev of ['finish', 'end', 'close']) {
        stream.on(ev, () => log.push(ev));
      }
      stream.on('error', () => {});
      // Answer on HEADERS, before the request body's END_STREAM arrives: the
      // unread-upload shape whose deferred auto-close is the routed site.
      stream.respond({ ':status': 200 }, { endStream: true });
    });
    server.listen(0, () => {
      const client = h2lean.connect(`http://127.0.0.1:${server.address().port}`);
      client.on('error', reject);
      let pending = N;
      const settled = () => {
        if (--pending === 0) {
          setTimeout(() => {
            client.destroy();
            server.close(() => resolve([...perStream.values()]));
          }, 30);
        }
      };
      for (let i = 0; i < N; i++) {
        const req = client.request({ ':method': 'POST' }, { endStream: false });
        req.on('error', () => {});
        req.on('response', () => {
          // The body reaches a stream whose read half the deferred close owns.
          setTimeout(() => req.end(BODY), 20);
        });
        req.on('close', settled);
      }
    });
  });
}

for (const batched of [false, true]) {
  test(`deferred auto-close fires once in order (batchImmediates=${batched})`, async () => {
    const traces = await run(batched);
    assert.strictEqual(traces.length, N);
    for (const log of traces) {
      assert.deepStrictEqual(log, ['finish', 'end', 'close']);
    }
  });
}

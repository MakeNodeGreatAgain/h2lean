// The timeouts of a request body that nobody drains. Written for h2lean's own
// behaviour, not a port: the node values below were measured on a live v26.14.0
// server in the same session, with the same arm and a 300 ms timeout on both the
// server and the stream.
//
//   * slow: a raw client puts 1000 octets on the wire every 100 ms and then goes
//     quiet. Each read refreshes both timers; one server and one stream timeout
//     fire after the last chunk, not during the transfer (measured 903 ms).
//   * paused: the stream reads one chunk and pauses past the deadline. One
//     server and one stream timeout fire while it is paused (measured 306 ms).
//   * stalled: HEADERS without END_STREAM and no DATA at all. The unread request
//     auto-closes the stream after the answer, so only the SERVER timeout fires
//     (measured 303 ms) -- a stalled connection is not immortal.
//
// A long response write with a paused reader is the opposite shape: node and
// h2lean fire neither timeout there (test/upstream/timeout-large-write.test.js).
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const net = require('node:net');
const http2 = require('node:http2');
const h2lean = require('../index');
const f = require('../lib/frames');
const { listen, closeServer } = require('./diff-harness');

const TIMEOUT = 300;

async function arm(impl, shape) {
  const facts = { serverTimeouts: 0, streamTimeouts: 0, errors: [] };
  const srv = impl.createServer();
  srv.on('error', (e) => facts.errors.push(`server:${e.code || e.message}`));
  srv.setTimeout(TIMEOUT);
  srv.on('timeout', () => {
    facts.serverTimeouts++;
  });
  srv.on('stream', (stream) => {
    stream.on('error', () => {});
    if (shape !== 'stalled') {
      stream.setTimeout(TIMEOUT);
      stream.on('timeout', () => {
        facts.streamTimeouts++;
      });
    }
    if (shape === 'paused') {
      stream.on('data', () => stream.pause());
    }
    stream.respond();
  });
  const port = await listen(srv);
  let sock = null;
  let client = null;
  try {
    if (shape === 'paused') {
      client = http2.connect(`http://127.0.0.1:${port}`);
      client.on('error', (e) => facts.errors.push(`client:${e.code || e.message}`));
      const req = client.request({ ':method': 'POST' });
      req.on('error', (e) => facts.errors.push(`req:${e.code || e.message}`));
      req.end(Buffer.alloc(3000000, 0x61));
      await new Promise((resolve) => {
        const timer = setTimeout(resolve, 3 * TIMEOUT + 200);
        timer.unref();
      });
    } else {
      await new Promise((resolve, reject) => {
        sock = net.connect(port, '127.0.0.1', () => {
          const block = Buffer.from([0x82, 0x84, 0x86, 0x01, 9,
            ...Buffer.from('localhost', 'latin1')]);
          const head = Buffer.alloc(f.HEADER_LEN);
          f.writeHeader(head, 0, block.length, f.HEADERS, f.F_END_HEADERS, 1);
          const settings = Buffer.alloc(f.HEADER_LEN);
          f.writeHeader(settings, 0, 0, f.SETTINGS, 0, 0);
          sock.write(Buffer.concat([f.PREFACE, settings, head, block]));
          if (shape === 'slow') {
            let sent = 0;
            const iv = setInterval(() => {
              const data = Buffer.alloc(1000, 0x62);
              const dh = Buffer.alloc(f.HEADER_LEN);
              f.writeHeader(dh, 0, data.length, f.DATA, 0, 1);
              sock.write(Buffer.concat([dh, data]));
              if (++sent === 6) {
                clearInterval(iv);
                setTimeout(resolve, 3 * TIMEOUT + 200);
              }
            }, 100);
          } else {
            setTimeout(resolve, 3 * TIMEOUT + 200);
          }
        });
        sock.on('error', reject);
      });
    }
    return facts;
  } finally {
    if (client) {
      client.destroy();
    }
    if (sock) {
      sock.destroy();
    }
    await closeServer(srv);
  }
}

for (const shape of ['slow', 'paused', 'stalled']) {
  test(`unread body (${shape}): the timeouts match node`, async () => {
    const native = await arm(http2, shape);
    const ours = await arm(h2lean, shape);
    // Read off the running node v26.14.0 binary with this same arm.
    const expected = shape === 'stalled'
      ? { serverTimeouts: 1, streamTimeouts: 0, errors: [] }
      : { serverTimeouts: 1, streamTimeouts: 1, errors: [] };
    assert.deepStrictEqual(native, expected);
    assert.deepStrictEqual(ours, expected);
  });
}

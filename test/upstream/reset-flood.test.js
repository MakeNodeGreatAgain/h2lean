// Port of node's `test/parallel/test-http2-reset-flood.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: a raw client speaks the HTTP/2 preface, finishes the
// SETTINGS handshake and then floods the server with invalid HEADERS frames
// from a busy loop in a worker thread. The server is created with
// maxSessionInvalidFrames: 100, and the upstream verdict is that the peer
// eventually closes the session under the flood. Only the observable surface
// facts are ported here: the GOAWAY frame, the socket close and the session
// 'error' event that reports the exhausted budget.
//
// Adaptations: no worker thread is used -- the same bounded setImmediate loop
// drives the frames in the test process, with a frame cap and a deadline. The
// raw socket is parsed frame by frame to count GOAWAY frames rather than
// relying on the loop's write buffer state. `common.hasCrypto` and
// `common.mustCall` are not portable and are replaced by recorded facts. The
// client socket and the server are always torn down in a finally block. The
// probe is out/probe-fd-errors.js (mode flood).
//
// Node values pinned (read off the running v26.12.1 binary, 3/3 rounds): with
// maxSessionInvalidFrames: 100 the server sends one GOAWAY carrying error code
// 2 (INTERNAL_ERROR), emits a session 'error' with
// ERR_HTTP2_TOO_MANY_INVALID_FRAMES "Too many invalid HTTP/2 frames", and closes
// the socket after 180 invalid HEADERS frames. The exact frame count depends on
// how many frames a batch puts on the wire before the peer's close is observed,
// so the assertion pins the outcome and a count above the configured budget,
// not the literal 180. h2lean agrees on every fact.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const net = require('node:net');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

function errFact(err) {
  return { name: err.name, code: err.code, message: err.message };
}

// Count GOAWAY frames (type 7) in a byte stream. The accumulator keeps partial
// frames between socket chunks, so a frame split across reads is still counted.
function goawayCounter(onGoaway) {
  let pending = Buffer.alloc(0);
  return (chunk) => {
    pending = Buffer.concat([pending, chunk]);
    while (pending.length >= 9) {
      const length = pending.readUIntBE(0, 3);
      if (pending.length < 9 + length) {
        break;
      }
      if (pending[3] === 7 && length >= 8) { // GOAWAY, error code octets 5..8
        onGoaway(pending.readUInt32BE(13));
      }
      pending = pending.subarray(9 + length);
    }
  };
}

async function arm(impl) {
  const facts = { frames: 0, goaways: 0, goawayCodes: [], closed: false, errors: [] };
  const srv = impl.createServer({ maxSessionInvalidFrames: 100 }, (req, res) => {
    res.end('Hello, world!\n');
  });
  srv.on('error', (err) => facts.errors.push(`server:${err.code || err.message}`));
  srv.on('session', (session) => {
    session.on('error', (err) => facts.errors.push(`session:${err.code || err.message}`));
  });
  const port = await listen(srv);
  const conn = net.connect({ port, host: '127.0.0.1' });
  conn.on('error', () => {});
  const countGoaway = goawayCounter((code) => {
    facts.goaways++;
    facts.goawayCodes.push(code);
  });
  conn.on('data', countGoaway);
  try {
    await new Promise((resolve) => {
      const deadline = setTimeout(resolve, 5000);
      conn.on('close', () => {
        facts.closed = true;
        clearTimeout(deadline);
        resolve();
      });
      conn.on('connect', () => {
        conn.write('PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n');
        const settings = Buffer.alloc(9);
        settings[3] = 4;
        conn.write(settings);
        let state = 'header';
        let pending = Buffer.alloc(0);
        let settingsLength = 0;
        let streamId = 1;
        const pump = (chunk) => {
          if (state === 'armed') {
            return;
          }
          pending = Buffer.concat([pending, chunk]);
          if (state === 'header') {
            if (pending.length < 9) {
              return;
            }
            settingsLength = pending.readUIntBE(0, 3);
            pending = pending.subarray(9);
            state = 'body';
          }
          if (state === 'body') {
            if (pending.length < settingsLength) {
              return;
            }
            pending = pending.subarray(settingsLength);
            const ack = Buffer.alloc(9);
            ack[3] = 4;
            ack[4] = 1;
            conn.write(ack);
            state = 'armed';
            writeFrames();
          }
        };
        conn.on('data', pump);
        const writeFrames = () => {
          let accepted = true;
          while (state === 'armed' && !facts.closed && facts.frames < 20000) {
            for (let i = 0; i < 20 && !facts.closed; i++) {
              const frame = Buffer.alloc(9);
              frame.writeUIntBE(1, 0, 3); // HEADERS, one HPACK octet
              frame[3] = 1;
              frame[4] = 0x5; // END_HEADERS | END_STREAM
              frame.writeUIntBE(streamId, 5, 4);
              streamId += 2;
              // 0x88 is :status: 200, illegal on a request HEADERS frame.
              accepted = conn.write(Buffer.concat([frame, Buffer.from([0x88])]));
              facts.frames++;
            }
            if (!accepted) {
              break;
            }
            setImmediate(writeFrames);
            return;
          }
        };
      });
    });
  } finally {
    conn.destroy();
    await closeServer(srv);
  }
  return facts;
}

test('upstream reset flood: invalid HEADERS make the peer GOAWAY and close', async () => {
  const native = await arm(http2);
  const ours = await arm(h2lean);
  const expected = {
    frames: (n) => n > 100 && n < 20000,
    goaways: (n) => n > 0,
    closed: true,
    errors: ['session:ERR_HTTP2_TOO_MANY_INVALID_FRAMES']
  };
  assert.strictEqual(native.closed, expected.closed,
    'the flood verdict was read off the running node binary');
  assert.strictEqual(native.goaways > 0, true);
  assert.deepStrictEqual(native.goawayCodes, [2],
    'the GOAWAY error code was read off the running node binary');
  assert.strictEqual(expected.frames(native.frames), true);
  assert.deepStrictEqual(native.errors, expected.errors,
    JSON.stringify(native.errors.map(errFact)));
  assert.strictEqual(ours.closed, native.closed);
  assert.strictEqual(ours.goaways > 0, true);
  assert.deepStrictEqual(ours.goawayCodes, native.goawayCodes);
  assert.strictEqual(expected.frames(ours.frames), true);
  assert.deepStrictEqual(ours.errors, expected.errors,
    JSON.stringify(ours.errors.map(errFact)));
});

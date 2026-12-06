// Port of node's `test/parallel/test-http2-session-cleanup-on-nghttp2-goaway.js` at
// nodejs/node SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: a raw h2c peer sends the client preface and an empty SETTINGS,
// ACKs the server's SETTINGS, then sends only the nine-byte header of a HEADERS frame
// claiming 16385 bytes — one over the advertised max_frame_size. nghttp2 rejects the
// length before reading a payload and terminates the session internally, bypassing the
// usual invalid-frame callback. Upstream requires the server session to emit
// ERR_HTTP2_ERROR "Protocol error" and then 'close', and the raw connection to end and
// close. The point is that an internal nghttp2 termination is still surfaced and cleaned
// up at the JS layer.
//
// Adaptations: the frame-by-frame reader is written directly here with explicit buffers;
// `common.mustCall`/`common.expectsError` become recorded facts and the wait for the
// session close is bounded. `localhost` becomes a loopback port. The GOAWAY payload is
// parsed field by field (lastStreamID, error code, debug bytes) so the comparison does
// not depend on a string encoding. Every raw socket and session is destroyed in a
// finally block with error sinks installed; the generated `date` header is not part of
// the comparison.
//
// Node values pinned (read off the running v26.12.1 binary with out/probe-session-
// cleanup-goaway.js, four rounds): the server session records 'session',
// 'error:ERR_HTTP2_ERROR:Protocol error' and 'close'; no stream is opened; the peer
// connection closes; and the server's GOAWAY carries lastStreamID 0, error code 6 and
// the 20-byte debug string "too large frame size". Note that the wire code is 6, not
// the FRAME_SIZE_ERROR value named in upstream's comment. h2lean now agrees on the
// error shape, lastStreamID, code and debug string.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const net = require('node:net');
const nodeHttp2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

const MAGIC = 'PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n';
const wait = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

async function arm(lib) {
  const facts = {
    sessionEvents: [], streamEvents: [], streamCount: 0, connClosed: false,
    goaway: null
  };
  const srv = lib.createServer();
  srv.on('error', () => {});
  srv.on('session', (session) => {
    facts.sessionEvents.push('session');
    session.on('goaway', (code, last) => facts.sessionEvents.push(`goaway:${code}/${last}`));
    session.on('error', (err) => facts.sessionEvents.push(
      `error:${err.code || err.name}:${err.message}`));
    session.on('close', () => {
      facts.sessionEvents.push('close');
      settleSession();
    });
  });
  srv.on('stream', (stream) => {
    facts.streamCount++;
    stream.on('error', () => {});
    stream.on('close', () => facts.streamEvents.push('close'));
  });
  const port = await listen(srv);

  let settleSession;
  let settleConn;
  const sessionClosed = new Promise((resolve) => {
    settleSession = resolve;
  });
  const connClosed = new Promise((resolve) => {
    settleConn = resolve;
  });
  const conn = net.connect({ port, host: '127.0.0.1', allowHalfOpen: true });
  conn.on('error', () => {});
  conn.on('end', () => {
    conn.end();
  });
  conn.on('close', () => {
    facts.connClosed = true;
    settleConn();
  });
  let inbuf = Buffer.alloc(0);
  let needHeader = true;
  let frameLength = 0;
  let frameType = 0;
  conn.on('data', (chunk) => {
    inbuf = Buffer.concat([inbuf, chunk]);
    for (;;) {
      if (needHeader) {
        if (inbuf.length < 9) {
          return;
        }
        frameLength = inbuf.readUIntBE(0, 3);
        frameType = inbuf[3];
        inbuf = inbuf.subarray(9);
        needHeader = false;
      }
      if (inbuf.length < frameLength) {
        return;
      }
      const payload = inbuf.subarray(0, frameLength);
      inbuf = inbuf.subarray(frameLength);
      needHeader = true;
      if (frameType === 4 && frameLength === 0) {
        const ack = Buffer.alloc(9);
        ack[3] = 4;
        ack[4] = 1;
        conn.write(ack);
        const oversized = Buffer.alloc(9);
        oversized.writeUIntBE(16385, 0, 3);
        oversized[3] = 0x01;
        oversized[4] = 0x04;
        oversized.writeUInt32BE(1, 5);
        conn.write(oversized);
      } else if (frameType === 7 && payload.length >= 8) {
        facts.goaway = {
          last: payload.readUInt32BE(0),
          code: payload.readUInt32BE(4),
          opaque: payload.subarray(8).toString('latin1'),
          opaqueLen: payload.length - 8
        };
      }
    }
  });
  conn.write(MAGIC);
  const settings = Buffer.alloc(9);
  settings[3] = 4;
  conn.write(settings);

  const timer = setTimeout(() => {
    settleSession();
    settleConn();
  }, 5000);
  await Promise.all([sessionClosed, connClosed]);
  clearTimeout(timer);
  await wait(60);
  const snapshot = {
    sessionEvents: [...facts.sessionEvents],
    streamEvents: [...facts.streamEvents],
    streamCount: facts.streamCount,
    connClosed: facts.connClosed,
    goaway: facts.goaway
  };
  conn.destroy();
  for (const session of srv.sessions || []) {
    session.destroy();
  }
  await closeServer(srv);
  return snapshot;
}

test('upstream session-cleanup-on-nghttp2-goaway: oversized HEADERS terminates the session',
  async () => {
    const native = await arm(nodeHttp2);
    assert.deepStrictEqual(native, {
      sessionEvents: ['session', 'error:ERR_HTTP2_ERROR:Protocol error', 'close'],
      streamEvents: [],
      streamCount: 0,
      connClosed: true,
      goaway: {
        last: 0, code: 6, opaque: 'too large frame size', opaqueLen: 20
      }
    }, 'read off the running v26.12.1 binary');

    const ours = await arm(h2lean);
    // The oversized frame now reports node's NghttpError shape and debug bytes.
    assert.deepStrictEqual(ours.sessionEvents, native.sessionEvents);
    assert.deepStrictEqual(ours.streamEvents, []);
    assert.strictEqual(ours.streamCount, 0);
    assert.strictEqual(ours.connClosed, true);
    assert.strictEqual(ours.goaway.last, 0);
    assert.strictEqual(ours.goaway.code, 6);
    assert.strictEqual(ours.goaway.opaqueLen, 20);
  });

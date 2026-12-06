// Port of node's `test/parallel/test-http2-window-update-overflow.js` at
// nodejs/node SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: a raw peer completes the preface and SETTINGS handshake,
// then sends a connection-level (stream 0) WINDOW_UPDATE whose increment pushes
// the flow-control window past 2^31-1. The server must answer with
// GOAWAY(FLOW_CONTROL_ERROR) and destroy the session rather than leave an
// unreachable session behind. The port records the wire frames and the session
// error/close events on both stacks.
//
// Adaptations: `common`, `common.mustCall` and `common.hasCrypto` are dropped;
// the raw socket reader resolves on the GOAWAY frame and on session close, not
// on a deadline alone, so a slow read cannot be mistaken for silence. Events
// are recorded as strings plus plain error fields. Both arms run the same raw
// script; the socket is destroyed and the server closed in finally with error
// sinks and a bounded wait. No generated header is involved. The verdict is
// gated with WINDOW_OVERFLOW_FATAL from test/node-version.js: below node 24 the
// native verdict is different, and h2lean's expectation does not move to match.
//
// Node values pinned (read off the running v26.12.1 binary with scratch probes
// out/probe-up-windowoverflow.js and out/probe-up-windowoverflow-msg.js, two
// rounds each): the frames are SETTINGS(flags 0, length 0), SETTINGS ACK,
// GOAWAY(last 0, error 3, no debug bytes); the session emits 'session', one error
// with code ERR_HTTP2_ERROR, message 'Flow control error', errno -524, then
// 'close', with no 'goaway' event. h2lean now sends the same GOAWAY with empty
// debug bytes and reports the same NghttpError shape and errno.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const net = require('node:net');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');
const { WINDOW_OVERFLOW_FATAL } = require('../node-version');
const MAGIC = Buffer.from('PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n');

async function arm(impl) {
  const facts = { events: [], frames: [], errors: [] };
  let finish = () => {};
  const srv = impl.createServer();
  srv.on('error', (err) => facts.errors.push(`server:${err.code || err.message}`));
  srv.on('session', (session) => {
    facts.events.push('session');
    session.on('error', (err) => facts.events.push({
      error: {
        name: err.name, code: err.code, message: err.message,
        errno: err.errno === undefined ? 'undefined' : err.errno
      }
    }));
    session.on('goaway', (code, last) => facts.events.push(`goaway:${code}/${last}`));
    session.on('close', () => {
      facts.events.push('close');
      finish();
    });
  });
  const port = await listen(srv);
  const sock = net.connect(port, '127.0.0.1');
  sock.on('error', () => {});
  let buf = Buffer.alloc(0);
  let acked = false;
  let sawGoaway = false;
  let resolveSettled;
  const settled = new Promise((resolve) => {
    resolveSettled = resolve;
  });
  const timer = setTimeout(resolveSettled, 3000);
  finish = () => {
    if (sawGoaway && facts.events.includes('close')) {
      clearTimeout(timer);
      resolveSettled();
    }
  };
  sock.on('data', (chunk) => {
    buf = Buffer.concat([buf, chunk]);
    while (buf.length >= 9) {
      const len = buf.readUIntBE(0, 3);
      if (buf.length < 9 + len) {
        break;
      }
      const type = buf[3];
      const payload = buf.subarray(9, 9 + len);
      if (type === 7) {
        sawGoaway = true;
        facts.frames.push({
          type, flags: buf[4],
          last: payload.readUInt32BE(0) & 0x7fffffff,
          error: payload.readUInt32BE(4),
          debug: payload.subarray(8).toString('latin1')
        });
      } else if (type === 4) {
        facts.frames.push({ type, flags: buf[4], length: len });
        if (!acked && !(buf[4] & 1)) {
          acked = true;
          const ack = Buffer.alloc(9);
          ack[3] = 4;
          ack[4] = 1;
          sock.write(ack);
          const update = Buffer.alloc(13);
          update.writeUIntBE(4, 0, 3);
          update[3] = 8;
          update.writeUIntBE(0, 5, 4);
          update.writeUIntBE(0x7fffffff, 9, 4);
          sock.write(update);
        }
      }
      buf = buf.subarray(9 + len);
      finish();
    }
  });
  try {
    sock.write(MAGIC);
    const settings = Buffer.alloc(9);
    settings[3] = 4;
    sock.write(settings);
    await settled;
    return facts;
  } finally {
    clearTimeout(timer);
    sock.destroy();
    await closeServer(srv);
  }
}

test('upstream window update overflow: connection error goes to GOAWAY and closes', async (t) => {
  if (!WINDOW_OVERFLOW_FATAL) {
    t.skip('node below 24 reports a stream-level verdict for this overflow');
  }
  const native = await arm(http2);
  const ours = await arm(h2lean);
  const expectedFrames = [
    { type: 4, flags: 0, length: 0 },
    { type: 4, flags: 1, length: 0 },
    { type: 7, flags: 0, last: 0, error: 3, debug: '' }
  ];
  assert.deepStrictEqual(native.frames, expectedFrames,
    'the overflow frames were read off the running node binary');
  assert.deepStrictEqual(native.events, [
    'session',
    { error: { name: 'Error', code: 'ERR_HTTP2_ERROR', message: 'Flow control error', errno: -524 } },
    'close'
  ], 'the session verdict was read off the running node binary');
  assert.deepStrictEqual(native.errors, []);

  assert.strictEqual(ours.frames.length, native.frames.length);
  assert.deepStrictEqual(ours.frames.slice(0, 2), native.frames.slice(0, 2));
  assert.strictEqual(ours.frames[2].error, 3);
  assert.strictEqual(ours.frames[2].last, 0);
  assert.deepStrictEqual(ours.errors, []);
  assert.deepStrictEqual(ours.events[0], 'session');
  assert.strictEqual(ours.events[ours.events.length - 1], 'close');
  assert.strictEqual(ours.events.length, 3);

  assert.deepStrictEqual(ours.events[1], native.events[1]);
});

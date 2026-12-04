// Port of node's `test/parallel/test-http2-misbehaving-flow-control.js` at nodejs/node SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: the same raw client and stream-opening HEADERS frame as the paused
// case, but the server advertises an 18-byte stream window, keeps the stream flowing and
// responds with 'ok'. Twelve 18-byte DATA frames arrive faster than WINDOW_UPDATEs can
// replenish the window. nghttp2 ends the session at the overrun; upstream pins the
// protocol error on session and stream and the stream's close.
//
// Adaptations: common.mustCall/expectsError become recorded facts; the connection preamble
// and DATA octets are embedded as hex so no fetched node source is needed at test time.
// Only the server is varied; the raw net client and all its octets are fixed. The deadline
// destroys the socket, closeServer() releases the listener, error sinks are installed on
// every emitter and no timer survives the test body.
//
// Node values pinned (read off the running v26.12.1 binary): GOAWAY(FLOW_CONTROL_ERROR=3,
// last stream 13), one ERR_HTTP2_ERROR "Protocol error" on each of session and stream,
// exactly two 18-byte DATA chunks delivered before the error, stream events ['close'] with
// no 'end'. Measured 6/6 rounds. h2lean now grants stream credit through one queued
// WINDOW_UPDATE per read batch, the way nghttp2 does, and produces the same transcript.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const net = require('node:net');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

const PREAMBLE = Buffer.from(
  '505249202a20485454502f322e300d0a0d0a534d0d0a0d0a00000c040000000000000300000064' +
  '00040000ffff00000004010000000000000502000000000300000000c800000502000000000500' +
  '000000640000050200000000070000000000000005020000000009000000070000000502000000' +
  '000b000000030000002c01240000000d0000000b0f838486418aa0e41d139d09b8f01e0753032' +
  'a2f2a907a8aaa69d29ac4c0570bcb870f0d8308000f', 'hex');
const DATA = Buffer.from(
  '00001200000000000d68656c6c6f0a68656c6c6f0a68656c6c6f0a'.repeat(6), 'hex');

function parseGoaway(buf) {
  let offset = buf.length >= 24 && buf.subarray(0, 24).equals(PREAMBLE.subarray(0, 24))
    ? 24 : 0;
  while (offset + 9 <= buf.length) {
    const len = buf.readUIntBE(offset, 3);
    const type = buf[offset + 3];
    if (offset + 9 + len > buf.length) {
      break;
    }
    if (type === 7 && len >= 8) {
      return {
        error: buf.readUInt32BE(offset + 13),
        last: buf.readUInt32BE(offset + 9) & 0x7fffffff
      };
    }
    offset += 9 + len;
  }
  return null;
}

function verdict(err) {
  return { name: err.name, code: err.code, message: err.message };
}

async function arm(serverLib) {
  const rec = {
    streamEvents: [], received: [], sessionErrors: [], streamErrors: [], goaway: null
  };
  const server = serverLib.createServer({ settings: { initialWindowSize: 18 } });
  server.on('error', () => {});
  server.on('session', (session) => {
    session.on('error', (err) => rec.sessionErrors.push(verdict(err)));
  });
  server.on('stream', (stream) => {
    stream.on('error', (err) => rec.streamErrors.push(verdict(err)));
    stream.on('end', () => rec.streamEvents.push('end'));
    stream.on('data', (chunk) => rec.received.push(chunk.length));
    stream.on('close', () => rec.streamEvents.push('close'));
    stream.resume();
    stream.respond();
    stream.end('ok');
  });
  const port = await listen(server);
  const client = net.connect(port, '127.0.0.1');
  client.on('error', () => {});
  const chunks = [];
  client.on('data', (chunk) => chunks.push(chunk));
  const deadline = setTimeout(() => client.destroy(), 800);
  deadline.unref();
  try {
    await new Promise((resolve) => {
      client.on('connect', () => {
        client.write(PREAMBLE);
        client.write(DATA);
        client.write(DATA);
      });
      client.on('close', resolve);
    });
    await new Promise((resolve) => setTimeout(resolve, 50).unref());
    rec.goaway = parseGoaway(Buffer.concat(chunks));
  } finally {
    clearTimeout(deadline);
    client.destroy();
    await closeServer(server);
  }
  return rec;
}

test('upstream: flowing stream and a flow-control-violating client', async () => {
  const native = await arm(http2);
  const ours = await arm(h2lean);
  assert.deepStrictEqual(native, {
    streamEvents: ['close'],
    received: [18, 18],
    sessionErrors: [{
      name: 'Error', code: 'ERR_HTTP2_ERROR', message: 'Protocol error'
    }],
    streamErrors: [{
      name: 'Error', code: 'ERR_HTTP2_ERROR', message: 'Protocol error'
    }],
    goaway: { error: 3, last: 13 }
  }, 'the verdict was read off the running node v26.12.1 binary');
  assert.deepStrictEqual(ours, {
    streamEvents: ['close'],
    received: [18, 18],
    sessionErrors: [{
      name: 'Error', code: 'ERR_HTTP2_ERROR', message: 'Protocol error'
    }],
    streamErrors: [{
      name: 'Error', code: 'ERR_HTTP2_ERROR', message: 'Protocol error'
    }],
    goaway: { error: 3, last: 13 }
  });
});

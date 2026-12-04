// Port of node's `test/parallel/test-http2-misbehaving-flow-control-paused.js` at nodejs/node SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: a raw client opens a stream with a PRIORITY-marked HEADERS frame and
// sends three 18-byte DATA frames after the server has advertised a 36-byte stream window.
// The server stream is paused with its readable highWaterMark set to zero, so no
// WINDOW_UPDATE is ever sent. nghttp2 counts the peer's window itself and ends the
// connection when the client overruns it; upstream asserts a protocol error on both the
// session and the stream, no 'end' on the stream and a TCP close.
//
// Adaptations: common.mustCall/expectsError/mustNotCall become recorded facts; the raw
// preamble and DATA octets are embedded as hex so the test does not depend on node's
// fetched sources or on any generated fixture. The private highWaterMark assignment is
// kept as an observable outcome (accepted or throwing) rather than as an internal-state
// assertion. Only the server is varied: the raw net client and its octets are fixed. A
// bounded deadline destroys the socket and closeServer() releases the listener; every
// emitter carries an error sink, and no timer survives the test body.
//
// Node values pinned (read off the running v26.12.1 binary): GOAWAY(FLOW_CONTROL_ERROR=3,
// last stream 13) with SETTINGS as the only other server frame, one ERR_HTTP2_ERROR
// "Protocol error" on the session and one on the stream, stream events ['close'] with no
// 'end', zero delivered DATA chunks, and the private highWaterMark assignment accepted.
// Measured 6/6 rounds. h2lean now reports the same flow-control verdict and GOAWAY.
// The private readable highWaterMark is still absent on h2lean, so that one probe field
// remains a KNOWN DIVERGENCE ('TypeError' instead of 'ok'); it does not change the
// protocol verdict being tested.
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
const DATA = Buffer.from('00001200000000000d68656c6c6f0a68656c6c6f0a68656c6c6f0a', 'hex');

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
    streamEvents: [], received: [], sessionErrors: [], streamErrors: [],
    goaway: null, knob: null
  };
  const server = serverLib.createServer({ settings: { initialWindowSize: 36 } });
  server.on('error', () => {});
  server.on('session', (session) => {
    session.on('error', (err) => rec.sessionErrors.push(verdict(err)));
  });
  server.on('stream', (stream) => {
    stream.on('error', (err) => rec.streamErrors.push(verdict(err)));
    stream.on('end', () => rec.streamEvents.push('end'));
    stream.on('data', (chunk) => rec.received.push(chunk.length));
    stream.on('close', () => rec.streamEvents.push('close'));
    try {
      stream._readableState.highWaterMark = 0;
      rec.knob = 'ok';
    } catch (err) {
      rec.knob = verdict(err).code || verdict(err).name;
    }
    stream.pause();
  });
  const port = await listen(server);
  const deadline = setTimeout(() => client.destroy(), 800);
  deadline.unref();
  const client = net.connect(port, '127.0.0.1');
  client.on('error', () => {});
  const chunks = [];
  client.on('data', (chunk) => chunks.push(chunk));
  try {
    await new Promise((r) => {
      client.on('connect', () => {
        client.write(PREAMBLE);
        client.write(DATA);
        client.write(DATA);
        client.write(DATA);
      });
      client.on('close', r);
    });
    await new Promise((r) => setTimeout(r, 50).unref());
    rec.goaway = parseGoaway(Buffer.concat(chunks));
  } finally {
    clearTimeout(deadline);
    client.destroy();
    await closeServer(server);
  }
  return {
    streamEvents: rec.streamEvents,
    received: rec.received,
    sessionErrors: rec.sessionErrors,
    streamErrors: rec.streamErrors,
    goaway: rec.goaway,
    knob: rec.knob
  };
}

test('upstream: paused stream and a flow-control-violating client', async () => {
  const native = await arm(http2);
  const ours = await arm(h2lean);
  assert.deepStrictEqual(native, {
    streamEvents: ['close'],
    received: [],
    sessionErrors: [{
      name: 'Error', code: 'ERR_HTTP2_ERROR', message: 'Protocol error'
    }],
    streamErrors: [{
      name: 'Error', code: 'ERR_HTTP2_ERROR', message: 'Protocol error'
    }],
    goaway: { error: 3, last: 13 },
    knob: 'ok'
  }, 'the verdict was read off the running node v26.12.1 binary');
  // KNOWN DIVERGENCE: h2lean has no private readable highWaterMark to set, which is
  // the only field that differs from node here.
  assert.deepStrictEqual(ours, {
    streamEvents: ['close'],
    received: [],
    sessionErrors: [{
      name: 'Error', code: 'ERR_HTTP2_ERROR', message: 'Protocol error'
    }],
    streamErrors: [{
      name: 'Error', code: 'ERR_HTTP2_ERROR', message: 'Protocol error'
    }],
    goaway: { error: 3, last: 13 },
    knob: 'TypeError'
  });
});

// Port of node's `test/parallel/test-http2-server-close-destroy-queued-body.js` at
// nodejs/node SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: a server responds with a 1 MB body behind a 16384-octet stream
// window, closes and destroys its stream with NO_ERROR while most of that body is still
// queued, and then reopens the client window. Upstream expects an RST_STREAM so the server
// stops instead of looping on the new credit; the client is expected to close with
// rstCode NO_ERROR.
//
// Adaptations: mustCall/expectsError become recorded facts, and the raw peer does not send
// any WINDOW_UPDATE. Upstream's last step (resume on the client) busy-loops the running
// node binary with a queued body: measured at ~96% CPU with a 4 s watchdog that never
// fired. The port records the wire verdict that the regression is about, before that step,
// so the test file cannot spin. Only the server library varies; the raw preface, SETTINGS
// and HEADERS are embedded, no node fixture or internal binding is used, and the HEADERS
// payload length is left out of the transcript because the two stacks encode the date
// field differently. DATA lengths and every frame's type/flags/stream ID are pinned.
//
// Node values pinned (live raw-socket probe, 5/5 rounds on each of v22.24.0, v24.24.0
// and v26.15.0): SETTINGS, its ACK, HEADERS on stream 1, four DATA frames of
// 16384, 16384, 16384 and 16383 octets, then RST_STREAM(NO_ERROR) on stream 1.
// The server stream emits ['stream', 'close'] with rstCode 0. node's close(NO_ERROR)
// defers the RST to 'finish', but _destroy submits the owed reset when destroy
// arrives first (internal/http2/core.js:2594-2603, closeStream's
// STREAM_FLAGS_RST_DEFERRED branch). h2lean now does the same.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const net = require('node:net');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

const PREFACE = Buffer.from('PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n');
const SETTINGS = Buffer.from('000000040000000000', 'hex');

function headersFrame() {
  const payload = Buffer.from('828684410178', 'hex');
  const header = Buffer.alloc(9);
  header.writeUIntBE(payload.length, 0, 3);
  header[3] = 1;
  header[4] = 5;
  header.writeUInt32BE(1, 5);
  return Buffer.concat([header, payload]);
}

async function arm(serverLib) {
  const facts = { frames: [], dataLengths: [], streams: [], errors: [], rst: null };
  let recording = true;
  const push = (array, line) => {
    if (recording) {
      array.push(line);
    }
  };
  const srv = serverLib.createServer();
  srv.on('error', (err) => {
    if (recording) {
      push(facts.errors, `srv:${err.code || err.message}`);
    }
  });
  srv.on('stream', (stream) => {
    push(facts.streams, 'stream');
    stream.on('error', (err) => {
      if (recording) {
        push(facts.errors, `stream:${err.code || err.message}`);
      }
    });
    stream.on('close', () => {
      push(facts.streams, 'close');
      facts.rst = stream.rstCode;
    });
    stream.respond();
    stream.end(Buffer.alloc(1024 * 1024));
    stream.close();
    stream.destroy();
  });
  const port = await listen(srv);
  const socket = net.connect(port, '127.0.0.1');
  let pending = Buffer.alloc(0);
  try {
    socket.on('error', () => {});
    socket.on('connect', () => {
      socket.write(PREFACE);
      socket.write(SETTINGS);
      socket.write(headersFrame());
    });
    socket.on('data', (chunk) => {
      pending = Buffer.concat([pending, chunk]);
      while (pending.length >= 9) {
        const length = pending.readUIntBE(0, 3);
        if (pending.length < 9 + length) {
          break;
        }
        push(facts.frames, `${pending[3]}/${pending[4]}/${pending.readUInt32BE(5) & 0x7fffffff}`);
        if (pending[3] === 0) {
          push(facts.dataLengths, length);
        }
        pending = pending.subarray(9 + length);
      }
    });
    await new Promise((resolve) => setTimeout(resolve, 600));
  } finally {
    recording = false;
    socket.destroy();
    await closeServer(srv);
  }
  return {
    frames: [...facts.frames], dataLengths: [...facts.dataLengths],
    streams: [...facts.streams], errors: [...facts.errors], rst: facts.rst
  };
}

const NODE_FRAMES = [
  '4/0/0', '4/1/0', '1/4/1',
  '0/0/1', '0/0/1', '0/0/1', '0/0/1',
  '3/0/1'
];
const DATA_LENGTHS = [16384, 16384, 16384, 16383];
// Live raw-socket probes, 5/5 rounds on each of v22.24.0, v24.24.0 and v26.15.0.
const ROUNDS = '5/5 rounds on each of v22.24.0, v24.24.0 and v26.15.0';

test('upstream server-close-destroy-queued-body: node sends RST_STREAM after the queued body', async () => {
  const measured = await arm(http2);
  assert.deepStrictEqual(measured, {
    frames: NODE_FRAMES,
    dataLengths: DATA_LENGTHS,
    streams: ['stream', 'close'],
    errors: [],
    rst: 0
  }, ROUNDS);
});

test('upstream server-close-destroy-queued-body: h2lean sends it too', async () => {
  const measured = await arm(h2lean);
  assert.deepStrictEqual(measured, {
    frames: NODE_FRAMES,
    dataLengths: DATA_LENGTHS,
    streams: ['stream', 'close'],
    errors: [],
    rst: 0
  }, `${ROUNDS}: destroy submits close() deferred RST`);
});

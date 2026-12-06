// Port of node's `test/parallel/test-http2-rst-stream-reentrancy.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: a raw peer sends the preface and a SETTINGS frame, ACKs the server's
// SETTINGS and opens stream 1 with HEADERS; from a later turn it writes GOAWAY(last=0,
// NO_ERROR) followed by HEADERS for streams 3, 5 and 7, then destroys the socket. The
// regression guarded here is a reentrant stream close while the C++ session processes the
// GOAWAY and the following HEADERS; upstream only requires that the server survive and
// close its socket.
//
// Adaptations: mustCall/mustNotCall become recorded facts; the frame builders and the
// HEADERS octets are embedded so no node fixture or internal binding is needed. Only the
// server library varies and the raw peer is fixed on both arms. The transcript is
// snapshotted after the socket closes or a bounded deadline, before teardown; no ref'd
// timer survives. No headers are decoded, so the generated `date` header is irrelevant.
//
// Node values pinned (read off the running v26.12.1 binary with scratch probe
// out/probe-port-rst-reentrancy.js, 3/3 rounds): exactly one server 'stream' event (stream
// 1, path '/'), no error on server, session or stream, the server sends only
// SETTINGS(0), SETTINGS ACK, GOAWAY(0, NO_ERROR, 8 octets), and the socket closes. h2lean
// reports four 'stream' events instead (1, 3, 5 and 7), with the same three server frames,
// no errors and the same socket close: it does not apply the lastStreamID cutoff that
// nghttp2 applies to the HEADERS following the GOAWAY.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const net = require('node:net');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

const PREFACE = Buffer.from('PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n');
const SETTINGS = Buffer.from('000000040000000000', 'hex');
const SETTINGS_ACK = Buffer.from('000000040100000000', 'hex');
const HEADERS = Buffer.from('828684410178', 'hex');

function frame(type, flags, id, payload = Buffer.alloc(0)) {
  const header = Buffer.alloc(9);
  header.writeUIntBE(payload.length, 0, 3);
  header[3] = type;
  header[4] = flags;
  header.writeUInt32BE(id & 0x7fffffff, 5);
  return Buffer.concat([header, payload]);
}

function goaway(lastStreamId, code) {
  const payload = Buffer.alloc(8);
  payload.writeUInt32BE(lastStreamId, 0);
  payload.writeUInt32BE(code, 4);
  return frame(7, 0, 0, payload);
}

async function arm(serverLib) {
  const facts = { streams: [], errors: [], frames: [], socketClosed: false };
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
  srv.on('session', (session) => {
    session.on('error', (err) => {
      if (recording) {
        push(facts.errors, `session:${err.code || err.message}`);
      }
    });
  });
  srv.on('stream', (stream, headers) => {
    push(facts.streams, headers[':path']);
    stream.on('error', (err) => {
      if (recording) {
        push(facts.errors, `stream:${err.code || err.message}`);
      }
    });
  });
  const port = await listen(srv);
  const socket = net.connect(port, '127.0.0.1');
  let sent = false;
  let pending = Buffer.alloc(0);
  let timer;
  try {
    socket.on('error', () => {});
    socket.on('connect', () => {
      socket.write(PREFACE);
      socket.write(SETTINGS);
    });
    socket.on('data', (chunk) => {
      pending = Buffer.concat([pending, chunk]);
      while (pending.length >= 9) {
        const length = pending.readUIntBE(0, 3);
        if (pending.length < 9 + length) {
          break;
        }
        push(facts.frames, `${pending[3]}/${pending[4]}/${pending.readUInt32BE(5) & 0x7fffffff}:${length}`);
        pending = pending.subarray(9 + length);
      }
      if (sent) {
        return;
      }
      sent = true;
      socket.write(SETTINGS_ACK);
      socket.write(frame(1, 5, 1, HEADERS));
      setImmediate(() => {
        socket.write(Buffer.concat([
          goaway(0, 0), frame(1, 5, 3, HEADERS),
          frame(1, 5, 5, HEADERS), frame(1, 5, 7, HEADERS)
        ]));
        timer = setTimeout(() => socket.destroy(), 80);
      });
    });
    socket.on('close', () => {
      facts.socketClosed = true;
    });
    await new Promise((resolve) => {
      const deadline = setTimeout(resolve, 800);
      const poll = setInterval(() => {
        if (facts.socketClosed) {
          clearInterval(poll);
          clearTimeout(deadline);
          setTimeout(resolve, 80);
        }
      }, 10);
      poll.unref();
    });
  } finally {
    recording = false;
    clearTimeout(timer);
    socket.destroy();
    await closeServer(srv);
  }
  return {
    streams: [...facts.streams], errors: [...facts.errors],
    frames: [...facts.frames], socketClosed: facts.socketClosed
  };
}

const NODE_FRAMES = ['4/0/0:0', '4/1/0:0', '7/0/0:8'];

test('upstream rst-stream-reentrancy: node refuses streams past GOAWAY(last=0)', async () => {
  const measured = await arm(http2);
  assert.deepStrictEqual(measured, {
    streams: ['/'], errors: [], frames: NODE_FRAMES, socketClosed: true
  }, 'read off the running v26.12.1 binary');
});

test('upstream rst-stream-reentrancy: h2lean opens them (KNOWN DIVERGENCE)', async () => {
  const measured = await arm(h2lean);
  assert.deepStrictEqual(measured, {
    streams: ['/', '/', '/', '/'], errors: [], frames: NODE_FRAMES, socketClosed: true
  });
});

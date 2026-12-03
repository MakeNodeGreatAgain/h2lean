// Port of node's `test/parallel/test-http2-max-invalid-frames.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: a server sets maxSessionInvalidFrames=100, a raw TCP client
// completes the h2 handshake and then sprays HEADERS frames carrying only the
// response pseudo-header 0x88 (a request that can never be valid). Each of those
// is counted as an invalid frame; once the count passes the option the server
// sends GOAWAY(INTERNAL_ERROR) and closes the connection. No server 'stream'
// handler is ever called. Upstream checks that the peer stops within ±100 frames
// of the configured limit; this port keeps the same tolerance.
//
// Adaptations: common.mustCall becomes a recorded fact, the socket is a loopback
// net.connect instead of upstream's localhost, and the frame parser is bounded by
// a deadline so a server that never closes fails the test instead of hanging the
// file. The client is raw TCP on both arms, so only the server stack varies. The
// raw client stops writing as soon as it sees GOAWAY, which avoids the EPIPE that
// upstream gets from writing into a closed socket; only the protocol-visible
// outcome is pinned. The frame-count fact is reduced to upstream's ±100 tolerance
// rather than a raw number: the batch-of-ten flood overshoots the trip point by up
// to one batch, so the exact count is timing, not surface behaviour.
//
// Node values pinned (read off the running v26.12.1 binary): ACKed server SETTINGS,
// GOAWAY length 8, lastStreamId 0, errorCode 203 (INTERNAL_ERROR), one session error
// ERR_HTTP2_TOO_MANY_INVALID_FRAMES, no server 'stream' calls, and closure within
// 100 ± 100 invalid frames (measured 110 at GOAWAY with a ten-frame batch). SECURITY.md
// records the same limit name, default and GOAWAY(INTERNAL_ERROR) outcome.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const net = require('node:net');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

const MAX_SESSION_INVALID_FRAMES = 100;
const FRAME_BATCH = 10;

function withTimeout(promise, ms, label) {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error(`timeout: ${label}`)), ms);
    timer.unref();
    promise.then(resolve, reject);
  });
}

async function arm(serverLib) {
  const facts = {
    ackedSettings: false, goaway: null, closedNearLimit: false,
    serverStreams: 0, sessionErrors: []
  };
  const server = serverLib.createServer({
    maxSessionInvalidFrames: MAX_SESSION_INVALID_FRAMES
  });
  server.on('stream', () => {
    facts.serverStreams++;
  });
  server.on('error', () => {});
  server.on('session', (session) => {
    session.on('error', (err) => {
      facts.sessionErrors.push(err.code || err.message);
    });
  });

  const port = await listen(server);
  const sock = net.connect({ port, host: '127.0.0.1', allowHalfOpen: true });
  let stopped = false;
  let floodTimer;
  let finished;
  const closed = new Promise((resolve) => {
    finished = resolve;
  });

  function stop() {
    if (stopped) {
      return;
    }
    stopped = true;
    clearTimeout(floodTimer);
  }

  sock.on('error', () => {});
  sock.on('close', () => {
    stop();
    finished();
  });
  sock.on('connect', () => {
    sock.write(Buffer.from('PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n'));
    const settings = Buffer.alloc(9);
    settings[3] = 4; // SETTINGS
    sock.write(settings);
  });

  let streamId = 1;
  let framesSent = 0;
  function flood() {
    if (stopped) {
      return;
    }
    for (let i = 0; i < FRAME_BATCH && !stopped; i++) {
      const header = Buffer.alloc(9);
      header.writeUIntBE(1, 0, 3);
      header[3] = 1; // HEADERS
      header[4] = 0x5; // END_HEADERS | END_STREAM
      header.writeUInt32BE(streamId, 5);
      streamId += 2;
      // 0x88 = ':status: 200', illegal in a request block.
      sock.write(Buffer.concat([header, Buffer.from([0x88])]));
      framesSent++;
    }
    if (!stopped) {
      floodTimer = setTimeout(flood, 10);
      floodTimer.unref();
    }
  }

  let inbuf = Buffer.alloc(0);
  let state = 'settingsHeader';
  let settingsLength = 0;
  sock.on('data', (chunk) => {
    inbuf = Buffer.concat([inbuf, chunk]);
    for (;;) {
      if (state === 'settingsHeader') {
        if (inbuf.length < 9) {
          return;
        }
        settingsLength = inbuf.readUIntBE(0, 3);
        inbuf = inbuf.subarray(9);
        state = 'settingsPayload';
      }
      if (state === 'settingsPayload') {
        if (inbuf.length < settingsLength) {
          return;
        }
        inbuf = inbuf.subarray(settingsLength);
        facts.ackedSettings = true;
        sock.write(Buffer.from([0, 0, 0, 4, 1, 0, 0, 0, 0]));
        state = 'frames';
        flood();
        continue;
      }
      if (state === 'frames') {
        if (inbuf.length < 9) {
          return;
        }
        const length = inbuf.readUIntBE(0, 3);
        const type = inbuf[3];
        if (inbuf.length < 9 + length) {
          return;
        }
        if (type === 7) {
          facts.goaway = {
            length,
            lastStreamId: inbuf.readUInt32BE(5) & 0x7fffffff,
            errorCode: length >= 8 ? inbuf.readUInt32BE(9) : null
          };
          facts.closedNearLimit =
            Math.abs(framesSent - MAX_SESSION_INVALID_FRAMES) <= 100;
          stop();
          // allowHalfOpen keeps the writable side alive after the peer's FIN;
          // end it so 'close' is the observable proof that the session was shut.
          sock.end();
        }
        inbuf = inbuf.subarray(9 + length);
        continue;
      }
      return;
    }
  });

  try {
    await withTimeout(closed, 6000, 'max-invalid-frames');
  } finally {
    stop();
    sock.destroy();
    await closeServer(server);
  }
  return facts;
}

test('upstream max invalid frames: the session is closed near the configured limit', async () => {
  const nodeFacts = await arm(http2);
  const h2leanFacts = await arm(h2lean);
  assert.deepStrictEqual(h2leanFacts, nodeFacts);
  assert.strictEqual(nodeFacts.ackedSettings, true);
  assert.deepStrictEqual(nodeFacts.goaway, {
    length: 8, lastStreamId: 0, errorCode: 203
  }, 'INTERNAL_ERROR GOAWAY was read off the running node binary');
  assert.deepStrictEqual(nodeFacts.sessionErrors, ['ERR_HTTP2_TOO_MANY_INVALID_FRAMES'],
    'the session error was read off the running node binary');
  assert.strictEqual(nodeFacts.serverStreams, 0);
  assert.strictEqual(nodeFacts.closedNearLimit, true,
    'upstream allows a ±100 frame tolerance around maxSessionInvalidFrames');
});

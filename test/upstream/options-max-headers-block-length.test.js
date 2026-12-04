// Port of node's `test/parallel/test-http2-options-max-headers-block-length.js` at
// nodejs/node SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: a client sets maxSendHeaderBlockLength to 10 and sends a request
// whose ordinary pseudo-headers already exceed that bound. The client is expected to
// emit 'frameError' with a FRAME_SIZE_ERROR, an 'error' reporting a refused stream, and
// then 'close' with the refused-stream code; no server stream and no response may appear.
//
// Adaptations: `common.mustCall`/`expectsError` become a recorded fact object; the server
// is fixed to node:http2 and only the client arm varies, because the option belongs to
// the client session. The request is the harness's ordinary one with default headers,
// the error is recorded as code plus message, and a bounded quiet window follows the
// stream's close. The generated `date` header is not read in any comparison.
//
// Node values pinned (read off the running v26.12.1 binary): frameError(1, 6, 1),
// NGHTTP2_FRAME_SIZE_ERROR 6, NGHTTP2_REFUSED_STREAM 7, error
// "ERR_HTTP2_STREAM_ERROR: Stream closed with error code NGHTTP2_REFUSED_STREAM",
// stream close code 7, no response and no server stream. The server GOAWAY(0, 0) and
// client 'close' arrived on every round but in either order, so they are not pinned as
// an ordered transcript.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

function quiet(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function withTimeout(promise, label, ms) {
  let timer;
  const guard = new Promise((_, reject) => {
    timer = setTimeout(() => reject(new Error(`timeout: ${label}`)), ms);
    timer.unref();
  });
  return Promise.race([promise, guard]).finally(() => clearTimeout(timer));
}

async function arm(clientImpl) {
  const facts = {
    frameError: null, error: null, rstCode: null, response: false, serverStreams: 0
  };
  let recording = true;
  const srv = http2.createServer();
  srv.on('error', () => {});
  srv.on('stream', () => {
    if (recording) {
      facts.serverStreams++;
    }
  });
  srv.on('session', (session) => {
    session.on('error', () => {});
  });
  let client;
  try {
    const port = await listen(srv);
    client = clientImpl.connect(`http://127.0.0.1:${port}`, {
      maxSendHeaderBlockLength: 10
    });
    client.on('error', () => {});
    const req = client.request();
    req.on('response', () => {
      if (recording) {
        facts.response = true;
      }
    });
    req.on('frameError', (type, code, id) => {
      if (recording && facts.frameError === null) {
        facts.frameError = [type, code, id];
      }
    });
    req.on('error', (err) => {
      if (recording) {
        facts.error = `${err.code}: ${err.message}`;
      }
    });
    req.resume();
    const closed = new Promise((resolve) => req.once('close', resolve));
    await withTimeout(closed, 'oversize request close', 6000);
    facts.rstCode = req.rstCode;
    await quiet(50);
  } finally {
    recording = false;
    if (client) {
      client.destroy();
    }
    await closeServer(srv);
  }
  return facts;
}

const NODE = {
  frameError: [1, 6, 1],
  error: 'ERR_HTTP2_STREAM_ERROR: Stream closed with error code NGHTTP2_REFUSED_STREAM',
  rstCode: 7,
  response: false,
  serverStreams: 0
};

test('upstream maxSendHeaderBlockLength: an oversized request is refused on the client',
  async () => {
    const native = await arm(http2);
    assert.deepStrictEqual(native, NODE);
    assert.strictEqual(http2.constants.NGHTTP2_FRAME_SIZE_ERROR, 6);
    assert.strictEqual(http2.constants.NGHTTP2_REFUSED_STREAM, 7);

    const ours = await arm(h2lean);
    assert.deepStrictEqual(ours, native);
  });

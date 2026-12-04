// Port of node's `test/parallel/test-http2-options-max-headers-exceeds-nghttp2.js` at
// nodejs/node SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: two blocks around the 65536-byte nghttp2 threshold. A client that
// allows a 100000-byte outbound block sends a 90000-byte header and is expected to take
// the session down with error code 9; then a server that allows the same outbound block
// sends a 90000-byte additionalHeaders block and is expected to report a sessionError
// with the same code while the client sees a protocol error. The upstream file also
// checks `instanceof ServerHttp2Session` through a node internal, which is not an
// observable surface and is not ported.
//
// Adaptations: `common.hasCrypto`/`mustCall`/`expectsError` become recorded strings; the
// internal instanceof assertions are replaced by the server's public session events.
// In the first block the server is fixed to node:http2 and only the client varies; in
// the second the client is fixed to node:http2 and only the server varies, so each
// option is exercised on exactly one arm. No generated `date` header is compared.
//
// Node values pinned (read off the running v26.12.1 binary, three identical rounds):
// client oversize: GOAWAY(9, 1), client and request errors
// "ERR_HTTP2_SESSION_ERROR: Session closed with error code 9", request close code 9,
// server 'sessionError' ERR_HTTP2_ERROR, no server stream. Server oversize: server
// GOAWAY(9, 0), sessionError and session 'error'
// "ERR_HTTP2_SESSION_ERROR: Session closed with error code 9", session close code 9,
// stream close code 0, client and request errors "ERR_HTTP2_ERROR: Protocol error",
// request close code 2, no response. The relative order of the session and client
// events moved between rounds and is not pinned. Destroying the client immediately after
// the server session closed dropped its 'error' event in 3/3 rounds; with the 50 ms quiet
// window used here it arrived in 5/5 rounds.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

const BIG = 'A'.repeat(90000);
const OPTS = { maxSendHeaderBlockLength: 100000 };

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

// The client owns the oversized outbound block; the peer server is always node's.
async function clientOverArm(clientImpl) {
  const facts = {
    goaway: null, clientError: null, reqError: null, rstCode: null,
    serverSessionError: null, serverStreams: 0, response: false
  };
  let recording = true;
  const srv = http2.createServer();
  srv.on('error', () => {});
  srv.on('sessionError', (err) => {
    if (recording) {
      facts.serverSessionError = `${err.code}: ${err.message}`;
    }
  });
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
    client = clientImpl.connect(`http://127.0.0.1:${port}`, OPTS);
    client.on('error', (err) => {
      if (recording) {
        facts.clientError = `${err.code}: ${err.message}`;
      }
    });
    client.on('goaway', (code, last) => {
      if (recording) {
        facts.goaway = [code, last];
      }
    });
    const req = client.request({ 'test-header': BIG });
    req.on('response', () => {
      if (recording) {
        facts.response = true;
      }
    });
    req.on('error', (err) => {
      if (recording) {
        facts.reqError = `${err.code}: ${err.message}`;
      }
    });
    req.end();
    await withTimeout(new Promise((resolve) => req.once('close', resolve)),
      'oversized client request close', 6000);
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

// The server owns the oversized outbound block; the peer client is always node's.
async function serverOverArm(serverImpl) {
  const facts = {
    serverSessionError: null, serverSessionErrorName: null, goaway: null,
    streamCloseCode: null, sessionCloseCode: null, reqError: null, rstCode: null,
    clientError: null, serverStreams: 0, response: false
  };
  let recording = true;
  const srv = serverImpl.createServer(OPTS);
  srv.on('error', () => {});
  srv.on('sessionError', (err) => {
    if (recording) {
      facts.serverSessionError = `${err.code}: ${err.message}`;
      facts.serverSessionErrorName = err.name;
    }
  });
  let sessionClosed;
  const sessionDone = new Promise((resolve) => {
    sessionClosed = resolve;
  });
  srv.on('session', (session) => {
    session.on('error', () => {});
    session.on('goaway', (code, last) => {
      if (recording) {
        facts.goaway = [code, last];
      }
    });
    session.on('close', () => {
      if (recording) {
        facts.sessionCloseCode = session.goawayCode;
      }
      sessionClosed();
    });
  });
  srv.on('stream', (stream) => {
    if (recording) {
      facts.serverStreams++;
    }
    stream.on('error', () => {});
    stream.on('close', () => {
      if (recording) {
        facts.streamCloseCode = stream.rstCode;
      }
    });
    stream.additionalHeaders({ 'test-header': BIG });
    stream.respond();
    stream.end();
  });
  let client;
  try {
    const port = await listen(srv);
    client = http2.connect(`http://127.0.0.1:${port}`);
    client.on('error', (err) => {
      if (recording) {
        facts.clientError = `${err.code}: ${err.message}`;
      }
    });
    const req = client.request();
    req.on('response', () => {
      if (recording) {
        facts.response = true;
      }
    });
    req.on('error', (err) => {
      if (recording) {
        facts.reqError = `${err.code}: ${err.message}`;
      }
    });
    req.end();
    await withTimeout(new Promise((resolve) => req.once('close', resolve)),
      'oversized server request close', 6000);
    facts.rstCode = req.rstCode;
    await withTimeout(sessionDone, 'server session close', 6000);
    // The client's session 'error' for the GOAWAY is emitted on a later turn of the
    // loop; without this window a teardown can destroy the client before it lands.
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

const CLIENT_OVER_NODE = {
  goaway: [9, 1],
  clientError: 'ERR_HTTP2_SESSION_ERROR: Session closed with error code 9',
  reqError: 'ERR_HTTP2_SESSION_ERROR: Session closed with error code 9',
  rstCode: 9,
  serverSessionError: 'ERR_HTTP2_ERROR: Protocol error',
  serverStreams: 0,
  response: false
};

const SERVER_OVER_NODE = {
  serverSessionError: 'ERR_HTTP2_SESSION_ERROR: Session closed with error code 9',
  serverSessionErrorName: 'Error',
  goaway: [9, 0],
  streamCloseCode: 0,
  sessionCloseCode: 9,
  reqError: 'ERR_HTTP2_ERROR: Protocol error',
  rstCode: 2,
  clientError: 'ERR_HTTP2_ERROR: Protocol error',
  serverStreams: 1,
  response: false
};

test('upstream maxSendHeaderBlockLength: client block above nghttp2 threshold', async () => {
  const native = await clientOverArm(http2);
  assert.deepStrictEqual(native, CLIENT_OVER_NODE);
  assert.strictEqual(http2.constants.NGHTTP2_COMPRESSION_ERROR, 9);

  const ours = await clientOverArm(h2lean);
  assert.deepStrictEqual(ours, native);
});

test('upstream maxSendHeaderBlockLength: server block above nghttp2 threshold', async () => {
  const native = await serverOverArm(http2);
  assert.deepStrictEqual(native, SERVER_OVER_NODE);

  const ours = await serverOverArm(h2lean);
  assert.deepStrictEqual(ours, native);
});

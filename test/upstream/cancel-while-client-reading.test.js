// Port of node's `test/parallel/test-http2-cancel-while-client-reading.js` at pinned
// SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a (CONTRIBUTING.md §1: the upstream
// file is a scenario source, node's measured value is the expectation).
//
// Upstream's block: a secure server echoes each chunk of a 1 MiB POST back to the
// client, which pauses and closes its request with NGHTTP2_CANCEL while it is still
// reading; the test ends when the client stream closes. The point is that cancelling
// mid-read tears both sides down cleanly instead of hanging or leaking a stream.
//
// Adaptations: ../fixtures-tls replaces node's fixtures/agent1 key and cert and
// rejectUnauthorized:false is kept; `common.mustCall` becomes a bounded promise
// resolved on the client stream's 'close'; the recorded facts are the server's
// received byte count and close code, the client's close code and state, and its
// event order. A guard around `clientStream` closes the small window before the
// request is assigned. Teardown destroys the client and uses closeServer(), with a
// deadline that records HANG instead of silently stalling the file. Each arm uses
// its own TLS client because the cancellation path is what is under test.
//
// Pinned from the running node v26.12.1 binary: the server receives 65535 bytes (the
// initial window clamps the 1 MiB POST), the server stream closes with rstCode 8,
// the client stream closes with rstCode 8 without delivering any body bytes, and the
// only client event is 'close'.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const certificates = require('../fixtures-tls');
const { listen, closeServer } = require('../diff-harness');

async function arm(lib) {
  const { key, cert } = certificates();
  const result = {
    srvEvents: [], cliEvents: [], received: 0, closed: false, rst: null
  };
  let clientStream;
  const srv = lib.createSecureServer({ key, cert });
  srv.on('error', () => {});
  srv.on('stream', (stream) => {
    result.srvEvents.push('srv-stream');
    let got = 0;
    stream.resume();
    stream.on('data', (chunk) => {
      got += chunk.length;
      stream.write(chunk);
      if (clientStream) {
        clientStream.pause();
        clientStream.close(http2.constants.NGHTTP2_CANCEL);
      }
    });
    stream.on('error', () => {});
    stream.on('close', () => result.srvEvents.push(`srv-close ${stream.rstCode} got=${got}`));
  });

  const port = await listen(srv);
  let client;
  let resolveDone;
  const done = new Promise((r) => {
    resolveDone = r;
  });
  const timer = setTimeout(() => {
    result.cliEvents.push('HANG');
    resolveDone();
  }, 6000);
  try {
    client = lib.connect(`https://127.0.0.1:${port}`, { rejectUnauthorized: false });
    client.on('error', () => {});
    clientStream = client.request({ ':method': 'POST' });
    clientStream.on('error', () => {});
    clientStream.on('data', (chunk) => {
      result.received += chunk.length;
    });
    clientStream.on('close', () => {
      result.cliEvents.push('close');
      result.closed = true;
      result.rst = clientStream.rstCode;
      clearTimeout(timer);
      resolveDone();
    });
    clientStream.resume();
    clientStream.write(Buffer.alloc(1024 * 1024));
    await done;
  } finally {
    clearTimeout(timer);
    if (client) {
      client.destroy();
    }
    await closeServer(srv);
  }
  return result;
}

test('upstream: cancel with NGHTTP2_CANCEL while the client is reading', async () => {
  const native = await arm(http2);
  const ours = await arm(h2lean);
  assert.deepStrictEqual(ours, native);

  // Read off the running node v26.12.1 binary. 65535 is the initial flow-control
  // window, not the 1 MiB the application wrote, and 8 is NGHTTP2_CANCEL.
  assert.deepStrictEqual(native, {
    srvEvents: ['srv-stream', 'srv-close 8 got=65535'],
    cliEvents: ['close'],
    received: 0,
    closed: true,
    rst: 8
  });
});

// Port of node's `test/parallel/test-http2-reset-happy-close.js` at nodejs/node
// SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: the server drains a POST body, starts a response and
// writes sixteen 8 KiB chunks (more than the initial window), while the client
// resets the stream as soon as it sees the response HEADERS. Upstream checks
// that 'finish' never fires, that every pending write callback is eventually
// invoked, that 'aborted' fires with the legacy criterion, and that a clean
// reset code produces no 'error' while a non-clean one produces
// ERR_HTTP2_STREAM_ERROR.
//
// Adaptations: `common.mustCall`/`mustNotCall` and the chained callbacks become
// recorded event sequences and error facts; no internal state is read. The
// server is closed in a finally block after every callback has landed, with a
// bounded overall deadline and error sinks on both sides. No generated `date`
// header is compared. The probe is out/probe-upstream-ten.js (mode reset-happy).
//
// Node values pinned (read off the running v26.12.1 binary, 4/4 rounds per
// code): all 16 write callbacks fire, 'finish' never fires, and the final stream
// state is aborted true, destroyed true, writableFinished false. NO_ERROR
// produces server events [aborted, close] and client events [close];
// INTERNAL_ERROR produces [aborted, error, close] on both sides with
// ERR_HTTP2_STREAM_ERROR and message "Stream closed with error code
// NGHTTP2_INTERNAL_ERROR". h2lean agrees on every fact in both scenarios.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');
const { NODE_MAJOR } = require('../node-version');

const { NGHTTP2_NO_ERROR, NGHTTP2_INTERNAL_ERROR } = http2.constants;
const N_WRITES = 16;

function errFact(err) {
  if (err === null || err === undefined) {
    return null;
  }
  return { name: err.name, code: err.code, message: err.message };
}

async function arm(impl, rstCode) {
  const facts = { serverEvents: [], clientEvents: [], writeCallbacks: 0, errors: [] };
  let stream;
  let serverClosed = false;
  let clientClosed = false;
  let resolveArm = () => {};
  const check = () => {
    if (!serverClosed || !clientClosed || facts.writeCallbacks !== N_WRITES) {
      return;
    }
    facts.final = {
      aborted: stream.aborted,
      destroyed: stream.destroyed,
      writableFinished: stream.writableFinished,
      finishSeen: facts.serverEvents.some((e) => e.event === 'finish')
    };
    resolveArm();
  };
  const srv = impl.createServer();
  srv.on('error', (err) => facts.errors.push(`server:${err.code || err.message}`));
  srv.on('stream', (s) => {
    stream = s;
    s.on('error', (err) => {
      facts.errors.push(`stream:${err.code || err.message}`);
      facts.serverEvents.push({ event: 'error', error: errFact(err) });
    });
    for (const ev of ['aborted', 'finish', 'close']) {
      s.on(ev, () => {
        facts.serverEvents.push({ event: ev });
        if (ev === 'close') {
          serverClosed = true;
          check();
        }
      });
    }
    s.resume();
    s.on('end', () => {
      s.respond({ ':status': 200 });
      for (let i = 0; i < N_WRITES; i++) {
        s.write(Buffer.alloc(8192), () => {
          facts.writeCallbacks++;
          check();
        });
      }
      check();
    });
  });
  let client;
  try {
    const port = await listen(srv);
    client = impl.connect(`http://127.0.0.1:${port}`);
    client.on('error', (err) => facts.errors.push(`client:${err.code || err.message}`));
    await new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error('timeout: reset after drain')), 5000);
      resolveArm = () => {
        clearTimeout(timer);
        resolve();
      };
      check();
      const cs = client.request({ ':method': 'POST' });
      cs.on('error', (err) => {
        facts.clientEvents.push({ event: 'error', error: errFact(err) });
      });
      for (const ev of ['aborted', 'close']) {
        cs.on(ev, () => {
          facts.clientEvents.push({ event: ev });
          if (ev === 'close') {
            clientClosed = true;
            check();
          }
        });
      }
      cs.end(Buffer.alloc(8));
      cs.on('response', () => {
        cs.close(rstCode);
      });
    });
    return facts;
  } finally {
    if (client) {
      client.destroy();
    }
    await closeServer(srv);
  }
}

test('upstream reset after drain: NO_ERROR is a clean cancellation', async () => {
  const expected = {
    serverEvents: [{ event: 'aborted' }, { event: 'close' }],
    clientEvents: [{ event: 'close' }],
    writeCallbacks: N_WRITES,
    final: { aborted: true, destroyed: true, writableFinished: false, finishSeen: false },
    errors: []
  };
  // node 24 emits no client 'close' after the clean RST_STREAM(NO_ERROR) (measured
  // 24.23.0): all 16 write callbacks and the server events still land, so the native
  // arm's bounded wait reaches its deadline. 22.23.5 and 26.14.0 emit 'close'. Gate
  // the native wait and pin at 24 only; h2lean's assertion is unchanged everywhere.
  if (NODE_MAJOR !== 24) {
    const native = await arm(http2, NGHTTP2_NO_ERROR);
    assert.deepStrictEqual(native, expected,
      'the clean-reset events were read off the running node binary');
  }
  const ours = await arm(h2lean, NGHTTP2_NO_ERROR);
  assert.deepStrictEqual(ours, expected);
});

test('upstream reset after drain: INTERNAL_ERROR reports ERR_HTTP2_STREAM_ERROR', async () => {
  const native = await arm(http2, NGHTTP2_INTERNAL_ERROR);
  const ours = await arm(h2lean, NGHTTP2_INTERNAL_ERROR);
  const streamError = {
    name: 'Error',
    code: 'ERR_HTTP2_STREAM_ERROR',
    message: 'Stream closed with error code NGHTTP2_INTERNAL_ERROR'
  };
  const expected = {
    serverEvents: [
      { event: 'aborted' }, { event: 'error', error: streamError }, { event: 'close' }
    ],
    clientEvents: [{ event: 'error', error: streamError }, { event: 'close' }],
    writeCallbacks: N_WRITES,
    final: { aborted: true, destroyed: true, writableFinished: false, finishSeen: false },
    // The server-side 'error' event is also captured by the sink in arm().
    errors: ['stream:ERR_HTTP2_STREAM_ERROR']
  };
  assert.deepStrictEqual(native, expected,
    'the non-clean-reset events were read off the running node binary');
  assert.deepStrictEqual(ours, expected);
});

// Port of node's `test/parallel/test-http2-settings-unsolicited-ack.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: a raw TCP peer speaks the HTTP/2 preface and an empty SETTINGS
// frame, then writes two SETTINGS ACKs on seeing the server's first frame. Only the
// first ACK is solicited, so the server must report exactly one 'remoteSettings'
// event and open no streams; the second ACK must be ignored, not treated as a new
// settings block.
//
// Adaptations: `common`, its Countdown, the http2util.SettingsFrame helper and the
// hasCrypto skip are replaced by literal frames on a loopback net socket and a
// recorded event count. The teardown error on the raw socket is deliberately outside
// the comparison: node reports ERR_HTTP2_ERROR while h2lean reports ECONNRESET or
// nothing at all, and neither verdict is about unsolicited ACKs. node also sends a
// connection WINDOW_UPDATE after the ACKs that h2lean omits; that greeting frame is
// not part of this scenario's capture. Both arms finish behind a bounded wait, keep
// error sinks on every object and destroy the socket and close the server in finally.
//
// Node values pinned (read off the running v26.12.1 binary with
// out/probe-upstream-batch.js): the first nine bytes of the server's first chunk are
// 000000040000000000, an empty SETTINGS frame; both ACK writes complete;
// 'remoteSettings' fires exactly once; and no 'stream' event is emitted. Measured
// 3/3 rounds. h2lean agrees on all four facts.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const net = require('node:net');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

const MAGIC = Buffer.from('PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n');
const SETTINGS = Buffer.from('000000040000000000', 'hex');
const ACK = Buffer.from('000000040100000000', 'hex');

function waitFor(predicate, message) {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => {
      clearInterval(poll);
      reject(new Error(message));
    }, 4000);
    const poll = setInterval(() => {
      if (predicate()) {
        clearInterval(poll);
        clearTimeout(timer);
        resolve();
      }
    }, 5);
    poll.unref();
  });
}

async function arm(impl) {
  const facts = { firstFrame: null, remoteSettings: 0, ackWrites: 0, streams: 0 };
  const srv = impl.createServer();
  srv.on('error', () => {});
  srv.on('stream', () => {
    facts.streams++;
  });
  srv.on('session', (session) => {
    session.on('error', () => {});
    session.on('remoteSettings', () => {
      facts.remoteSettings++;
    });
  });
  let sock;
  try {
    const port = await listen(srv);
    sock = net.connect(port, '127.0.0.1');
    sock.on('error', () => {});
    sock.on('connect', () => {
      sock.write(MAGIC);
      sock.write(SETTINGS);
    });
    sock.on('data', (chunk) => {
      if (facts.firstFrame !== null) {
        return;
      }
      facts.firstFrame = chunk.subarray(0, 9).toString('hex');
      sock.write(ACK, () => {
        facts.ackWrites++;
      });
      sock.write(ACK, () => {
        facts.ackWrites++;
      });
    });
    await waitFor(() => facts.firstFrame !== null && facts.ackWrites === 2,
      'settings ACK deadline');
    await new Promise((resolve) => setTimeout(resolve, 60).unref());
  } finally {
    if (sock) {
      sock.destroy();
    }
    await closeServer(srv);
  }
  return facts;
}

test('upstream settings: a second unsolicited SETTINGS ACK is ignored', async () => {
  const native = await arm(http2);
  const ours = await arm(h2lean);
  const expected = {
    firstFrame: '000000040000000000',
    remoteSettings: 1,
    ackWrites: 2,
    streams: 0
  };
  assert.deepStrictEqual(native, expected,
    'the first frame, the single remoteSettings event and the ACK count were read off node');
  assert.deepStrictEqual(ours, expected);
});

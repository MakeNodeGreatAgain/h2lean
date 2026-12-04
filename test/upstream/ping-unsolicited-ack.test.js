// Port of node's `test/parallel/test-http2-ping-unsolicited-ack.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: a raw TCP client speaks the HTTP/2 client preface and an
// empty SETTINGS frame, then sends a PING frame carrying the ACK flag although
// no PING was ever received. The server must treat the unsolicited ACK as a
// protocol error: its session emits ERR_HTTP2_ERROR with message "Protocol
// error", closes without ever emitting a stream, and the peer sees a GOAWAY.
// Upstream notes that an error on the raw client itself is timing-dependent and
// deliberately does not assert it; this port keeps an error sink on that socket.
//
// Adaptations: `common`, `common.mustCall`, `common.mustNotCall`,
// `common.expectsError`, `common.hasCrypto` and node's internal http2 test frame
// builders are replaced by hand-built frame bytes and recorded facts. The
// loopback port comes from listen(); a short gap between the SETTINGS frame and
// the PING ACK lets each stack finish its SETTINGS ACK before the refusal, so the
// wire transcript is deterministic on both arms. A single 250 ms settle (or an
// earlier session close) bounds the wait, and the raw socket and server are
// destroyed/closed in a finally block. No `date` header takes part here: no
// response is generated.
//
// Node values pinned (read off the running v26.12.1 binary with scratch probe
// out/probe-fix-server-ping-ack.js): one session, zero streams, one session
// error { name: 'Error', code: 'ERR_HTTP2_ERROR', message: 'Protocol error' },
// one session close, no 'goaway' JS event, and the client's bytes are an empty
// SETTINGS frame, its SETTINGS ACK, then GOAWAY(length 8, last stream 0, error 2).
// h2lean now produces the same transcript on the same script.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const net = require('node:net');
const { listen, closeServer } = require('../diff-harness');

const MAGIC = Buffer.from('PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n');
const PING_ACK_PAYLOAD = Buffer.from([1, 2, 3, 4, 5, 6, 7, 8]);

function frame(type, flags, payload) {
  const bytes = payload || Buffer.alloc(0);
  const out = Buffer.alloc(9 + bytes.length);
  out.writeUIntBE(bytes.length, 0, 3);
  out[3] = type;
  out[4] = flags;
  bytes.copy(out, 9);
  return out;
}

async function arm(impl) {
  const facts = { sessions: 0, streams: 0, errors: [], closes: 0, goaways: [] };
  const srv = impl.createServer();
  srv.on('error', (err) => facts.errors.push(`server:${err.code || err.message}`));
  srv.on('stream', () => {
    facts.streams++;
  });
  srv.on('session', (session) => {
    facts.sessions++;
    session.on('error', (err) => {
      // ECONNRESET is the raw socket being torn down in finally, not a verdict.
      if (err.code === 'ECONNRESET') {
        return;
      }
      facts.errors.push({ name: err.name, code: err.code, message: err.message });
    });
    session.on('close', () => {
      facts.closes++;
    });
    session.on('goaway', (code, last) => facts.goaways.push([code, last]));
  });
  let socket;
  try {
    const port = await listen(srv);
    socket = net.connect(port, '127.0.0.1');
    let bytes = Buffer.alloc(0);
    socket.on('data', (chunk) => {
      bytes = Buffer.concat([bytes, chunk]);
    });
    socket.on('error', () => {});
    await new Promise((resolve) => {
      let done = false;
      const finish = () => {
        if (!done) {
          done = true;
          clearTimeout(timer);
          resolve();
        }
      };
      const timer = setTimeout(finish, 250);
      const poll = setInterval(() => {
        if (facts.closes) {
          clearInterval(poll);
          finish();
        }
      }, 5);
      poll.unref();
      socket.on('connect', () => {
        socket.write(MAGIC, () => {
          socket.write(frame(4, 0), () => {
            setTimeout(() => socket.write(frame(6, 1, PING_ACK_PAYLOAD)), 20);
          });
        });
      });
    });
    // The session's 'close' can fire before the GOAWAY has reached the raw socket:
    // let the pending bytes arrive before recording them.
    await new Promise((resolve) => setTimeout(resolve, 30).unref());
    facts.clientBytesHex = bytes.toString('hex');
  } finally {
    if (socket) {
      socket.destroy();
    }
    await closeServer(srv);
  }
  return facts;
}

test('upstream ping-unsolicited-ack: node closes an unsolicited PING ACK session', async () => {
  const native = await arm(http2);
  const ours = await arm(h2lean);
  assert.deepStrictEqual(native, {
    sessions: 1,
    streams: 0,
    errors: [{ name: 'Error', code: 'ERR_HTTP2_ERROR', message: 'Protocol error' }],
    closes: 1,
    goaways: [],
    clientBytesHex: '0000000400000000000000000401000000000000080700000000000000000000000002'
  }, 'the protocol error, close and GOAWAY bytes were read off the running node binary');
  assert.deepStrictEqual(ours, native);
});

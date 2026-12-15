// nghttp2's "glitch" limiter: frames RFC 9113 5.5 makes us discard are not free. Charged
// classes here are deprecated PRIORITY (RFC 9113 5.5/6.3) and unknown extension types; nghttp2
// 1.71's session_update_glitch_ratelim drains one token per frame from a 10000-token bucket that
// gains 330 per elapsed integer second (lib/nghttp2_session.c, lib/nghttp2_session.h:106-107).
// Measured live on node v26.15.0 with tools/probe-glitch.js, both roles and both classes: the
// 10001st discarded frame inside one clock second draws GOAWAY(last=0, code=11) with empty debug,
// ERR_HTTP2_ERROR "Protocol error" (errno -505) and error->close on the session; node emits no
// local 'goaway' event for a GOAWAY it sends. The earlier 10000 are fully ignored.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const net = require('node:net');
const http2 = require('node:http2');
const h2lean = require('../index');
const f = require('../lib/frames');
const { closeServer } = require('./diff-harness');

const BURST = 10000;
const ENHANCE_YOUR_CALM = 11;
const MAGIC = Buffer.from('PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n');
const EMPTY = Buffer.alloc(0);

function frame(type, flags, sid, payload) {
  const head = Buffer.alloc(f.HEADER_LEN);
  f.writeHeader(head, 0, payload.length, type, flags, sid);
  return Buffer.concat([head, payload]);
}

// One write with all the frames: the whole flood is parsed in the same read batch, so no
// second-boundary refill can break the boundary (the fatal case has 2000 frames of slack).
function flood(kind, count) {
  const one = kind === 'priority'
    ? frame(f.PRIORITY, 0, 1, Buffer.from([0x80, 0, 0, 0, 0x0f]))
    : frame(0xbf, 0, 0, EMPTY);
  const buf = Buffer.allocUnsafe(count * one.length);
  for (let i = 0; i < buf.length; i += one.length) {
    one.copy(buf, i);
  }
  return buf;
}

// A parser that reads only whole frames off the raw peer's socket and keeps the first GOAWAY.
function reader() {
  let acc = Buffer.alloc(0);
  const out = { goaway: null };
  return {
    out,
    feed(d) {
      acc = Buffer.concat([acc, d]);
      while (acc.length >= f.HEADER_LEN) {
        const len = (acc[0] << 16) | (acc[1] << 8) | acc[2];
        if (acc.length < f.HEADER_LEN + len) {
          return;
        }
        const type = acc[3];
        const payload = acc.subarray(f.HEADER_LEN, f.HEADER_LEN + len);
        acc = acc.subarray(f.HEADER_LEN + len);
        if (type === f.GOAWAY && out.goaway === null) {
          out.goaway = { last: payload.readUInt32BE(0), code: payload.readUInt32BE(4),
            debug: payload.subarray(8).toString('latin1') };
        }
      }
    }
  };
}

// A raw peer speaks just enough HTTP/2 to feed the flood: client role = raw server answering
// the client's preface, server role = raw client that sends the preface and SETTINGS itself.
// The transcript is the wire GOAWAY, the session's own events and the error shape; it resolves
// on the terminal frame, not on a bare deadline (CONTRIBUTING.md 2).
async function probe(impl, role, kind, count, settle) {
  const rd = reader();
  const events = [];
  let sess = null;
  let sock = null;
  let srv = null;
  let resolveDone = null;
  const done = new Promise((resolve) => {
    resolveDone = resolve;
  });

  const attach = (s) => {
    sess = s;
    s.on('goaway', (code) => events.push(`goaway:${code}`));
    s.on('error', (e) => events.push({ code: e.code, message: e.message, errno: e.errno }));
    s.on('close', () => {
      events.push('close');
      check();
    });
  };
  const check = () => {
    if (rd.out.goaway !== null && events.includes('close')) {
      resolveDone();
    }
  };
  const onData = (d) => {
    rd.feed(d);
    check();
  };

  if (role === 'client') {
    srv = net.createServer((s) => {
      sock = s;
      s.on('error', () => {});
      let buf = Buffer.alloc(0);
      const start = (d) => {
        buf = Buffer.concat([buf, d]);
        if (buf.length < f.PREFACE_LEN) {
          return;
        }
        s.removeListener('data', start);
        s.write(frame(f.SETTINGS, 0, 0, EMPTY));
        s.write(flood(kind, count));
        s.on('data', onData);
      };
      s.on('data', start);
    });
    await new Promise((resolve) => srv.listen(0, '127.0.0.1', resolve));
    sess = impl.connect(`http://127.0.0.1:${srv.address().port}`);
    attach(sess);
  } else {
    srv = impl.createServer(() => {});
    srv.on('session', attach);
    await new Promise((resolve) => srv.listen(0, '127.0.0.1', resolve));
    sock = net.connect(srv.address().port, '127.0.0.1', () => {
      sock.on('error', () => {});
      sock.on('data', onData);
      sock.write(Buffer.concat([MAGIC, frame(f.SETTINGS, 0, 0, EMPTY), flood(kind, count)]));
    });
  }

  const timer = setTimeout(resolveDone, settle);
  await done;
  clearTimeout(timer);
  const out = { goaway: rd.out.goaway, events: events.slice() };
  if (sess !== null) {
    sess.destroy();
  }
  if (sock !== null) {
    sock.destroy();
  }
  await closeServer(srv);
  return out;
}

test('a full glitch bucket is silently discarded on both stacks', async () => {
  for (const role of ['client', 'server']) {
    const r = await probe(h2lean, role, 'unknown', BURST, 120);
    assert.deepStrictEqual(r, { goaway: null, events: [] },
      `${role} reacted to a legal burst of ignored frames: ${JSON.stringify(r)}`);
    const n = await probe(http2, role, 'unknown', BURST, 120);
    assert.deepStrictEqual(n, { goaway: null, events: [] },
      `${role}: node reacted to the same burst: ${JSON.stringify(n)}`);
  }
});

test('past the bucket both stacks copy node\'s glitch fatal for every role and class', async () => {
  const expected = {
    goaway: { last: 0, code: ENHANCE_YOUR_CALM, debug: '' },
    events: [
      { code: 'ERR_HTTP2_ERROR', message: 'Protocol error', errno: -505 },
      'close'
    ]
  };
  for (const role of ['client', 'server']) {
    for (const kind of ['unknown', 'priority']) {
      const n = await probe(http2, role, kind, BURST + 2000, 800);
      assert.deepStrictEqual(n, expected, `node's transcript changed: ${JSON.stringify(n)}`);
      const r = await probe(h2lean, role, kind, BURST + 2000, 800);
      assert.deepStrictEqual(r, n, `${role}/${kind} diverged from node: ${JSON.stringify(r)}`);
    }
  }
});

test('the glitch bucket refills per elapsed second and caps at the burst', () => {
  // White-box: the limiter is one method with no dependency on the socket or the role.
  const sess = Object.create(h2lean.Http2Session.prototype);
  let fatals = 0;
  sess._fatalGlitch = () => {
    fatals++;
    return false;
  };
  const now = (Date.now() / 1000) | 0;
  sess._glitchSec = now - 40; // nghttp2 gains 330 per second, far more than the burst
  sess._glitchTokens = 0;
  assert.strictEqual(sess._chargeGlitch(), true, 'an empty bucket must refill before charging');
  assert.strictEqual(sess._glitchTokens, BURST - 1, 'a refill must cap at the burst');
  assert.strictEqual(fatals, 0);
  for (let i = 1; i < BURST; i++) {
    assert.strictEqual(sess._chargeGlitch(), true);
  }
  assert.strictEqual(sess._glitchTokens, 0);
  assert.strictEqual(sess._chargeGlitch(), false, 'the 10001st charge must be fatal');
  assert.strictEqual(sess._chargeGlitch(), false, 'a fatal bucket stays empty until a new second');
  assert.strictEqual(fatals, 2);
});

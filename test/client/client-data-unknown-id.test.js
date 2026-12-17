// DATA on ids that are not normal open client streams. node v26.15.0 measured with a
// raw h2c peer and a fresh connection per class: an idle id (sid 0, an even id above the
// highest PUSH_PROMISE id, or an odd id above the highest id the client opened) is a
// connection error with an id-specific GOAWAY debug string; an id the client used and
// retired (closed, reset, or skipped below the highest opened) is discarded WITH a
// connection WINDOW_UPDATE; a stream still in the table whose response already carried
// END_STREAM (client half-closed(remote)) is GOAWAY(STREAM_CLOSED) with the stream
// error before its close. These pins are node's values, not h2lean's.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const net = require('node:net');
const http2 = require('node:http2');
const h2lean = require('../../index');
const f = require('../../lib/frames');

const MAX_FRAME = 16384;
const STATUS200 = Buffer.from([0x08, 0x03, 0x32, 0x30, 0x30]); // :status 200

function frame(type, flags, sid, payload) {
  const len = payload === undefined ? 0 : payload.length;
  const head = Buffer.alloc(f.HEADER_LEN);
  f.writeHeader(head, 0, len, type, flags, sid);
  return len === 0 ? head : Buffer.concat([head, payload]);
}

// 3 x 16384 = 49152: over nghttp2's 32768 credit threshold but under the 65535
// connection window, so the credit is observable without a flow-control verdict.
function dataBurst(sid) {
  const out = [];
  for (let i = 0; i < 3; i++) {
    out.push(frame(f.DATA, 0, sid, Buffer.alloc(MAX_FRAME, 0x78)));
  }
  return Buffer.concat(out);
}

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

// Raw peer: completes the handshake, answers each request HEADERS with `hooks.answer(sid)`,
// and records every frame the client sends. hooks.setup drives the client (requests, the
// abnormal DATA, and a later request used to read connection survival).
async function withPeer(impl, hooks) {
  const transcript = [];
  const events = [];
  const sockets = [];
  let sock = null;
  const srv = net.createServer((s) => {
    sock = s;
    sockets.push(s);
    s.on('error', () => {});
    s.write(frame(f.SETTINGS, 0, 0));
    let preface = false;
    let pending = Buffer.alloc(0);
    s.on('data', (d) => {
      pending = pending.length === 0 ? d : Buffer.concat([pending, d]);
      if (!preface) {
        if (pending.length < f.PREFACE_LEN) {
          return;
        }
        pending = pending.subarray(f.PREFACE_LEN);
        preface = true;
      }
      while (pending.length >= f.HEADER_LEN) {
        const len = (pending[0] << 16) | (pending[1] << 8) | pending[2];
        if (pending.length < f.HEADER_LEN + len) {
          break;
        }
        const type = pending[3];
        const flags = pending[4];
        const sid = pending.readUInt32BE(5) & 0x7fffffff;
        const body = pending.subarray(f.HEADER_LEN, f.HEADER_LEN + len);
        pending = pending.subarray(f.HEADER_LEN + len);
        if (type === f.SETTINGS && !(flags & f.F_ACK)) {
          s.write(frame(f.SETTINGS, f.F_ACK, 0));
        }
        if (type === f.HEADERS && (sid & 1)) {
          transcript.push({ type: 'request', sid });
          if (hooks.answer) {
            hooks.answer(sid, (fr) => s.write(fr));
          }
        } else if (type === f.WINDOW_UPDATE && sid === 0) {
          transcript.push({ type: 'credit', inc: body.readUInt32BE(0) });
        } else if (type === f.RST_STREAM) {
          transcript.push({ type: 'rst', sid, code: body.readUInt32BE(0) });
        } else if (type === f.GOAWAY) {
          transcript.push({ type: 'goaway', code: body.readUInt32BE(4),
            last: body.readUInt32BE(0), debug: body.subarray(8).toString('latin1') });
        }
      }
    });
  });
  await new Promise((resolve) => srv.listen(0, '127.0.0.1', resolve));
  const sess = impl.connect(`http://127.0.0.1:${srv.address().port}`);
  sess.on('error', (e) => events.push(`session error ${e.code}`));
  sess.on('close', () => events.push('session close'));
  const ctx = {
    sess, events, transcript,
    send: (fr) => {
      if (sock !== null && !sock.destroyed) {
        sock.write(fr);
      }
    },
    sids: () => transcript.filter((x) => x.type === 'request').map((x) => x.sid),
    watch: (req, label) => {
      req.on('error', (e) => events.push(`${label} error ${e.code}`));
      req.on('data', () => {});
      req.on('end', () => events.push(`${label} end`));
      req.on('close', () => events.push(`${label} close`));
    },
    later: () => {
      try {
        const req = sess.request({ ':path': '/later' });
        ctx.watch(req, 'later');
        req.end();
      } catch (e) {
        events.push(`later threw ${e.code}`);
      }
    }
  };
  try {
    await hooks.setup(ctx);
    await sleep(hooks.wait === undefined ? 900 : hooks.wait);
    return { transcript, events, before: hooks.before };
  } finally {
    sess.destroy();
    for (const s of sockets) {
      s.destroy();
    }
    srv.close();
  }
}

function response(sid, send, end) {
  send(frame(f.HEADERS, f.F_END_HEADERS | (end ? f.F_END_STREAM : 0), sid, STATUS200));
}

async function assertFatal(hooks, code, debug) {
  for (const [who, impl] of [['node', http2], ['h2lean', h2lean]]) {
    const { transcript, events, before } = await withPeer(impl, hooks);
    const joined = events.join(' | ');
    const go = transcript.filter((x) => x.type === 'goaway');
    assert.strictEqual(go.length, 1, `${who}: expected one GOAWAY (${joined})`);
    assert.strictEqual(go[0].code, code, `${who}: GOAWAY code ${go[0].code} (${joined})`);
    assert.strictEqual(go[0].debug, debug, `${who}: GOAWAY debug ${JSON.stringify(go[0].debug)}`);
    assert.strictEqual(go[0].last, 0, `${who}: GOAWAY last ${go[0].last}`);
    assert.ok(!transcript.some((x) => x.type === 'credit'),
      `${who}: credited the window for an idle/fatal frame (${joined})`);
    assert.ok(!transcript.some((x) => x.type === 'rst'),
      `${who}: sent a RST_STREAM (${joined})`);
    assert.ok(events.includes('session error ERR_HTTP2_ERROR'),
      `${who}: no session error (${joined})`);
    const reqs = transcript.filter((x) => x.type === 'request');
    assert.ok(reqs.length === before,
      `${who}: a later request reached the wire (${reqs.length} vs ${before})`);
  }
}

async function assertCreditSurvives(hooks, expectReset) {
  for (const [who, impl] of [['node', http2], ['h2lean', h2lean]]) {
    const { transcript, events, before } = await withPeer(impl, hooks);
    const joined = events.join(' | ');
    assert.ok(!transcript.some((x) => x.type === 'goaway'),
      `${who}: GOAWAY for a discarded id (${joined})`);
    assert.ok(!events.some((e) => e.includes('error')),
      `${who}: error for a discarded id (${joined})`);
    const credit = transcript.filter((x) => x.type === 'credit');
    assert.ok(credit.length > 0 && credit.some((x) => x.inc > 0),
      `${who}: no connection WINDOW_UPDATE for the discarded bytes (${joined})`);
    const rst = transcript.filter((x) => x.type === 'rst');
    if (expectReset) {
      assert.deepStrictEqual(rst, [{ type: 'rst', sid: 1, code: 8 }],
        `${who}: unexpected RST_STREAMs (${joined})`);
    } else {
      assert.ok(rst.length === 0, `${who}: sent a RST_STREAM (${joined})`);
    }
    const reqs = transcript.filter((x) => x.type === 'request');
    assert.ok(reqs.length > before,
      `${who}: the session did not survive (${reqs.length} vs ${before})`);
  }
}

test('DATA on stream 0: GOAWAY(PROTOCOL_ERROR) "DATA: stream_id == 0", no credit', async () => {
  await assertFatal({
    answer: (sid, send) => response(sid, send, true),
    before: 1,
    setup: async (ctx) => {
      const req = ctx.sess.request({ ':path': '/' });
      ctx.watch(req, 'req');
      req.end();
      await sleep(120);
      ctx.send(dataBurst(0));
      await sleep(120);
      ctx.later();
    }
  }, f.PROTOCOL_ERROR, 'DATA: stream_id == 0');
});

test('a straddling DATA frame on stream 0: one fatal, decided once for the whole frame', async () => {
  await assertFatal({
    answer: (sid, send) => response(sid, send, true),
    before: 1,
    setup: async (ctx) => {
      const req = ctx.sess.request({ ':path': '/' });
      ctx.watch(req, 'req');
      req.end();
      await sleep(120);
      // One DATA frame cut across two reads: the shared split path calls _accountData
      // once, when the frame begins -- not again for each payload view.
      const buf = dataBurst(0);
      ctx.send(buf.subarray(0, f.HEADER_LEN + 1));
      await sleep(20);
      ctx.send(buf.subarray(f.HEADER_LEN + 1));
      await sleep(120);
      ctx.later();
    }
  }, f.PROTOCOL_ERROR, 'DATA: stream_id == 0');
});

test('DATA on an even id never promised: GOAWAY(PROTOCOL_ERROR) "DATA: stream in idle"', async () => {
  await assertFatal({
    answer: (sid, send) => response(sid, send, true),
    before: 1,
    setup: async (ctx) => {
      const req = ctx.sess.request({ ':path': '/' });
      ctx.watch(req, 'req');
      req.end();
      await sleep(120);
      ctx.send(dataBurst(2));
      await sleep(120);
      ctx.later();
    }
  }, f.PROTOCOL_ERROR, 'DATA: stream in idle');
});

test('DATA on an odd id above the highest opened: "DATA: stream in idle"', async () => {
  await assertFatal({
    answer: (sid, send) => response(sid, send, true),
    before: 2,
    setup: async (ctx) => {
      const a = ctx.sess.request({ ':path': '/a' });
      ctx.watch(a, 'a'); a.end();
      const b = ctx.sess.request({ ':path': '/b' });
      ctx.watch(b, 'b'); b.end();
      await sleep(120);
      ctx.send(dataBurst(9));
      await sleep(120);
      ctx.later();
    }
  }, f.PROTOCOL_ERROR, 'DATA: stream in idle');
});

test('DATA on a retired id below the highest opened while another stream is live: discard, credit, survive', async () => {
  await assertCreditSurvives({
    answer: (sid, send) => response(sid, send, sid !== 5),
    before: 3,
    setup: async (ctx) => {
      for (const p of ['/a', '/b', '/c']) {
        const req = ctx.sess.request({ ':path': p });
        ctx.watch(req, p);
        req.end();
      }
      await sleep(160);
      ctx.send(dataBurst(3));
      await sleep(160);
      ctx.later();
    }
  });
});

test('DATA on a fully closed request stream: discard, credit, survive', async () => {
  await assertCreditSurvives({
    answer: (sid, send) => response(sid, send, true),
    before: 1,
    setup: async (ctx) => {
      const req = ctx.sess.request({ ':path': '/' });
      ctx.watch(req, 'req');
      req.end();
      await sleep(200);
      ctx.send(dataBurst(1));
      await sleep(160);
      ctx.later();
    }
  });
});

test('DATA after a client RST_STREAM: discard, credit, survive', async () => {
  await assertCreditSurvives({
    // Keep the response body open so the stream is still in the table at reset time.
    answer: (sid, send) => response(sid, send, false),
    before: 1,
    setup: async (ctx) => {
      const req = ctx.sess.request({ ':path': '/' });
      ctx.watch(req, 'req');
      req.end();
      await sleep(120);
      req.close(8); // NGHTTP2_CANCEL
      await sleep(120);
      ctx.send(dataBurst(1));
      await sleep(160);
      ctx.later();
    }
  }, true);
});

test('DATA on a half-closed(remote) stream: GOAWAY(STREAM_CLOSED), stream error before close', async () => {
  for (const [who, impl] of [['node', http2], ['h2lean', h2lean]]) {
    const { transcript, events } = await withPeer(impl, {
      answer: (sid, send) => response(sid, send, true),
      setup: async (ctx) => {
        // No local END_STREAM: the response ends the remote half only.
        const req = ctx.sess.request({ ':path': '/' }, { endStream: false });
        ctx.watch(req, 'req');
        await sleep(160);
        ctx.send(dataBurst(1));
        await sleep(120);
        ctx.later();
      }
    });
    const joined = events.join(' | ');
    const go = transcript.filter((x) => x.type === 'goaway');
    assert.strictEqual(go.length, 1, `${who}: expected one GOAWAY (${joined})`);
    assert.strictEqual(go[0].code, f.STREAM_CLOSED, `${who}: GOAWAY code ${go[0].code}`);
    assert.strictEqual(go[0].debug, 'DATA: stream in half-closed(remote)',
      `${who}: GOAWAY debug ${JSON.stringify(go[0].debug)}`);
    assert.ok(!transcript.some((x) => x.type === 'credit'),
      `${who}: credited the window after the fatal (${joined})`);
    assert.ok(!transcript.some((x) => x.type === 'rst'),
      `${who}: sent a RST_STREAM (${joined})`);
    assert.ok(events.includes('req error ERR_HTTP2_ERROR'),
      `${who}: no stream error (${joined})`);
    assert.ok(events.includes('session error ERR_HTTP2_ERROR'),
      `${who}: no session error (${joined})`);
    const at = (s) => events.indexOf(s);
    assert.ok(at('req error ERR_HTTP2_ERROR') < at('req close')
      && at('req close') < at('session error ERR_HTTP2_ERROR'),
    `${who}: stream/session teardown order differs (${joined})`);
  }
});

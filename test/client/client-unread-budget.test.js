// The client's unread response body is bounded by the stream flow-control window, with
// maxSessionMemory as a backstop (decision recorded in DIVERGENCES.md 54). h2lean now
// credits stream flow control only on consumption, like live node v26.15.0: a peer that
// respects the advertised window stalls once the window is full, so at default settings
// unread retention is capped at 65535 on both arms. The maxSessionMemory charge stays as
// a backstop for a peer that ignores the window or an operator that advertises windows
// larger than the budget: parked octets are charged against the same decimal-MB budget
// the server enforces, and crossing it resets the stream with ENHANCE_YOUR_CALM,
// dropping the charge so one flooded stream cannot cascade resets into the rest; the
// session and other streams continue. node's client has no such trip -- its window caps
// retention -- so the trip tests below assert h2lean's own measured verdict.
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

// maxSessionMemory 1 (MB) trips past 61 frames of 16384; 80 overshoots the crossing
// frame with room to prove the excess is discarded rather than parked. A raised window
// keeps such a flood legal flow-control-wise, so only the budget backstop bounds it.
const RAISED_WINDOW = {
  settings: { initialWindowSize: 2 ** 20 },
  connectionWindowSize: 2 ** 20,
  maxSessionMemory: 1
};

function dataBurst(sid, n) {
  const out = [];
  for (let i = 0; i < n; i++) {
    out.push(frame(f.DATA, 0, sid, Buffer.alloc(MAX_FRAME, 0x78)));
  }
  return Buffer.concat(out);
}

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

// Raw peer: completes the handshake, answers the first request HEADERS with a streaming
// 200 (no END_STREAM) and every later one with an END_STREAM 200, and records every frame
// the client sends. hooks.setup drives the client.
async function withPeer(impl, options, hooks) {
  const transcript = [];
  const events = [];
  const sockets = [];
  let sock = null;
  let answered = 0;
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
          const n = ++answered;
          if (n === 1 && hooks.answer) {
            // The flooded response: HEADERS only, body to follow unbounded.
            hooks.answer(sid, (fr) => s.write(fr));
          } else {
            s.write(frame(f.HEADERS, f.F_END_HEADERS | f.F_END_STREAM, sid, STATUS200));
          }
        } else if (type === f.RST_STREAM) {
          transcript.push({ type: 'rst', sid, code: body.readUInt32BE(0) });
        } else if (type === f.GOAWAY) {
          transcript.push({ type: 'goaway', code: body.readUInt32BE(4),
            last: body.readUInt32BE(0) });
        }
      }
    });
  });
  await new Promise((resolve) => srv.listen(0, '127.0.0.1', resolve));
  const sess = impl.connect(`http://127.0.0.1:${srv.address().port}`, options);
  sess.on('error', (e) => events.push(`session error ${e.code}`));
  sess.on('close', () => events.push('session close'));
  const ctx = {
    sess, events, transcript,
    send: (fr) => {
      if (sock !== null && !sock.destroyed) {
        sock.write(fr);
      }
    },
    watch: (req, label, read = true) => {
      req.on('error', (e) => events.push(`${label} error ${e.code}`));
      req.on('aborted', () => events.push(`${label} aborted`));
      // A 'data' listener puts the readable in flowing mode: every delivered chunk is
      // consumed in the emit override, so no wire octets are retained and there is
      // nothing for the unread budget to charge. The flooded stream passes false.
      if (read) {
        req.on('data', () => {});
      }
      req.on('end', () => events.push(`${label} end`));
      req.on('close', () => {
        if (req.rstCode !== undefined) {
          events.push(`${label} rstCode ${req.rstCode}`);
        }
        events.push(`${label} close`);
      });
    },
    later: () => {
      const req = sess.request({ ':path': '/later' });
      ctx.watch(req, 'later');
      req.end();
    }
  };
  try {
    await hooks.setup(ctx);
    await sleep(hooks.wait === undefined ? 700 : hooks.wait);
    return { transcript, events };
  } finally {
    sess.destroy();
    for (const s of sockets) {
      s.destroy();
    }
    srv.close();
  }
}

async function runSetup(ctx) {
  const req = ctx.sess.request({ ':path': '/' });
  ctx.watch(req, 'req', false);
  req.end();
  await sleep(120);
  ctx.send(dataBurst(1, 80));
  await sleep(200);
  ctx.events.push(`req parked ${req.readableLength}`);
  ctx.later();
}

test('h2lean: raised window + unread DATA crossing maxSessionMemory trips ENHANCE_YOUR_CALM', async () => {
  const { transcript, events } = await withPeer(h2lean, RAISED_WINDOW, {
    answer: (sid, send) => send(frame(f.HEADERS, f.F_END_HEADERS, sid, STATUS200)),
    setup: runSetup
  });
  const joined = events.join(' | ');
  const rst = transcript.filter((x) => x.type === 'rst');
  assert.strictEqual(rst.length, 1, `one RST_STREAM (${joined})`);
  assert.strictEqual(rst[0].sid, 1, `reset sid (${joined})`);
  assert.strictEqual(rst[0].code, f.ENHANCE_YOUR_CALM, `rstCode (${joined})`);
  assert.ok(!transcript.some((x) => x.type === 'goaway'),
    `session untouched (${joined})`);
  assert.ok(!events.some((e) => e.startsWith('session error')),
    `session error (${joined})`);
  // The request body was ended before the flood, so the reset does not emit 'aborted'
  // (node's closeStream shape): the charge shows up as the error/close pair instead.
  assert.ok(events.includes('req error ERR_HTTP2_STREAM_ERROR'), `stream error (${joined})`);
  assert.ok(events.includes('req rstCode 11'), `rstCode on the object (${joined})`);
  assert.ok(events.includes('req close'), `stream closed (${joined})`);
  assert.ok(events.includes('later end'), `session still serves (${joined})`);
  // The parked bytes never exceed the budget plus the crossing frame.
  const parked = events.find((e) => e.startsWith('req parked '));
  assert.ok(parked !== undefined, `no parked sample (${joined})`);
  assert.ok(Number(parked.split(' ')[2]) <= 1000000 + MAX_FRAME,
    `parked over budget+frame: ${parked}`);
});

test('h2lean: the charge is released after the trip', async () => {
  const { events, transcript } = await withPeer(h2lean, RAISED_WINDOW, {
    answer: (sid, send) => send(frame(f.HEADERS, f.F_END_HEADERS, sid, STATUS200)),
    setup: async (ctx) => {
      const req = ctx.sess.request({ ':path': '/' });
      ctx.watch(req, 'req', false);
      req.end();
      await sleep(120);
      ctx.send(dataBurst(1, 80));
      await sleep(200);
      ctx.events.push(`unread ${ctx.sess._unreadBytes}`);
      ctx.later();
    }
  });
  const joined = events.join(' | ');
  assert.ok(transcript.some((x) => x.type === 'rst'), `trip happened (${joined})`);
  const unread = events.find((e) => e.startsWith('unread '));
  assert.strictEqual(Number(unread.split(' ')[1]), 0, `charge left behind: ${joined}`);
  assert.ok(events.includes('later end'), `session still serves (${joined})`);
});

// At default settings the stream window itself caps unread retention on both arms:
// a peer that fills exactly 65535 octets and then waits cannot park more until the
// application consumes, so maxSessionMemory is never reached and no RST is sent.
function windowFill(sid) {
  return Buffer.concat([
    frame(f.DATA, 0, sid, Buffer.alloc(16384, 0x78)),
    frame(f.DATA, 0, sid, Buffer.alloc(16384, 0x78)),
    frame(f.DATA, 0, sid, Buffer.alloc(16384, 0x78)),
    frame(f.DATA, 0, sid, Buffer.alloc(16383, 0x78))
  ]);
}

test('h2lean matches node at default settings: window stalls the peer, no trip', async () => {
  for (const impl of [http2, h2lean]) {
    const { transcript, events } = await withPeer(impl, {}, {
      answer: (sid, send) => send(frame(f.HEADERS, f.F_END_HEADERS, sid, STATUS200)),
      setup: async (ctx) => {
        const req = ctx.sess.request({ ':path': '/' });
        ctx.watch(req, 'req', false);
        req.end();
        await sleep(120);
        ctx.send(windowFill(1));
        await sleep(200);
        ctx.events.push(`req parked ${req.readableLength}`);
        ctx.later();
      }
    });
    const joined = events.join(' | ');
    assert.ok(!transcript.some((x) => x.type === 'rst'),
      `${impl === h2lean ? 'h2lean' : 'node'} reset the stream (${joined})`);
    assert.ok(!transcript.some((x) => x.type === 'goaway'),
      `${impl === h2lean ? 'h2lean' : 'node'} went away (${joined})`);
    const parked = events.find((e) => e.startsWith('req parked '));
    assert.ok(parked !== undefined, `no parked sample (${joined})`);
    assert.strictEqual(Number(parked.split(' ')[2]), 65535,
      `window not full: ${parked}`);
    assert.ok(events.includes('later end'), `session still serves (${joined})`);
  }
});

test('node: the same flood stalls the window instead of tripping (measured shape)', async () => {
  const { transcript, events } = await withPeer(http2, { maxSessionMemory: 1 }, {
    answer: (sid, send) => send(frame(f.HEADERS, f.F_END_HEADERS, sid, STATUS200)),
    setup: async (ctx) => {
      const req = ctx.sess.request({ ':path': '/' });
      ctx.watch(req, 'req');
      req.end();
      await sleep(120);
      // node returns connection credit on arrival but stream credit only on
      // consumption, so a flooding peer that ignores the stream window breaks flow
      // control rather than stalling: three frames of 16384 stay inside its 65535
      // window, and node's readable retention is capped by that window.
      ctx.send(dataBurst(1, 3));
      await sleep(200);
      ctx.events.push(`node parked ${req.readableLength}`);
      ctx.later();
    }
  });
  const joined = events.join(' | ');
  assert.ok(!transcript.some((x) => x.type === 'rst'),
    `node reset the stream (${joined})`);
  assert.ok(!transcript.some((x) => x.type === 'goaway'),
    `node went away (${joined})`);
  const parked = events.find((e) => e.startsWith('node parked '));
  assert.ok(parked !== undefined, `no parked sample (${joined})`);
  assert.ok(Number(parked.split(' ')[2]) <= 65535,
    `node parked over its window: ${parked}`);
  assert.ok(events.includes('later end'), `session still serves (${joined})`);
});

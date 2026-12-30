// Differential client backpressure: a raw peer respects what the client advertises, so
// once the stream window is full it can send no further DATA until the application
// consumes. The same script runs against node:http2 and h2lean in one process (the
// diff-harness pattern), and the shared transcript prefix is compared verbatim.
//
// Measured on node v26.15.0 (tools/probe-flow-diff.js): a 131070-octet body over a
// 65535 window stops at 65535 with two connection WINDOW_UPDATEs (32768 + 32767) and
// zero stream WINDOW_UPDATEs; consuming the parked 65535 releases one stream
// WINDOW_UPDATE(1, 65535) and the peer resumes to the end. The bytes the application
// has not taken never earn stream credit, and the sender is blocked until they are.

'use strict';
const test = require('node:test');
const assert = require('node:assert');
const net = require('node:net');
const http2 = require('node:http2');
const h2lean = require('../../index');

const PREFACE = Buffer.from('PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n');
const STATUS200 = Buffer.from([0x88]); // :status 200
const T = { DATA: 0, HEADERS: 1, SETTINGS: 4, WINDOW_UPDATE: 8 };
const TOTAL = 131070; // 2 x 65535, larger than the default stream window
const CHUNK = 16384;
const READ_DELAY = 180; // no reader at all for this long
const PAUSE = 90; // slow consumer: pause between chunks (< 1000 ms)

function frame(type, flags, sid, payload) {
  const p = payload || Buffer.alloc(0);
  const h = Buffer.allocUnsafe(9);
  h.writeUIntBE(p.length, 0, 3);
  h[3] = type;
  h[4] = flags;
  h.writeUInt32BE(sid >>> 0, 5);
  return p.length ? Buffer.concat([h, p]) : h;
}

// Drive one arm and return the raw peer's frame-by-frame transcript plus the client's
// observed body. The peer never sends beyond the client's advertised connection and
// stream windows: a full window blocks it, and a WINDOW_UPDATE unblocks it.
function run(impl) {
  return new Promise((resolve, reject) => {
    const log = [];
    const timers = new Set();
    const later = (fn, ms) => {
      const t = setTimeout(() => {
        timers.delete(t);
        fn();
      }, ms);
      timers.add(t);
      return t;
    };
    const done = (fn) => later(fn, 60);
    let cleaned = false;
    let settled = false;
    let deadline = null;
    const cleanup = () => {
      if (cleaned) {
        return;
      }
      cleaned = true;
      clearTimeout(deadline);
      for (const t of timers) {
        clearTimeout(t);
      }
      timers.clear();
      if (client) {
        client.destroy();
      }
      for (const s of sockets) {
        s.destroy();
      }
      srv.close();
      srv.unref();
    };
    const finish = (fn, value) => {
      if (settled) {
        return;
      }
      settled = true;
      cleanup();
      fn(value);
    };
    // A broken credit path must fail this test, not hang the runner until its 120 s
    // timeout with the client, socket and server still holding handles.
    deadline = setTimeout(() => finish(reject, new Error('timeout: credit backpressure')), 8000);
    let sent = 0;
    let connWin = 65535;
    let streamWin = 65535;
    let responseSent = false;
    let sending = false;
    let stalled = false;
    let sock = null;
    let client = null;
    const sockets = [];

    const maybeSend = () => {
      if (sending || !sock || sent >= TOTAL) {
        return;
      }
      sending = true;
      while (sent < TOTAL) {
        const avail = Math.min(connWin, streamWin);
        if (avail <= 0) {
          break;
        }
        const n = Math.min(CHUNK, avail, TOTAL - sent);
        const flags = (sent + n === TOTAL) ? 1 : 0;
        sock.write(frame(T.DATA, flags, 1, Buffer.alloc(n, 0x61)));
        sent += n;
        connWin -= n;
        streamWin -= n;
        log.push(`data:${n}@${sent}`);
      }
      sending = false;
      if (sent < TOTAL && !stalled) {
        stalled = true;
        log.push(`stalled@${sent}`);
      }
    };

    const srv = net.createServer((s) => {
      sock = s;
      sockets.push(s);
      s.on('error', () => {});
      s.write(frame(T.SETTINGS, 0, 0, null));
      let pending = Buffer.alloc(0);
      let prefaceDone = false;
      s.on('data', (d) => {
        pending = pending.length === 0 ? d : Buffer.concat([pending, d]);
        if (!prefaceDone) {
          if (pending.length < PREFACE.length) {
            return;
          }
          pending = pending.subarray(PREFACE.length);
          prefaceDone = true;
        }
        while (pending.length >= 9) {
          const len = pending.readUIntBE(0, 3);
          if (pending.length < 9 + len) {
            break;
          }
          const type = pending[3];
          const flags = pending[4];
          const sid = pending.readUInt32BE(5) & 0x7fffffff;
          const body = pending.subarray(9, 9 + len);
          pending = pending.subarray(9 + len);
          if (type === T.SETTINGS && !(flags & 1)) {
            for (let i = 0; i + 6 <= body.length; i += 6) {
              if (body.readUInt16BE(i) === 4) {
                streamWin = body.readUInt32BE(i + 2);
              }
            }
            s.write(frame(T.SETTINGS, 1, 0, null));
          } else if (type === T.WINDOW_UPDATE) {
            const delta = body.readUInt32BE(0);
            if (sid === 0) {
              connWin += delta;
            } else {
              streamWin += delta;
            }
            log.push(`wu:${sid}:${delta}@${sent}`);
          } else if (type === T.HEADERS && sid === 1 && !responseSent) {
            responseSent = true;
            s.write(frame(T.HEADERS, 4, 1, STATUS200));
            maybeSend();
          } else if (type === T.RST_STREAM) {
            log.push(`rst:${sid}:${body.readUInt32BE(0)}`);
          } else if (type === T.GOAWAY) {
            log.push(`goaway:${body.readUInt32BE(4)}`);
          }
        }
        maybeSend();
      });
    });

    srv.on('error', (err) => finish(reject, err));
    srv.listen(0, '127.0.0.1', () => {
      client = impl.connect(`http://127.0.0.1:${srv.address().port}`);
      client.on('error', () => {});
      const req = client.request({ ':path': '/' });
      let bodyLen = 0;
      let chunks = 0;
      req.on('error', (e) => {
        log.push(`error:${e.code}`);
      });
      req.on('response', () => {
        later(() => {
          log.push('start-read');
          req.on('data', (c) => {
            bodyLen += c.length;
            chunks++;
            log.push(`read:${c.length}`);
            req.pause();
            log.push('pause');
            later(() => {
              log.push('resume');
              req.resume();
            }, PAUSE);
          });
          req.on('end', () => {
            log.push('end');
            done(() => finish(resolve, { log, bodyLen, chunks, sent }));
          });
        }, READ_DELAY);
      });
      req.end();
    });
  });
}

test('slow consumer refuses further peer writes until consumption, on both arms', async () => {
  const arms = await Promise.all([run(http2), run(h2lean)]);
  const [node, lean] = arms;

  for (const [name, arm] of [['node', node], ['h2lean', lean]]) {
    assert.strictEqual(arm.sent, TOTAL, `${name}: peer finished the body`);
    assert.strictEqual(arm.bodyLen, TOTAL, `${name}: application got the whole body`);
    // Measured on node v26.15.0: 9 read slices with the 90 ms pauses; the exact
    // count follows the peer's DATA framing, so pin the per-read pause discipline
    // rather than a slice count.
    assert.ok(arm.chunks >= 2, `${name}: the slow consumer saw more than one slice`);
    assert.strictEqual(arm.chunks, arm.log.filter((e) => e.startsWith('read:')).length,
      `${name}: every chunk is one read event`);
    assert.strictEqual(arm.log.filter((e) => e === 'pause').length, arm.chunks,
      `${name}: every read paused the consumer`);
    const resumes = arm.log.filter((e) => e === 'resume').length;
    assert.ok(resumes >= arm.chunks - 1 && resumes <= arm.chunks,
      `${name}: every pause except at most the last was resumed`);
    assert.ok(!arm.log.some((e) => e.startsWith('rst:') || e.startsWith('goaway:')
      || e.startsWith('error:')), `${name}: clean session: ${arm.log.join(' | ')}`);
    // The peer sent exactly one window's worth before stalling, and no stream credit
    // left before the application started reading.
    const stall = arm.log.indexOf('stalled@65535');
    const start = arm.log.indexOf('start-read');
    assert.ok(stall > 0 && start > stall, `${name}: stalled before reading`);
    const preRead = arm.log.slice(0, start);
    assert.deepStrictEqual(preRead.filter((e) => e.startsWith('wu:1:')), [],
      `${name}: no stream WINDOW_UPDATE while unread: ${preRead.join(' | ')}`);
    assert.strictEqual(preRead.filter((e) => e.startsWith('wu:0:')).join(' '),
      'wu:0:32768@65535 wu:0:32767@65535',
      `${name}: connection credit returns on arrival in half-window steps`);
    const sentBeforeRead = preRead.filter((e) => e.startsWith('data:')).reduce(
      (sum, e) => sum + Number(e.split(':')[1].split('@')[0]), 0);
    assert.strictEqual(sentBeforeRead, 65535,
      `${name}: the window stopped the sender at 65535`);
    // Credit resumes at consumption: the first stream update follows 'start-read'
    // and precedes the peer's next DATA frame.
    const firstStreamWu = arm.log.findIndex((e) => e.startsWith('wu:1:'));
    const nextData = arm.log.findIndex((e, i) => i > stall && e.startsWith('data:'));
    assert.ok(firstStreamWu > start && firstStreamWu < nextData,
      `${name}: stream credit arrived exactly at consumption: ${arm.log.join(' | ')}`);
    assert.strictEqual(arm.log[firstStreamWu], 'wu:1:65535@65535',
      `${name}: the parked window was released in one grant`);
    assert.ok(arm.log.slice(start).includes('pause'),
      `${name}: the consumer paused between chunks`);
  }

  // Same script, same peer, same transcript prefix up to the peer's final frame:
  // node and h2lean agree frame for frame through the stall, the connection credit,
  // the consumption-triggered stream credit and the resumed upload. Trailing
  // WINDOW_UPDATEs after 'end' are C-layer accounting and are not compared.
  assert.ok(node.log.includes('data:16383@131070') && lean.log.includes('data:16383@131070'),
    'both arms reached the final DATA frame');
  const cut = (log) => log.slice(0, log.indexOf('data:16383@131070') + 1);
  assert.deepStrictEqual(cut(lean.log), cut(node.log));
});

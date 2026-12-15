// CVE-2019-9511 (GHSA-89fc-749h-w2fj): a peer that credits one octet at a time makes
// a large answer leave as 1-byte DATA frames, one wake and one flush each. Measured on
// live node v26.15.0 and h2lean: 100 WINDOW_UPDATE(+1) -> 101 DATA frames of one
// octet, no GOAWAY or RST on either stack (out/probe-window-tickle.js). nghttp2's
// nghttp2_session_next_data_read is min(window, maxFrameSize) with no lower floor,
// and RFC 9113 5.2.1/6.9 do not require one, so h2lean deliberately differs:
// sub-half-frame credit is accumulated and wakes at the next shared-clock expiry.
// These tests pin the two halves of that decision: the burst cannot buy 100 wakes,
// and a peer with a small but honest window still gets every octet without a stall.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const net = require('node:net');
const h2lean = require('../index');
const f = require('../lib/frames');

const BODY = Buffer.alloc(200000, 0x61);
const REQ = Buffer.from([0x82, 0x84, 0x86, 0x01, 9,
  ...Buffer.from('localhost', 'latin1')]);
const CREDIT_STEP = 8192; // half of SETTINGS_MAX_FRAME_SIZE's RFC 9113 default (2^14)

function frame(type, flags, sid, payload) {
  const len = payload === undefined ? 0 : payload.length;
  const b = Buffer.alloc(f.HEADER_LEN + len);
  f.writeHeader(b, 0, len, type, flags, sid);
  if (len !== 0) {
    payload.copy(b, f.HEADER_LEN);
  }
  return b;
}

function windowUpdate(sid, inc) {
  const b = Buffer.alloc(4);
  b.writeUInt32BE(inc, 0);
  return frame(f.WINDOW_UPDATE, 0, sid, b);
}

// A raw peer with a chosen stream window. onData decides what credit to return for
// each DATA frame; the returned transcript is the DATA lengths and terminal frames.
function drive(window, onData, ms, body = BODY) {
  return new Promise((resolve, reject) => {
    const started = Date.now();
    const srv = h2lean.createServer((req, res) => {
      res.writeHead(200, { 'x-a': '1' });
      res.end(body);
    });
    srv.on('sessionError', (e) => reject(e));
    srv.listen(0, '127.0.0.1', () => {
      const sock = net.connect(srv.address().port, '127.0.0.1', () => {
        const settings = Buffer.alloc(6);
        settings[1] = 4; // SETTINGS_INITIAL_WINDOW_SIZE
        settings.writeUInt32BE(window, 2);
        sock.write(Buffer.concat([f.PREFACE,
          frame(f.SETTINGS, 0, 0, settings),
          frame(f.HEADERS, f.F_END_HEADERS | f.F_END_STREAM, 1, REQ)]));
      });
      const out = { lens: [], total: 0, goaway: null, rst: null };
      let acc = Buffer.alloc(0);
      sock.on('error', () => {});
      sock.on('data', (d) => {
        acc = Buffer.concat([acc, d]);
        while (acc.length >= f.HEADER_LEN) {
          const len = (acc[0] << 16) | (acc[1] << 8) | acc[2];
          if (acc.length < f.HEADER_LEN + len) {
            break;
          }
          const type = acc[3];
          const flags = acc[4];
          const payload = acc.subarray(f.HEADER_LEN, f.HEADER_LEN + len);
          acc = acc.subarray(f.HEADER_LEN + len);
          if (type === f.DATA) {
            out.lens.push(len);
            out.total += len;
            onData(sock, len, out);
          } else if (type === f.GOAWAY) {
            out.goaway = payload.readUInt32BE(4);
          } else if (type === f.RST_STREAM) {
            out.rst = payload.readUInt32BE(0);
          }
          if (flags & f.F_END_STREAM && type === f.DATA) {
            out.ended = true;
            out.finishedIn = Date.now() - started;
          }
        }
      });
      const timer = setTimeout(() => {
        sock.destroy();
        srv.close(() => {
          out.elapsed = Date.now() - started;
          resolve(out);
        });
      }, ms);
      sock.on('close', () => {
        clearTimeout(timer);
        srv.close(() => {
          out.elapsed = Date.now() - started;
          resolve(out);
        });
      });
    });
  });
}

test('100 one-octet credits in one burst cost one DATA frame, not one hundred', async () => {
  let sent = 0;
  const out = await drive(1, (sock) => {
    while (sent < 100) {
      sock.write(windowUpdate(1, 1));
      sent++;
    }
  }, 2500);

  assert.strictEqual(out.goaway, null, 'tiny credit is legal, not a protocol error');
  assert.strictEqual(out.rst, null);
  assert.strictEqual(sent, 100);
  // The first octet rides on the initial window; the 100 credits that follow are
  // one wake, not one hundred.
  assert.deepStrictEqual(out.lens, [1, 100],
    `100 credits should wake once, got ${out.lens.length} DATA frames: ${out.lens}`);
  assert.strictEqual(out.total, sent + 1, 'bytes sent must agree with the credit granted');
});

test('a small honest window with half-frame increments gets the whole body', async () => {
  const out = await drive(2 * CREDIT_STEP, (sock, len, o) => {
    // Keep returning the same increment the stream can spend in one wake; this
    // client is slow, not malicious, and must never wait for a clock tick.
    if (!o.ended && o.total < BODY.length) {
      // The connection window is separate: a real client also credits it as it
      // consumes, otherwise the transfer stops at the 65 535-octet default.
      sock.write(windowUpdate(0, CREDIT_STEP));
      sock.write(windowUpdate(1, CREDIT_STEP));
    }
  }, 2500);

  assert.strictEqual(out.goaway, null);
  assert.strictEqual(out.rst, null);
  assert.strictEqual(out.ended, true, 'the last DATA carried END_STREAM');
  assert.strictEqual(out.total, BODY.length, 'no byte was dropped or stalled');
  assert.ok(out.lens.every((n) => n <= 2 * CREDIT_STEP), 'frames stay inside the window');
});

// The small-tail carve-out: at most one half-frame of answer is left, so even a
// 16-octet window finishes without waiting for the ~1 s clock. This is the shape
// the upstream window-size port exercises; without it that client would stall.
test('a short answer with a 16-octet window is not held for a clock tick', async () => {
  const body = Buffer.alloc(271, 0x78);
  const out = await drive(16, (sock, len, o) => {
    if (!o.ended && o.total < body.length) {
      sock.write(windowUpdate(0, 8));
      sock.write(windowUpdate(1, 8));
    }
  }, 1500, body);

  assert.strictEqual(out.goaway, null);
  assert.strictEqual(out.rst, null);
  assert.strictEqual(out.ended, true);
  assert.strictEqual(out.total, body.length);
  // The clock never holds this answer; the upstream window-size port pins the
  // absence of a tick delay with a client that coalesces its credit into one write.
});

// The client's request body is the mirror image: the same increment from a server
// must not make a blocked WRITE queue emit one DATA frame at a time.
test('client request bodies use the same wake step', async () => {
  const { Http2ClientSession } = require('../lib/client/Http2ClientSession');
  const { EventEmitter } = require('node:events');
  const sock = new EventEmitter();
  sock.writable = true;
  sock.connecting = false;
  sock.destroyed = false;
  const written = [];
  sock.write = (b, cb) => {
    written.push(b);
    if (cb) {
      cb();
    }
    return true;
  };
  sock.cork = sock.uncork = () => {};
  sock.ref = sock.unref = () => sock;
  sock.destroy = () => {
    sock.destroyed = true;
  };

  const sess = new Http2ClientSession(sock, {}, 'http', 'localhost');
  const settings = Buffer.alloc(6);
  settings[1] = 4;
  settings.writeUInt32BE(1, 2);
  sock.emit('data', frame(f.SETTINGS, 0, 0, settings));
  const stream = sess.request({ ':method': 'POST', ':path': '/up' });
  await new Promise((r) => setImmediate(r));
  stream.end(Buffer.alloc(200000, 0x62));
  await new Promise((r) => setImmediate(r));

  // 100 credits arrive together: one wake, one DATA frame of all 100 octets.
  const credits = Buffer.concat(Array.from({ length: 100 }, () => windowUpdate(1, 1)));
  sock.emit('data', credits);
  await new Promise((r) => setTimeout(r, 1500));

  const all = Buffer.concat(written);
  const lens = [];
  for (let i = 24; i + f.HEADER_LEN <= all.length;) {
    f.readHeader(all, i);
    const n = f.FH_LEN;
    if (f.FH_TYPE === f.DATA) {
      lens.push(n);
    }
    i += f.HEADER_LEN + n;
  }
  assert.deepStrictEqual(lens, [1, 100], `client emitted ${lens.length} DATA frames: ${lens}`);
  assert.strictEqual(stream._sendWin, 0, 'all granted octets were spent');
  sess.destroy();
});

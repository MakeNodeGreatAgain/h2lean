// The client's counterpart of test/split-data-immediate.test.js: a DATA frame
// whose payload straddles two reads delivers each read's slice in that very
// read's callback, not at frame completion. The old holder of the pieces
// (_fragPieces) let a peer withhold the tail of a frame indefinitely while the
// first half waited in the session; here the first half reaches the application
// as soon as it arrives and only the frame's bookkeeping waits.
//
// The slices stay views of the socket read (AGENTS.md 5), the pad length and the
// padding never reach the application, the flow-control accounting is the one
// the whole-frame path does for the same data octets, and END_STREAM follows the
// last slice rather than preceding it.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const net = require('node:net');
const f = require('../../lib/frames');
const h2lean = require('../../index');

function frame(type, flags, sid, payload) {
  const head = Buffer.alloc(f.HEADER_LEN);
  f.writeHeader(head, 0, payload.length, type, flags, sid);
  return Buffer.concat([head, payload]);
}

const byteAt = (i) => (((i * 2654435761) >>> 24) & 0xff);
function body(n) {
  const b = Buffer.allocUnsafe(n);
  for (let i = 0; i < n; i++) {
    b[i] = byteAt(i);
  }
  return b;
}

// One raw exchange. `writes` is the list of {at, bytes} slices of a DATA frame,
// each in its own socket write so the client's reads are cut there. `probeAt`
// samples the client state before the last write lands. The raw peer sends its
// SETTINGS first (the client holds its request until they are applied) and
// answers only once the request's HEADERS frame is complete.
function exchange(writes, probeAt) {
  return new Promise((resolve, reject) => {
    const sockets = [];
    const srv = net.createServer((sock) => {
      sockets.push(sock);
      sock.on('error', () => {});
      let buf = Buffer.alloc(0);
      let answered = false;
      sock.write(frame(f.SETTINGS, 0, 0, Buffer.alloc(0)));
      sock.on('data', (d) => {
        if (answered) {
          return;
        }
        buf = Buffer.concat([buf, d]);
        let off = f.PREFACE_LEN;
        while (off + f.HEADER_LEN <= buf.length) {
          const len = (buf[off] << 16) | (buf[off + 1] << 8) | buf[off + 2];
          const type = buf[off + 3];
          const flags = buf[off + 4];
          if (off + f.HEADER_LEN + len > buf.length) {
            break;
          }
          off += f.HEADER_LEN + len;
          if (type !== f.HEADERS || (flags & f.F_END_HEADERS) === 0) {
            continue;
          }
          answered = true;
          sock.write(frame(f.HEADERS, f.F_END_HEADERS, 1, Buffer.from([0x88])));
          for (const w of writes) {
            setTimeout(() => sock.write(w.bytes), w.at);
          }
          return;
        }
      });
    });
    srv.listen(0, '127.0.0.1', () => {
      const sess = h2lean.connect(`http://127.0.0.1:${srv.address().port}`);
      const seen = { chunks: [], order: [], sess, req: null, probe: null };
      const deadline = setTimeout(() => {
        sess.destroy(); reject(new Error('no answer'));
      }, 3000);
      const req = sess.request({ ':path': '/' });
      seen.req = req;
      req.on('data', (c) => {
        seen.chunks.push(c); seen.order.push('data');
      });
      req.on('error', (err) => {
        clearTimeout(deadline);
        reject(err);
      });
      req.on('end', () => {
        seen.order.push('end');
        clearTimeout(deadline);
        setTimeout(() => {
          sess.destroy();
          for (const s of sockets) {
            s.destroy();
          }
          srv.close(() => resolve(seen));
        }, 20);
      });
      if (probeAt !== undefined) {
        setTimeout(() => {
          seen.probe = {
            bytes: seen.chunks.reduce((n, c) => n + c.length, 0),
            order: seen.order.slice(),
            frag: sess._frag,
            target: sess._fragTarget
          };
        }, probeAt);
      }
    });
  });
}

test('a split DATA slice reaches the application before the trailing read', async () => {
  // The application's first 'data' event is the fence: the probe is taken at
  // the exact moment the first slice is delivered, and the tail is released in
  // a later read. A PING cannot fence a straddling frame -- its octets would be
  // consumed as that frame's payload -- and a timer probe could race a write
  // under load.
  const PAYLOAD = body(400);
  const data = frame(f.DATA, f.F_END_STREAM, 1, PAYLOAD);
  const cut = f.HEADER_LEN + 200;
  const seen = await new Promise((resolve, reject) => {
    const sockets = [];
    const state = { chunks: [], order: [] };
    let sess = null;
    let timer = null;
    let probe = null;
    let peer = null;
    const srv = net.createServer((sock) => {
      sockets.push(sock);
      peer = sock;
      sock.on('error', () => {});
      let buf = Buffer.alloc(0);
      let answered = false;
      sock.write(frame(f.SETTINGS, 0, 0, Buffer.alloc(0)));
      sock.on('data', (d) => {
        if (answered) {
          return;
        }
        buf = Buffer.concat([buf, d]);
        let off = f.PREFACE_LEN;
        while (off + f.HEADER_LEN <= buf.length) {
          const len = (buf[off] << 16) | (buf[off + 1] << 8) | buf[off + 2];
          const type = buf[off + 3];
          const flags = buf[off + 4];
          if (off + f.HEADER_LEN + len > buf.length) {
            break;
          }
          off += f.HEADER_LEN + len;
          if (type !== f.HEADERS || (flags & f.F_END_HEADERS) === 0) {
            continue;
          }
          answered = true;
          sock.write(Buffer.concat([
            frame(f.HEADERS, f.F_END_HEADERS, 1, Buffer.from([0x88])),
            data.subarray(0, cut)
          ]));
          return;
        }
      });
    });
    srv.listen(0, '127.0.0.1', () => {
      sess = h2lean.connect(`http://127.0.0.1:${srv.address().port}`);
      sess.on('error', () => {});
      const req = sess.request({ ':path': '/' });
      req.on('data', (c) => {
        state.chunks.push(c); state.order.push('data');
        if (state.chunks.length === 1) {
          probe = {
            bytes: state.chunks.reduce((n, c) => n + c.length, 0),
            order: state.order.slice(),
            frag: sess._frag,
            target: sess._fragTarget
          };
          setTimeout(() => peer.write(data.subarray(cut)), 20);
        }
      });
      req.on('error', (err) => {
        clearTimeout(timer);
        reject(err);
      });
      req.on('end', () => {
        state.order.push('end');
        clearTimeout(timer);
        setTimeout(() => {
          sess.destroy();
          for (const s of sockets) {
            s.destroy();
          }
          srv.close(() => resolve({ ...state, probe }));
        }, 20);
      });
      timer = setTimeout(() => {
        sess.destroy(); reject(new Error('no answer'));
      }, 3000);
    });
  });

  assert.strictEqual(seen.probe.bytes, 200);
  assert.ok(seen.probe.frag > 0 && seen.probe.target === data.length,
    `the frame is still open at the probe: frag=${seen.probe.frag} target=${seen.probe.target}`);
  assert.deepStrictEqual(seen.probe.order, ['data']);
  assert.strictEqual(Buffer.concat(seen.chunks).toString('latin1'), PAYLOAD.toString('latin1'));
  assert.strictEqual(seen.chunks.length, 2);
  assert.deepStrictEqual(seen.order, ['data', 'data', 'end']);
});

test('a padded frame split so the pad length arrives alone excludes every pad octet', async () => {
  const PAYLOAD = body(30);
  const payload = Buffer.concat([Buffer.from([5]), PAYLOAD, Buffer.alloc(5)]);
  const data = frame(f.DATA, f.F_PADDED | f.F_END_STREAM, 1, payload);
  const seen = await exchange([
    { at: 40, bytes: data.subarray(0, f.HEADER_LEN + 1) },
    { at: 120, bytes: data.subarray(f.HEADER_LEN + 1, f.HEADER_LEN + 16) },
    { at: 200, bytes: data.subarray(f.HEADER_LEN + 16) }
  ], 80);

  assert.strictEqual(seen.probe.bytes, 0);
  assert.strictEqual(Buffer.concat(seen.chunks).toString('latin1'), PAYLOAD.toString('latin1'));
  assert.strictEqual(seen.chunks.length, 2);
  assert.deepStrictEqual(seen.order, ['data', 'data', 'end']);
});

test('split and whole padded DATA account for the same flow-control octets', async () => {
  const PAYLOAD = body(30);
  const payload = Buffer.concat([Buffer.from([5]), PAYLOAD, Buffer.alloc(5)]);
  const data = frame(f.DATA, f.F_PADDED | f.F_END_STREAM, 1, payload);
  const split = await exchange([
    { at: 40, bytes: data.subarray(0, f.HEADER_LEN + 10) },
    { at: 160, bytes: data.subarray(f.HEADER_LEN + 10) }
  ]);
  const whole = await exchange([{ at: 40, bytes: data }]);

  const fields = (seen) => ({
    unannounced: seen.req._unannounced,
    connUsed: seen.sess._connRecvUsed,
    debtMarked: seen.req._debtMarked
  });
  assert.deepStrictEqual(fields(split), fields(whole));
  assert.strictEqual(fields(split).unannounced, 0,
    'END_STREAM drains the debt without crediting a closed stream');
  assert.strictEqual(fields(split).connUsed, 30,
    'the connection debit is below the half-window step and carried');
});

test('the session retains no payload bytes once a split DATA frame completes', async () => {
  const PAYLOAD = body(512);
  const data = frame(f.DATA, f.F_END_STREAM, 1, PAYLOAD);
  const cut = f.HEADER_LEN + 100;
  const seen = await exchange([
    { at: 40, bytes: data.subarray(0, cut) },
    { at: 160, bytes: data.subarray(cut) }
  ]);

  const s = seen.sess;
  assert.strictEqual(s._frag, 0);
  assert.strictEqual(s._fragTarget, null);
  assert.strictEqual(s._fragStream, null);
  assert.strictEqual(s._fragCtrl, null);
  assert.strictEqual(s._hdrSid, -1);
  assert.strictEqual(s._hdrPieces, null);
  // Every chunk is a view of a socket read, not a buffer the session owns.
  for (const chunk of seen.chunks) {
    for (const key of Object.keys(s)) {
      const v = s[key];
      if (Buffer.isBuffer(v) && key !== '_fragHdr' && key !== '_hdrPrefix') {
        assert.ok(v.buffer !== chunk.buffer
          || v.byteOffset >= chunk.byteOffset + chunk.byteLength
          || chunk.byteOffset >= v.byteOffset + v.byteLength,
        `${key} shares bytes with a delivered payload slice`);
      }
    }
  }
});

test('a split DATA frame on a reset stream is discarded without a crash', async () => {
  // The peer resets the stream, then sends a padded DATA frame for it in two
  // reads: the first carries only the pad-length octet. _accountData finds no
  // stream, so _fragStream stays null; the second read must discard the rest
  // rather than dereference it. A PING fence after the frame proves the session
  // survived -- the old code threw "Cannot read properties of null (reading
  // '_onData')" on that second read.
  await new Promise((resolve, reject) => {
    const sockets = [];
    let sess = null;
    let timer = null;
    const srv = net.createServer((sock) => {
      sockets.push(sock);
      sock.on('error', () => {});
      let buf = Buffer.alloc(0);
      let answered = false;
      let ponged = false;
      sock.write(frame(f.SETTINGS, 0, 0, Buffer.alloc(0)));
      sock.on('data', (d) => {
        buf = Buffer.concat([buf, d]);
        let off = f.PREFACE_LEN;
        while (off + f.HEADER_LEN <= buf.length) {
          f.readHeader(buf, off);
          const len = f.FH_LEN, type = f.FH_TYPE, flags = f.FH_FLAGS;
          if (off + f.HEADER_LEN + len > buf.length) {
            break;
          }
          off += f.HEADER_LEN + len;
          if (answered) {
            if (type === f.PING && (flags & f.F_ACK) !== 0 && !ponged) {
              ponged = true;
              clearTimeout(timer);
              sess.destroy();
              for (const s of sockets) {
                s.destroy();
              }
              srv.close(() => resolve());
              return;
            }
            continue;
          }
          if (type !== f.HEADERS) {
            continue;
          }
          answered = true;
          const rst = Buffer.alloc(4);
          rst.writeUInt32BE(0, 0);
          sock.write(Buffer.concat([
            frame(f.HEADERS, f.F_END_HEADERS, 1, Buffer.from([0x88])),
            frame(f.RST_STREAM, 0, 1, rst)
          ]));
          // Let the client process the reset and drop the stream, then send a
          // padded DATA frame whose pad-length octet arrives alone.
          setTimeout(() => {
            const payload = Buffer.concat([
              Buffer.from([2]), Buffer.from('abcd'), Buffer.alloc(2)
            ]);
            const data = frame(f.DATA, f.F_PADDED, 1, payload);
            sock.write(data.subarray(0, f.HEADER_LEN + 1));
            setTimeout(() => {
              sock.write(Buffer.concat([
                data.subarray(f.HEADER_LEN + 1),
                frame(f.PING, 0, 0, Buffer.from('alive\0\0\0'))
              ]));
            }, 50);
          }, 50);
          return;
        }
      });
    });
    srv.listen(0, '127.0.0.1', () => {
      sess = h2lean.connect(`http://127.0.0.1:${srv.address().port}`);
      sess.on('error', () => {});
      const req = sess.request({ ':path': '/' });
      req.on('error', () => {});
      req.on('data', () => {});
      timer = setTimeout(() => {
        sess.destroy();
        reject(new Error('no PING ACK: the client crashed on split DATA after a reset'));
      }, 3000);
    });
  });
});

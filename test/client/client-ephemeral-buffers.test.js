// Opt-in ephemeralBuffers on the client: connect() resolves ONE slab per session
// (true = 64 KiB, a positive integer = that many octets, a caller-owned Buffer is
// used as-is and may be shared by several sessions), and the socket reads into it
// instead of allocating a fresh buffer per read. Streams receive views into the
// slab; a stream that needs its chunks to outlive the read callback sets
// borrowBuffers = false and gets an owned copy.
//
// The overwrite tests use a PING/ACK fence after every write: the ACK proves the
// client processed that write, so the next write lands in a fresh read at the
// same slab offset. Without the fence two writes could coalesce and the test
// would pass without exercising reuse.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const net = require('node:net');
const f = require('../../lib/frames');
const h2lean = require('../../index');
const certificates = require('../fixtures-tls');

function frame(type, flags, sid, payload) {
  const head = Buffer.alloc(f.HEADER_LEN);
  f.writeHeader(head, 0, payload.length, type, flags, sid);
  return Buffer.concat([head, payload]);
}

const tagBuf = (tag) => Buffer.from(tag.padEnd(8, '\0'), 'latin1');
const ping = (tag) => frame(f.PING, 0, 0, tagBuf(tag));
const data = (bytes, end = false) => frame(f.DATA, end ? f.F_END_STREAM : 0, 1, bytes);

// A raw peer that answers the request with HEADERS, fences that answer with a
// PING, then runs `steps`. Each step is {send, wait, tag}: `send` is written at
// once, and when `wait` is set the next step waits for the PING ACK carrying
// `tag`. `inspect(seen)` runs after the last ACK, before teardown. With
// `customResponse`, the default HEADERS is replaced by the first step (used by
// the split-HEADERS test, which supplies its own HEADERS + CONTINUATION).
function run(steps, onReq, options, inspect, paused = false, customResponse = false) {
  return new Promise((resolve, reject) => {
    const sockets = [];
    const seen = { chunks: [], req: null, sess: null, headers: null };
    let sess = null;
    let timer = null;
    const srv = net.createServer((sock) => {
      sockets.push(sock);
      sock.on('error', () => {});
      let acc = Buffer.alloc(0);
      let skipped = false;
      let answered = false;
      let step = 0;
      let awaiting = null;
      sock.write(frame(f.SETTINGS, 0, 0, Buffer.alloc(0)));

      const sendStep = () => {
        if (step >= steps.length) {
          setTimeout(() => {
            clearTimeout(timer);
            try {
              inspect(seen);
            } catch (err) {
              reject(err); return;
            }
            sess.destroy();
            for (const s of sockets) {
              s.destroy();
            }
            srv.close(() => resolve(seen));
          }, 20);
          return;
        }
        const s = steps[step++];
        sock.write(s.send);
        if (s.wait) {
          awaiting = s.tag;
        } else if (s.delay) {
          setTimeout(sendStep, s.delay);
        }
      };

      sock.on('data', (d) => {
        acc = Buffer.concat([acc, d]);
        if (!skipped && acc.length >= f.PREFACE_LEN) {
          acc = acc.subarray(f.PREFACE_LEN);
          skipped = true;
        }
        let off = 0;
        while (off + f.HEADER_LEN <= acc.length) {
          f.readHeader(acc, off);
          const len = f.FH_LEN;
          const type = f.FH_TYPE;
          const flags = f.FH_FLAGS;
          if (off + f.HEADER_LEN + len > acc.length) {
            break;
          }
          if (type === f.HEADERS && !answered) {
            answered = true;
            sock.write(Buffer.concat([
              customResponse ? Buffer.alloc(0)
                : frame(f.HEADERS, f.F_END_HEADERS, 1, Buffer.from([0x88])),
              ping('h0')
            ]));
            awaiting = 'h0';
          } else if (type === f.PING && (flags & f.F_ACK) !== 0 && awaiting !== null) {
            const tag = acc.subarray(off + f.HEADER_LEN, off + f.HEADER_LEN + 8);
            if (tag.equals(tagBuf(awaiting))) {
              awaiting = null;
              sendStep();
            }
          }
          off += f.HEADER_LEN + len;
        }
        acc = acc.subarray(off);
      });
    });

    srv.listen(0, '127.0.0.1', () => {
      sess = h2lean.connect(`http://127.0.0.1:${srv.address().port}`, options);
      seen.sess = sess;
      timer = setTimeout(() => {
        sess.destroy(); reject(new Error('ephemeralBuffers exchange timed out'));
      }, 5000);
      const req = sess.request({ ':path': '/' });
      seen.req = req;
      req.on('response', (h) => {
        seen.headers = h;
      });
      req.on('error', () => {});
      sess.on('error', () => {});
      if (!paused) {
        req.on('data', (c) => seen.chunks.push(c));
      }
      onReq(req, seen);
    });
  });
}

const A = 'AAAAAAAA';
const B = 'BBBBBBBB';
const borrowSteps = [
  { send: Buffer.concat([data(Buffer.from(A)), ping('f1')]), wait: true, tag: 'f1' },
  { send: Buffer.concat([data(Buffer.from(B)), ping('f2')]), wait: true, tag: 'f2' }
];

test('ephemeralBuffers: true hands out a borrowed view that the next read overwrites', async () => {
  const seen = await run(borrowSteps, () => {}, { ephemeralBuffers: true },
    (s) => assert.strictEqual(s.chunks[0].toString('latin1'), B));
  assert.strictEqual(seen.chunks.length, 2);
});

test('the default keeps node\'s stable per-read buffers', async () => {
  const seen = await run(borrowSteps, () => {}, undefined,
    (s) => assert.strictEqual(s.chunks[0].toString('latin1'), A));
  assert.strictEqual(seen.chunks.length, 2);
});

test('stream.borrowBuffers = false copies before flowing delivery', async () => {
  await run(borrowSteps, (req) => {
    req.borrowBuffers = false;
  }, { ephemeralBuffers: true },
  (s) => assert.strictEqual(s.chunks[0].toString('latin1'), A));
});

test('stream.borrowBuffers = true alone has no effect without a slab', async () => {
  await run(borrowSteps, (req) => {
    req.borrowBuffers = true;
  }, undefined,
  (s) => assert.strictEqual(s.chunks[0].toString('latin1'), A));
});

test('a paused stream with borrowBuffers = false keeps its queued chunk', async () => {
  await run(borrowSteps, (req) => {
    req.borrowBuffers = false;
  }, { ephemeralBuffers: true }, (s) => {
    assert.deepStrictEqual([s.req.read(8).toString('latin1'),
      s.req.read(8).toString('latin1')], [A, B]);
  }, true);
});

test('a split HEADERS block survives slab reuse', async () => {
  // A CONTINUATION whose payload straddles two reads: the first slice lives in
  // the slab, which the second read overwrites at the same offset. Distinct
  // octets in the value make the overwrite observable -- without the owned copy
  // in _appendHdrPieces the decoded value would start with the second read's
  // leading octets instead of the first slice's.
  const value = '0123456789abcdefghijklmnopqrstuvwxyzABCD';
  const block = Buffer.concat([
    Buffer.from([0x88]), // :status 200
    Buffer.from([0x40, 6]), Buffer.from('x-test', 'latin1'),
    Buffer.from([value.length]), Buffer.from(value, 'latin1')
  ]);
  const headers = frame(f.HEADERS, 0, 1, block.subarray(0, 10));
  const cont = frame(f.CONTINUATION, f.F_END_HEADERS, 1, block.subarray(10));
  const cut = f.HEADER_LEN + 5;
  await run([
    // No PING may follow a frame without END_HEADERS (that is a protocol
    // error), so a delay fences each partial read instead of an ACK.
    { send: headers, delay: 50 },
    { send: cont.subarray(0, cut), delay: 50 },
    { send: Buffer.concat([cont.subarray(cut), ping('c1')]), wait: true, tag: 'c1' }
  ], () => {}, { ephemeralBuffers: true }, (s) => {
    assert.strictEqual(s.headers[':status'], 200);
    assert.strictEqual(s.headers['x-test'], value);
  }, false, true);
});

test('true allocates one slab per session, not one per process', () => {
  const a = h2lean.connect('http://127.0.0.1:1', { ephemeralBuffers: true });
  const b = h2lean.connect('http://127.0.0.1:1', { ephemeralBuffers: true });
  a.on('error', () => {});
  b.on('error', () => {});
  assert.ok(Buffer.isBuffer(a._ephemeralBuffers));
  assert.ok(Buffer.isBuffer(b._ephemeralBuffers));
  assert.notStrictEqual(a._ephemeralBuffers.buffer, b._ephemeralBuffers.buffer);
  a.destroy(); b.destroy();
});

test('a caller-owned Buffer is used as-is and may be shared by sessions', () => {
  const slab = Buffer.allocUnsafe(1024);
  const a = h2lean.connect('http://127.0.0.1:1', { ephemeralBuffers: slab });
  const b = h2lean.connect('http://127.0.0.1:1', { ephemeralBuffers: slab });
  a.on('error', () => {});
  b.on('error', () => {});
  assert.strictEqual(a._ephemeralBuffers, slab);
  assert.strictEqual(b._ephemeralBuffers, slab);
  a.destroy(); b.destroy();
});

test('a positive integer caps each read to that many octets', async () => {
  const payload = Buffer.alloc(64);
  for (let i = 0; i < payload.length; i++) {
    payload[i] = i & 0xff;
  }
  const seen = await run([
    { send: Buffer.concat([data(payload, true), ping('n1')]), wait: true, tag: 'n1' }
  ], (req) => {
    req.borrowBuffers = false;
  }, { ephemeralBuffers: 16 }, (s) => {
    assert.ok(s.chunks.length > 1, `expected several reads, got ${s.chunks.length}`);
    for (const c of s.chunks) {
      assert.ok(c.length <= 16, `a chunk exceeded the 16-octet slab: ${c.length}`);
    }
    assert.strictEqual(Buffer.concat(s.chunks).toString('latin1'), payload.toString('latin1'));
  });
  assert.ok(seen.chunks.length > 1);
});

test('connect() rejects invalid ephemeralBuffers before creating a socket', () => {
  for (const bad of [0, -1, 1.5, NaN, Infinity, 'yes', {}, [],
    new Uint8Array(8), Buffer.alloc(0)]) {
    assert.throws(() => h2lean.connect('http://127.0.0.1:1', { ephemeralBuffers: bad }),
      (err) => err.code === 'ERR_INVALID_ARG_VALUE');
  }
});

test('the slab attaches to a TLS session after the handshake', async () => {
  // The TLSWrap cannot take a user buffer before secureConnect, so the client
  // defers attachRead to that event. A round trip over h2s proves the deferred
  // path installs the slab and still delivers the decrypted body.
  const { key, cert } = certificates();
  const srv = h2lean.createSecureServer({ key, cert }, (req, res) => {
    res.end('tls body');
  });
  const port = await new Promise((resolve) => {
    srv.listen(0, '127.0.0.1', () => resolve(srv.address().port));
  });
  const sess = h2lean.connect(`https://127.0.0.1:${port}`, {
    ephemeralBuffers: true, rejectUnauthorized: false
  });
  const body = await new Promise((resolve, reject) => {
    const req = sess.request({ ':path': '/' });
    let out = '';
    req.on('data', (c) => {
      out += c.toString('latin1');
    });
    req.on('end', () => resolve(out));
    req.on('error', reject);
    sess.on('error', reject);
  });
  assert.strictEqual(body, 'tls body');
  assert.strictEqual(typeof sess._detachRead, 'function');
  sess.destroy();
  await new Promise((resolve) => srv.close(resolve));
});

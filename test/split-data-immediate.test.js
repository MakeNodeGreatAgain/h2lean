// A DATA frame whose payload straddles two reads delivers each read's slice in
// that very read's callback, not at frame completion. The old holder of the
// pieces (_fragPieces) let a peer withhold the tail of a frame indefinitely
// while the first half waited in the session; here the first half reaches the
// application as soon as it arrives and only the frame's bookkeeping waits.
//
// The slices stay views of the socket read (AGENTS.md 5), the pad length and the
// padding never reach the application, the flow-control accounting is the one
// the whole-frame path does for the same data octets, and END_STREAM follows the
// last slice rather than preceding it.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const net = require('node:net');
const http2 = require('node:http2');
const f = require('../lib/frames');
const h2lean = require('../index');
const { listen, closeServer } = require('./diff-harness');

// :method POST, :path /, :scheme http and a literal :authority -- a request with
// no END_STREAM, because a body follows.
const REQ = Buffer.concat([
  Buffer.from([0x83, 0x84, 0x86]),
  Buffer.from([0x00, 10, ...Buffer.from(':authority', 'latin1'), 9,
    ...Buffer.from('localhost', 'latin1')])
]);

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

// One raw request. `writes` is the list of {at, bytes} slices of a DATA frame,
// each in its own socket write so the server's reads are cut there. `probeAt`
// samples the server state before the last write lands.
function exchange(writes, probeAt) {
  return new Promise((resolve, reject) => {
    const srv = h2lean.createServer();
    const seen = {
      chunks: [], order: [], stream: null, session: null, probe: null
    };
    srv.on('session', (s) => {
      seen.session = s;
    });
    srv.on('stream', (stream) => {
      seen.stream = stream;
      stream.on('data', (d) => {
        seen.chunks.push(d);
        seen.order.push('data');
      });
      stream.on('end', () => {
        seen.order.push('end');
        stream.respond({ ':status': 200 }, { endStream: true });
        setTimeout(async () => {
          await closeServer(srv);
          resolve(seen);
        }, 20);
      });
    });
    srv.on('error', reject);
    listen(srv).then((port) => {
      const sock = net.connect(port, '127.0.0.1', () => {
        sock.write(Buffer.concat([f.PREFACE,
          frame(f.SETTINGS, 0, 0, Buffer.alloc(0)),
          frame(f.HEADERS, f.F_END_HEADERS, 1, REQ)]));
        for (const w of writes) {
          setTimeout(() => sock.write(w.bytes), w.at);
        }
        if (probeAt !== undefined) {
          setTimeout(() => {
            seen.probe = {
              bytes: seen.chunks.reduce((n, c) => n + c.length, 0),
              order: seen.order.slice(),
              frag: seen.session._frag,
              target: seen.session._fragTarget
            };
          }, probeAt);
        }
        setTimeout(() => sock.destroy(), 500);
      });
      sock.on('error', () => {});
    }, reject);
  });
}

// The terminal frame a raw peer sees for a zero-payload HEADERS whose frame
// header was split across two reads. The terminal frame is the verdict, not the
// debug string: node's strings come from nghttp2 and are a separate, pre-existing
// divergence (the pre-change tree carried the same ones).
function zeroHeadersTerminal(impl, flags) {
  return new Promise((resolve, reject) => {
    const srv = impl.createServer((req, res) => {
      res.end('ok');
    });
    srv.on('error', reject);
    listen(srv).then((port) => {
      const sock = net.connect(port, '127.0.0.1', () => {
        const h = frame(f.HEADERS, flags, 1, Buffer.alloc(0));
        sock.write(Buffer.concat([f.PREFACE,
          frame(f.SETTINGS, 0, 0, Buffer.alloc(0))]));
        setTimeout(() => sock.write(h.subarray(0, 5)), 20);
        setTimeout(() => sock.write(h.subarray(5)), 40);
      });
      sock.on('error', () => {});
      const chunks = [];
      sock.on('data', (d) => chunks.push(d));
      setTimeout(async () => {
        sock.destroy();
        await closeServer(srv);
        const bytes = Buffer.concat(chunks);
        let at = 0;
        let terminal = null;
        while (at + f.HEADER_LEN <= bytes.length) {
          const len = bytes.readUIntBE(at, 3);
          if (at + f.HEADER_LEN + len > bytes.length) {
            break;
          }
          const type = bytes[at + 3];
          if (type === f.RST_STREAM || type === f.GOAWAY) {
            const payload = bytes.subarray(at + f.HEADER_LEN, at + f.HEADER_LEN + len);
            terminal = {
              type,
              sid: bytes.readUInt32BE(at + 5) & 0x7fffffff,
              lastSid: type === f.GOAWAY ? payload.readUInt32BE(0) : null,
              code: payload.readUInt32BE(type === f.GOAWAY ? 4 : 0)
            };
          }
          at += f.HEADER_LEN + len;
        }
        resolve(terminal);
      }, 250);
    }, reject);
  });
}

test('a zero-payload HEADERS with a split header gets node\'s terminal frame', async () => {
  // Measured off a live node server (v26.12.1): the empty block is refused, but
  // the frame still has to be validated and its stream opened. Before this fix
  // the empty payload never reached _beginHeadersPieces and h2lean answered
  // ENHANCE_YOUR_CALM "HEADERS on an id below the highest one opened".
  const shapes = [
    ['plain', f.F_END_HEADERS | f.F_END_STREAM,
      { type: f.RST_STREAM, sid: 1, lastSid: null, code: f.PROTOCOL_ERROR }],
    ['padded', f.F_PADDED | f.F_END_HEADERS | f.F_END_STREAM,
      { type: f.GOAWAY, sid: 0, lastSid: 0, code: f.PROTOCOL_ERROR }],
    ['priority', f.F_PRIORITY | f.F_END_HEADERS | f.F_END_STREAM,
      { type: f.GOAWAY, sid: 0, lastSid: 0, code: f.FRAME_SIZE_ERROR }]
  ];
  for (const [name, flags, expected] of shapes) {
    const node = await zeroHeadersTerminal(http2, flags);
    const ours = await zeroHeadersTerminal(h2lean, flags);
    assert.deepStrictEqual(node, expected, `${name}: node's measured verdict moved`);
    assert.deepStrictEqual(ours, expected, `${name}: h2lean's verdict differs`);
  }
});

test('a split DATA slice reaches the application before the trailing read', async () => {
  const PAYLOAD = body(400);
  const data = frame(f.DATA, f.F_END_STREAM, 1, PAYLOAD);
  const cut = f.HEADER_LEN + 200;
  const seen = await exchange([
    { at: 20, bytes: data.subarray(0, cut) },
    { at: 80, bytes: data.subarray(cut) }
  ], 50);

  // The first payload-bearing read already delivered its 200 octets, while the
  // frame itself is still open. Frame-completion delivery would show zero here.
  assert.strictEqual(seen.probe.bytes, 200);
  assert.ok(seen.probe.frag > 0 && seen.probe.target === data.length,
    'the frame was still straddling at the probe');
  assert.deepStrictEqual(seen.probe.order, ['data']);

  assert.deepStrictEqual(Buffer.concat(seen.chunks), PAYLOAD);
  assert.strictEqual(seen.chunks.length, 2, 'one slice per payload-bearing read');
  // END_STREAM follows the last data event, never the first.
  assert.deepStrictEqual(seen.order, ['data', 'data', 'end']);
});

test('a padded frame split so the pad length arrives alone excludes every pad octet', async () => {
  const PAD = 5;
  const data = body(30);
  const padded = frame(f.DATA, f.F_PADDED | f.F_END_STREAM, 1,
    Buffer.concat([Buffer.from([PAD]), data, Buffer.alloc(PAD)]));
  const seen = await exchange([
    { at: 20, bytes: padded.subarray(0, f.HEADER_LEN + 1) },
    { at: 60, bytes: padded.subarray(f.HEADER_LEN + 1, f.HEADER_LEN + 16) },
    { at: 100, bytes: padded.subarray(f.HEADER_LEN + 16) }
  ], 40);

  // The first read carried the pad length only: no data event for it, and no
  // padding in the slices that followed.
  assert.strictEqual(seen.probe.bytes, 0);
  assert.deepStrictEqual(Buffer.concat(seen.chunks), data);
  assert.strictEqual(seen.chunks.length, 2);
  assert.deepStrictEqual(seen.order, ['data', 'data', 'end']);
});

test('split and whole padded DATA account for the same flow-control octets', async () => {
  const PAD = 5;
  const data = body(30);
  const payload = Buffer.concat([Buffer.from([PAD]), data, Buffer.alloc(PAD)]);
  const whole = frame(f.DATA, f.F_PADDED | f.F_END_STREAM, 1, payload);
  const cut = f.HEADER_LEN + 10;

  const split = await exchange([
    { at: 20, bytes: whole.subarray(0, cut) },
    { at: 80, bytes: whole.subarray(cut) }
  ]);
  const intact = await exchange([{ at: 20, bytes: whole }]);

  const fields = (seen) => ({
    bodyLen: seen.stream._bodyLen,
    recv: seen.session.state.effectiveRecvDataLength,
    streamWin: seen.stream._state.localWindowSize,
    unannounced: seen.stream._unannounced,
    connUsed: seen.session._connRecvUsed
  });
  assert.deepStrictEqual(fields(split), fields(intact));
  assert.strictEqual(fields(split).bodyLen, 30);
  assert.strictEqual(fields(split).recv, 30);
  assert.strictEqual(fields(split).unannounced, 30, 'no credit for pad or padding');
});

test('the session retains no payload bytes once a split DATA frame completes', async () => {
  const PAYLOAD = body(512);
  const data = frame(f.DATA, f.F_END_STREAM, 1, PAYLOAD);
  const cut = f.HEADER_LEN + 100;
  const seen = await exchange([
    { at: 20, bytes: data.subarray(0, cut) },
    { at: 80, bytes: data.subarray(cut) }
  ]);

  const s = seen.session;
  assert.strictEqual(s._frag, 0);
  assert.strictEqual(s._fragTarget, null);
  assert.strictEqual(s._fragStream, null);
  assert.strictEqual(s._fragCtrl, null);
  assert.strictEqual(s._hdrSid, -1);
  assert.strictEqual(s._hdrPieces, null);
  // The decoder scratch is a fixed connection-wide buffer, not a frame holder;
  // everything else the session owns must be far smaller than the payload.
  const owned = s._memUsed - s._decoder.scratch.byteLength;
  assert.ok(owned < PAYLOAD.length,
    `the session still holds ${owned} octets beyond its decoder scratch`);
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

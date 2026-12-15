// Frame-level bounds on outbound ORIGIN (RFC 8336) and ALTSVC (RFC 7838): no frame
// may exceed the peer's SETTINGS_MAX_FRAME_SIZE (RFC 7540 4.1, MUST). Both roles are
// driven by a raw peer: the server half reads h2lean's frames off a net socket, the
// client half writes frames to h2lean (and to node) over a TLS socket.
//
// Measured against a live v26.15.0 server with the raw-peer probe and against node's
// bundled internal/http2/core.js and src/node_http2.cc:
//   * 1365 origins of 10 octets -> one ORIGIN of 16380, both stacks. At 1366 the
//     payload is 16392: node aborts the process in
//     Http2Session::Origin (CHECK_EQ(nghttp2_submit_origin(...) == 0)), h2lean used to
//     put the oversized frame on the wire. It now emits 16380 + 12, and RFC 8336 2.2
//     makes clients union successive ORIGIN frames (node's onOrigin adds each entry).
//   * node caps ALTSVC at kMaxALTSVC = 16382 in JS before the C++ CHECK_EQ on
//     nghttp2_submit_altsvc. Because a peer cannot advertise a max frame size below
//     16384, that cap already keeps a legal ALTSVC within the peer's frame size;
//     both stacks answer SETTINGS_MAX_FRAME_SIZE=8000 with GOAWAY PROTOCOL_ERROR.
//     The new guard is therefore exercised white-box, by setting the public
//     session.remoteSettings.maxFrameSize to 8000 before the call.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const net = require('node:net');
const tls = require('node:tls');
const f = require('../lib/frames');
const http2 = require('node:http2');
const h2lean = require('../index');
const { listen, closeServer } = require('./diff-harness');
const { key, cert } = require('./fixtures-tls')();

function frame(type, flags, sid, payload) {
  const head = Buffer.alloc(f.HEADER_LEN);
  f.writeHeader(head, 0, payload.length, type, flags, sid);
  return Buffer.concat([head, payload]);
}

// Server role: a raw h2c client negotiates the given max_frame_size, waits for the
// server to see its SETTINGS, then records every ORIGIN/ALTSVC frame the call produced.
function serverFrames(call, opts = {}) {
  const { peerMax, remoteMax } = opts;
  return new Promise((resolve) => {
    let error = null;
    const srv = h2lean.createServer((req, res) => {
      res.writeHead(200); res.end('ok');
    });
    srv.on('session', (sess) => {
      sess.on('remoteSettings', () => {
        if (remoteMax !== undefined) {
          sess.remoteSettings.maxFrameSize = remoteMax;
        }
        try {
          call(sess);
        } catch (e) {
          error = { code: e.code, kind: e.constructor.name };
        }
      });
    });
    srv.on('error', () => {});
    listen(srv).then((port) => {
      const sock = net.connect(port, '127.0.0.1');
      const frames = [];
      let acc = Buffer.alloc(0);
      sock.on('error', () => {});
      sock.on('connect', () => {
        const settings = Buffer.alloc(peerMax === undefined ? 0 : 6);
        if (peerMax !== undefined) {
          settings.writeUInt16BE(5, 0); // SETTINGS_MAX_FRAME_SIZE
          settings.writeUInt32BE(peerMax, 2);
        }
        sock.write(Buffer.concat([f.PREFACE, frame(f.SETTINGS, 0, 0, settings)]));
      });
      sock.on('data', (chunk) => {
        acc = Buffer.concat([acc, chunk]);
        while (acc.length >= f.HEADER_LEN) {
          const len = acc.readUIntBE(0, 3);
          if (acc.length < f.HEADER_LEN + len) {
            break;
          }
          const type = acc[3];
          const payload = acc.subarray(f.HEADER_LEN, f.HEADER_LEN + len);
          if (type === f.ORIGIN || type === f.ALTSVC) {
            frames.push({ type, len, payload: Buffer.from(payload) });
          } else if (type === f.GOAWAY) {
            frames.push({ type, len, code: payload.readUInt32BE(0) });
          }
          acc = acc.subarray(f.HEADER_LEN + len);
        }
      });
      setTimeout(async () => {
        sock.destroy();
        await closeServer(srv);
        resolve({ frames, error });
      }, 250);
    });
  });
}

function origins(n, len) {
  return Array.from({ length: n }, () => ({ origin: 'a'.repeat(len) }));
}

function entries(payload) {
  const out = [];
  let off = 0;
  while (off + 2 <= payload.length) {
    const len = payload.readUInt16BE(off);
    off += 2;
    out.push(payload.toString('latin1', off, off + len));
    off += len;
  }
  assert.strictEqual(off, payload.length, 'ORIGIN payload ends on an entry boundary');
  return out;
}

test('ORIGIN: 16380 is one frame, 16392 splits at 16380 + 12 without cutting an entry', async () => {
  const at = await serverFrames((s) => s.origin(...origins(1365, 10)));
  assert.deepStrictEqual(at.error, null);
  assert.deepStrictEqual(at.frames.map((x) => x.len), [16380]);
  assert.strictEqual(entries(at.frames[0].payload).length, 1365);

  const over = await serverFrames((s) => s.origin(...origins(1366, 10)));
  assert.deepStrictEqual(over.error, null);
  assert.deepStrictEqual(over.frames.map((x) => x.len), [16380, 12]);
  const got = over.frames.flatMap((x) => entries(x.payload));
  assert.strictEqual(got.length, 1366);
  assert.ok(got.every((o) => o === 'a'.repeat(10)));
});

test('ORIGIN: an entry of exactly maxFrameSize fits; a list over it splits per entry', async () => {
  const exact = await serverFrames((s) => s.origin(...origins(1, 16382)));
  assert.deepStrictEqual(exact.error, null);
  assert.deepStrictEqual(exact.frames.map((x) => x.len), [16384]);

  const split = await serverFrames((s) => s.origin(...origins(2, 8191)));
  assert.deepStrictEqual(split.error, null);
  assert.deepStrictEqual(split.frames.map((x) => x.len), [8193, 8193]);
  assert.deepStrictEqual(split.frames.flatMap((x) => entries(x.payload)).length, 2);
});

test('ORIGIN: an entry larger than the peer max is refused before any frame is sent', async () => {
  const at = await serverFrames((s) => s.origin(...origins(1, 7998)), { remoteMax: 8000 });
  assert.deepStrictEqual(at.error, null);
  assert.deepStrictEqual(at.frames.map((x) => x.len), [8000]);

  const over = await serverFrames((s) => s.origin(...origins(1, 7999)), { remoteMax: 8000 });
  assert.deepStrictEqual(over.error, { code: 'ERR_HTTP2_ORIGIN_LENGTH', kind: 'TypeError' });
  assert.deepStrictEqual(over.frames, []);
});

// payload = 2 + origin.length + alt.length; origin is 19 octets, alt is 'h2="' + n + '"'.
const altsvcWith = (n) => (s) =>
  s.altsvc('h2="' + 'b'.repeat(n) + '"', { origin: 'https://example.com' });

test('ALTSVC: 8000-octet frame at the peer max, 8001 refused with node\'s JS error class', async () => {
  const at = await serverFrames(altsvcWith(7974), { remoteMax: 8000 });
  assert.deepStrictEqual(at.error, null);
  assert.deepStrictEqual(at.frames.map((x) => x.len), [8000]);

  const over = await serverFrames(altsvcWith(7975), { remoteMax: 8000 });
  assert.deepStrictEqual(over.error, { code: 'ERR_HTTP2_ALTSVC_LENGTH', kind: 'TypeError' });
  assert.deepStrictEqual(over.frames, []);
});

test('ALTSVC: the node JS cap still bounds a default-peer frame to 16384', async () => {
  // alt.length + origin.length == 16382 -> payload 16384 (the RFC 9113 6.5.2 minimum).
  const at = await serverFrames(altsvcWith(16382 - 19 - 5));
  assert.deepStrictEqual(at.error, null);
  assert.deepStrictEqual(at.frames.map((x) => x.len), [16384]);
});

// Precondition for the white-box guard above: a peer cannot actually advertise 8000.
test('SETTINGS_MAX_FRAME_SIZE=8000 is refused by both stacks with GOAWAY(PROTOCOL_ERROR)', async () => {
  const raw = (lib) => new Promise((resolve) => {
    const srv = lib.createServer((req, res) => {
      res.writeHead(200);
      res.end('ok');
    });
    srv.on('error', () => {});
    listen(srv).then((port) => {
      const sock = net.connect(port, '127.0.0.1');
      let got = null;
      sock.on('error', () => {});
      sock.on('connect', () => {
        const s = Buffer.alloc(15);
        s.writeUIntBE(6, 0, 3); s[3] = 4; s.writeUInt16BE(5, 9); s.writeUInt32BE(8000, 11);
        sock.write(Buffer.concat([f.PREFACE, s]));
      });
      let acc = Buffer.alloc(0);
      sock.on('data', (chunk) => {
        acc = Buffer.concat([acc, chunk]);
        while (acc.length >= f.HEADER_LEN) {
          const len = acc.readUIntBE(0, 3);
          if (acc.length < f.HEADER_LEN + len) {
            break;
          }
          if (acc[3] === f.GOAWAY) {
            got = acc.readUInt32BE(f.HEADER_LEN + 4); // GOAWAY error code, after lastStreamID
          }
          acc = acc.subarray(f.HEADER_LEN + len);
        }
      });
      setTimeout(() => {
        sock.destroy();
        closeServer(srv).then(() => resolve(got));
      }, 200);
    });
  });
  const want = await raw(http2);
  assert.strictEqual(want, f.PROTOCOL_ERROR, 'precondition: node refuses the value');
  assert.strictEqual(await raw(h2lean), want);
});

// Client role: a raw TLS peer writes two ORIGIN frames and one ALTSVC frame. Both
// clients must emit one event per frame and keep the union of the two ORIGIN entries.
function clientFrames(lib) {
  return new Promise((resolve) => {
    const sockets = new Set();
    const srv = tls.createServer({ key, cert, ALPNProtocols: ['h2'] }, (sock) => {
      sockets.add(sock);
      sock.on('error', () => {});
      sock.on('close', () => sockets.delete(sock));
      // A peer speaks only after the client's preface: sending first makes both
      // stacks discard the frames instead of delivering them.
      sock.once('data', () => {
        sock.write(frame(f.SETTINGS, 0, 0, Buffer.alloc(0)));
        const sendOrigins = (list) => {
          const payload = Buffer.allocUnsafe(list.reduce((n, o) => n + 2 + o.length, 0));
          let off = 0;
          for (const o of list) {
            payload.writeUInt16BE(o.length, off);
            payload.write(o, off + 2, 'latin1');
            off += 2 + o.length;
          }
          sock.write(frame(f.ORIGIN, 0, 0, payload));
        };
        sendOrigins(['https://a.example']);
        sendOrigins(['https://b.example']);
        const origin = 'https://a.example';
        const alt = 'h2="alt.example:443"';
        const payload = Buffer.allocUnsafe(2 + origin.length + alt.length);
        payload.writeUInt16BE(origin.length, 0);
        payload.write(origin, 2, 'latin1');
        payload.write(alt, 2 + origin.length, 'latin1');
        sock.write(frame(f.ALTSVC, 0, 0, payload));
      });
    });
    srv.on('error', () => {});
    listen(srv).then((port) => {
      const client = lib.connect(`https://127.0.0.1:${port}`, { rejectUnauthorized: false });
      client.on('error', () => {});
      const originsSeen = [];
      const altsvcSeen = [];
      client.on('origin', (list) => originsSeen.push([...list]));
      client.on('altsvc', (a, o, sid) => altsvcSeen.push({ alt: a, origin: o, sid }));
      setTimeout(() => {
        const set = client.originSet;
        const out = {
          origins: originsSeen,
          altsvc: altsvcSeen,
          set: set === undefined ? undefined : set.slice().sort()
        };
        client.destroy();
        for (const sock of sockets) {
          sock.destroy();
        }
        closeServer(srv).then(() => resolve(out));
      }, 250);
    });
  });
}

test('client role: h2lean unions two raw ORIGIN frames and decodes a raw ALTSVC like node', async () => {
  const a = await clientFrames(http2);
  const b = await clientFrames(h2lean);
  const strip = (s) => s.replace(/:\d+$/, ':P');
  assert.deepStrictEqual(b.origins, a.origins);
  assert.deepStrictEqual(b.altsvc, a.altsvc);
  assert.deepStrictEqual(b.set && b.set.map(strip), a.set && a.set.map(strip));
  assert.deepStrictEqual(a.origins, [['https://a.example'], ['https://b.example']],
    'precondition: node emits one event per ORIGIN frame');
  assert.ok(a.set.includes('https://a.example') && a.set.includes('https://b.example'),
    'precondition: node unions the two frames into its originSet');
});

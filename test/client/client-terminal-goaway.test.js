// One goodbye or two, and the resets that go with it: fatal inbound frames vs
// graceful teardown, with three requests in flight so the N-1 RSTs are visible.
// Measured off a live node v26.14.0 client against a raw frame-decoding peer
// (re-confirmed on v26.15.0 with the resets):
//   * an HTTP/1 server answering the preface with 400 -> ONE GOAWAY(0, 1,
//     "SETTINGS expected"), then the stream and session errors, no RST_STREAM;
//   * a malformed inbound DATA frame -> ONE GOAWAY(0, 1, <nghttp2's reason>),
//     no RST_STREAM;
//   * close() followed by destroy(err, 8) -> TWO GOAWAYs (0 then 8) and
//     RST(1,8) RST(3,8);
//   * goaway() followed by destroy(err, 8) -> same;
//   * destroy() alone -> ONE GOAWAY(0, 0) and RST(1,0) RST(3,0).
// closeSession destroys the stream handles on fatal termination (core.js:1256-1282),
// so Http2Stream._destroy passes kNoRstStream (core.js:2595). The fatal paths are
// the ones h2lean used to answer with a second GOAWAY and with N-1 resets.
// DIVERGENCES.md entry 2 records the first GOAWAY's still-divergent code and
// debug string; this file pins the frame counts on both arms.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const net = require('node:net');
const http2 = require('node:http2');
const h2lean = require('../../index');
const f = require('../../lib/frames');

const PREFACE = Buffer.from('PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n');
const delay = (ms) => new Promise((r) => setTimeout(r, ms));
const goaways = (wire) => wire.filter((s) => s.startsWith('GOAWAY('));
const rsts = (wire) => wire.filter((s) => s.startsWith('RST('));

function frame(type, flags, sid, payload) {
  const head = Buffer.alloc(f.HEADER_LEN);
  f.writeHeader(head, 0, payload.length, type, flags, sid);
  return Buffer.concat([head, payload]);
}

// A raw peer that completes the handshake unless the mode is an HTTP/1 refusal,
// records every GOAWAY (debug data included) and RST_STREAM the client sends, and answers a
// request with the malformed DATA frame for the fatal-frame case. Socket events
// are deliberately not recorded: a clean FIN vs ECONNRESET after a goodbye is
// the CONTRIBUTING.md GOAWAY-echo race, below the HTTP/2 surface.
function peer(wire, mode) {
  return new Promise((resolve) => {
    const sockets = [];
    const srv = net.createServer((sock) => {
      sockets.push(sock);
      sock.on('error', () => {});
      let buf = Buffer.alloc(0);
      let prefaceSeen = false;
      sock.on('data', (d) => {
        buf = Buffer.concat([buf, d]);
        if (!prefaceSeen) {
          const i = buf.indexOf(PREFACE);
          if (i < 0) {
            return;
          }
          prefaceSeen = true;
          buf = buf.subarray(i + PREFACE.length);
          if (mode === 'http1') {
            sock.write('HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\n\r\n');
            return;
          }
          sock.write(frame(f.SETTINGS, 0, 0, Buffer.alloc(0)));
        }
        while (buf.length >= f.HEADER_LEN) {
          const len = buf.readUIntBE(0, 3);
          if (buf.length < f.HEADER_LEN + len) {
            break;
          }
          const type = buf[3];
          const flags = buf[4];
          const sid = buf.readUInt32BE(5) & 0x7fffffff;
          const body = buf.subarray(f.HEADER_LEN, f.HEADER_LEN + len);
          buf = buf.subarray(f.HEADER_LEN + len);
          if (type === f.GOAWAY) {
            wire.push(`GOAWAY(${body.readUInt32BE(0)},${body.readUInt32BE(4)},`
              + `"${body.subarray(8).toString('latin1')}")`);
          } else if (type === f.RST_STREAM) {
            wire.push(`RST(${sid},${body.readUInt32BE(0)})`);
          } else if (type === f.SETTINGS && !(flags & f.F_ACK)) {
            sock.write(frame(f.SETTINGS, f.F_ACK, 0, Buffer.alloc(0)));
          } else if (mode === 'bad-data' && type === f.HEADERS && sid === 1) {
            // pad length 1, zero payload octets: PROTOCOL_ERROR on the client.
            sock.write(frame(f.DATA, f.F_PADDED, sid, Buffer.from([1])));
          }
        }
      });
    });
    srv.on('error', () => {});
    srv.listen(0, '127.0.0.1', () => resolve({ srv, port: srv.address().port, sockets }));
  });
}

async function transcript(impl, mode, action) {
  const wire = [];
  const { srv, port, sockets } = await peer(wire, mode);
  let client;
  try {
    client = impl.connect(`http://127.0.0.1:${port}`);
    client.on('error', () => {});
    await new Promise((r) => client.once('connect', r));
    for (let i = 0; i < 3; i++) {
      const req = client.request({ ':path': '/x' });
      req.on('error', () => {});
      req.resume();
      req.end();
    }
    await delay(60);
    if (action === 'close') {
      client.close();
      await delay(60);
      client.destroy(new Error('boom'), 8);
    } else if (action === 'goaway') {
      client.goaway(0);
      await delay(60);
      client.destroy(new Error('boom'), 8);
    } else if (action === 'destroy') {
      client.destroy();
    }
    await delay(250);
    return wire;
  } finally {
    if (client) {
      // Already destroyed by the teardown under test in most cases.
      try {
        client.destroy();
      } catch { /* ignore */ }
    }
    for (const s of sockets) {
      s.destroy();
    }
    srv.close();
  }
}

test('HTTP/1 refusal of the preface: one GOAWAY and no RST on each stack', async () => {
  const native = await transcript(http2, 'http1', null);
  const ours = await transcript(h2lean, 'http1', null);
  assert.deepStrictEqual(native, ['GOAWAY(0,1,"SETTINGS expected")']);
  // The first goodbye's code and reason are still h2lean's own; only the count
  // is aligned (entry 2). destroy(err) must not add a GOAWAY(2) or resets.
  assert.strictEqual(goaways(ours).length, 1, `h2lean sent ${JSON.stringify(ours)}`);
  assert.deepStrictEqual(goaways(ours), ['GOAWAY(0,6,"frame larger than our advertised max frame size")']);
  assert.deepStrictEqual(rsts(ours), rsts(native));
  assert.deepStrictEqual(rsts(native), []);
});

test('fatal inbound DATA frame: one GOAWAY and no RST on each stack', async () => {
  const native = await transcript(http2, 'bad-data', null);
  const ours = await transcript(h2lean, 'bad-data', null);
  assert.deepStrictEqual(native, ['GOAWAY(0,1,"DATA: stream not opened")']);
  // Same code, h2lean's own debug string; again no second goodbye or resets.
  assert.strictEqual(goaways(ours).length, 1, `h2lean sent ${JSON.stringify(ours)}`);
  assert.deepStrictEqual(goaways(ours), ['GOAWAY(0,1,"pad larger than the DATA payload")']);
  assert.deepStrictEqual(rsts(ours), rsts(native));
  assert.deepStrictEqual(rsts(native), []);
});

test('destroy() after a graceful close() still sends a second GOAWAY and N-1 RSTs', async () => {
  const native = await transcript(http2, 'plain', 'close');
  const ours = await transcript(h2lean, 'plain', 'close');
  assert.deepStrictEqual(native, ['GOAWAY(0,0,"")', 'RST(1,8)', 'RST(3,8)', 'GOAWAY(0,8,"")']);
  assert.deepStrictEqual(ours, native);
});

test('destroy() after an application goaway() still sends a second GOAWAY and N-1 RSTs', async () => {
  const native = await transcript(http2, 'plain', 'goaway');
  const ours = await transcript(h2lean, 'plain', 'goaway');
  assert.deepStrictEqual(native, ['GOAWAY(0,0,"")', 'RST(1,8)', 'RST(3,8)', 'GOAWAY(0,8,"")']);
  assert.deepStrictEqual(ours, native);
});

test('plain destroy() sends one GOAWAY and N-1 RSTs', async () => {
  const native = await transcript(http2, 'plain', 'destroy');
  const ours = await transcript(h2lean, 'plain', 'destroy');
  assert.deepStrictEqual(native, ['RST(1,0)', 'RST(3,0)', 'GOAWAY(0,0,"")']);
  assert.deepStrictEqual(ours, native);
});

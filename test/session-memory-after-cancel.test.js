// h2lean-native counterpart of node's unportable
// `test/parallel/test-http2-session-memory-after-cancel.js` (DIVERGENCES.md's
// "Upstream scenarios that could not be ported"): upstream's only verdict is
// nghttp2's C++ session-memory credit, which on v26.12.1 resets the post-cancel
// request with ENHANCE_YOUR_CALM and reports ERR_HTTP2_STREAM_ERROR, while the
// assertion in the upstream file is stale. h2lean has no C++ stream objects, so
// the charge it can actually bound is the body bytes a stream parks while the
// peer grants no credit, plus one STREAM_HOLD_CHARGE per blocked stream
// (SECURITY.md, `STREAM_HOLD_CHARGE`). This test pins that native budget: a
// stalled stream fills it, the next request is refused with REFUSED_STREAM,
// and cancelling the stalled stream returns the charge so a later request is
// served on the same connection. No node arm is compared because the two
// budgets charge different things (DIVERGENCES.md entry 23).
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const net = require('node:net');
const f = require('../lib/frames');
const h2lean = require('../index');
const { listen, closeServer } = require('./diff-harness');

// The connection's own first SETTINGS plus this block: GET /, :scheme http from
// the static table, then :authority as a literal with an indexed name.
const REQ = Buffer.from([0x82, 0x84, 0x86, 0x01, 9,
  ...Buffer.from('localhost', 'latin1')]);
const PARK = 1024 * 1024; // 1 decimal MB per response body
const CAP_MB = 3; // hold ceiling 3 000 000: three parked 1 MiB bodies fit, four do not

function frame(type, flags, sid, payload) {
  const head = Buffer.alloc(f.HEADER_LEN);
  f.writeHeader(head, 0, payload.length, type, flags, sid);
  return Buffer.concat([head, payload]);
}

function rst(sid, code) {
  const body = Buffer.alloc(4);
  body.writeUInt32BE(code, 0);
  return frame(f.RST_STREAM, 0, sid, body);
}

function wait(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

test('a cancelled stream returns its parked-body charge to the session budget', async (t) => {
  const body = Buffer.alloc(PARK, 0x62);
  const accepted = [];
  const srv = h2lean.createServer({ maxSessionMemory: CAP_MB });
  srv.on('error', () => {});
  srv.on('stream', (stream) => {
    accepted.push(stream.id);
    stream.on('error', () => {});
    stream.respond({ ':status': 200, 'content-length': String(PARK) });
    stream.end(body);
  });
  t.after(() => closeServer(srv));
  const port = await listen(srv);

  const sock = net.connect(port, '127.0.0.1');
  t.after(() => sock.destroy());
  sock.on('error', () => {});

  const seen = [];
  let pending = Buffer.alloc(0);
  sock.on('data', (chunk) => {
    pending = Buffer.concat([pending, chunk]);
    for (;;) {
      if (pending.length < f.HEADER_LEN) {
        return;
      }
      const len = (pending[0] << 16) | (pending[1] << 8) | pending[2];
      if (pending.length < f.HEADER_LEN + len) {
        return;
      }
      const type = pending[3];
      const sid = pending.readUInt32BE(5) & 0x7fffffff;
      const payload = pending.subarray(f.HEADER_LEN, f.HEADER_LEN + len);
      pending = pending.subarray(f.HEADER_LEN + len);
      if (type === f.HEADERS) {
        // The response :status is the first HPACK indexed field (0x88 = 200).
        seen.push({ type: 'HEADERS', sid, status: payload[0] });
      } else if (type === f.RST_STREAM) {
        seen.push({ type: 'RST', sid, code: payload.readUInt32BE(0) });
      } else if (type === f.GOAWAY) {
        seen.push({ type: 'GOAWAY', code: payload.readUInt32BE(4) });
      }
    }
  });

  await new Promise((resolve) => sock.once('connect', resolve));
  sock.write(Buffer.concat([f.PREFACE, frame(f.SETTINGS, 0, 0, Buffer.alloc(0))]));
  await wait(50);

  // Streams 1, 3 and 5 each park about 1 MiB: the 65 535-byte connection
  // window lets a little through, the rest is held against the 3 MB ceiling.
  for (const sid of [1, 3, 5]) {
    sock.write(frame(f.HEADERS, f.F_END_HEADERS | f.F_END_STREAM, sid, REQ));
    await wait(100);
  }
  // Stream 7 would park a fourth 1 MiB body, crossing the ceiling: refused,
  // but the connection survives and the handler never runs for it.
  sock.write(frame(f.HEADERS, f.F_END_HEADERS | f.F_END_STREAM, 7, REQ));
  await wait(100);
  assert.deepStrictEqual(accepted, [1, 3, 5], 'the over-ceiling request is refused at accept time');
  assert.ok(seen.some((e) => e.type === 'RST' && e.sid === 7 && e.code === 7),
    `the refusal is RST_STREAM(REFUSED_STREAM), got ${JSON.stringify(seen)}`);

  // Cancelling stream 1 releases its parked body and blocked-stream slot.
  sock.write(rst(1, 0));
  await wait(100);

  // The charge is gone, so the same connection serves a new request.
  sock.write(frame(f.HEADERS, f.F_END_HEADERS | f.F_END_STREAM, 9, REQ));
  await wait(100);
  assert.deepStrictEqual(accepted, [1, 3, 5, 9], 'the post-cancel request reaches the handler');
  assert.ok(seen.some((e) => e.type === 'HEADERS' && e.sid === 9 && e.status === 0x88),
    `the post-cancel request is answered with :status 200, got ${JSON.stringify(seen)}`);
  assert.ok(!seen.some((e) => e.type === 'GOAWAY'),
    `the session stayed up, got ${JSON.stringify(seen)}`);
});

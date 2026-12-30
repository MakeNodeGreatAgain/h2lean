// Credit exhaustion in the server compat (req, res) API. The existing unread-request
// budget tests drive the low-level 'stream' API (test/session-memory-unread-request.test.js)
// or the client side (test/client/client-unread-budget.test.js); test/backpressure.test.js:261
// only checks ['close','end'] for a 3000 B unread body, well inside any credit limit.
// Here a compat handler never reads req and keeps res open (ending the response would
// reset an unread request with NO_ERROR and erase the pressure), while a raw peer
// uploads past maxSessionMemory and then opens new streams. Both verdicts were measured
// against live node v26.15.0 and h2lean in the same session (DIVERGENCES.md 49):
// node neither counts the unread DATA nor refuses new streams; h2lean charges the exact
// wire octets and refuses each new stream with RST_STREAM(ENHANCE_YOUR_CALM=11).
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const net = require('node:net');
const http2 = require('node:http2');
const h2lean = require('../index');
const f = require('../lib/frames');
const { listen, closeServer } = require('./diff-harness');

const CAP_MB = 1; // decimal: 1 000 000 octets
const UPLOAD = 3.5 * 1024 * 1024; // 3 670 016: crosses the budget while unread
const WIN = 8 * 1024 * 1024; // both windows wide enough to carry the whole upload
const CHUNK = 16384;
const REQ = Buffer.from([0x82, 0x84, 0x86, 0x01, 9, ...Buffer.from('localhost', 'latin1')]);
const DEADLINE = 3000;

function frame(type, flags, sid, payload) {
  const body = payload || Buffer.alloc(0);
  const head = Buffer.alloc(f.HEADER_LEN);
  f.writeHeader(head, 0, body.length, type, flags, sid);
  return body.length === 0 ? head : Buffer.concat([head, body]);
}

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

function waitUntil(fn, what) {
  return new Promise((resolve, reject) => {
    const started = Date.now();
    const tick = () => {
      if (fn()) {
        resolve();
        return;
      }
      if (Date.now() - started > DEADLINE) {
        reject(new Error(`deadline waiting for ${what}`));
        return;
      }
      setTimeout(tick, 10);
    };
    tick();
  });
}

async function compatCreditSession(impl, t) {
  const seen = { rst: [], headers: [], goaway: null };
  const reqs = [];
  let session = null;
  let acked = false;
  const srv = impl.createServer({ maxSessionMemory: CAP_MB,
    settings: { initialWindowSize: WIN } });
  srv.on('session', (s) => {
    session = s;
    s.setLocalWindowSize(WIN);
    s.on('error', () => {});
  });
  // Compat handler: never reads req, keeps res open so the stream stays held.
  srv.on('request', (req, res) => {
    reqs.push(req);
    res.writeHead(200);
  });
  const port = await listen(srv);

  const sock = net.connect(port, '127.0.0.1');
  t.after(async () => {
    sock.destroy();
    for (const s of [...(srv.sessions || [])]) {
      s.destroy();
    }
    await closeServer(srv);
  });
  sock.on('error', () => {});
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
      const flags = pending[4];
      const sid = pending.readUInt32BE(5) & 0x7fffffff;
      const body = pending.subarray(f.HEADER_LEN, f.HEADER_LEN + len);
      pending = pending.subarray(f.HEADER_LEN + len);
      if (type === f.SETTINGS && !(flags & f.F_ACK)) {
        sock.write(frame(f.SETTINGS, f.F_ACK, 0));
      } else if (type === f.SETTINGS && (flags & f.F_ACK)) {
        acked = true;
      } else if (type === f.HEADERS) {
        seen.headers.push(sid);
      } else if (type === f.RST_STREAM) {
        seen.rst.push({ sid, code: body.readUInt32BE(0) });
      } else if (type === f.GOAWAY) {
        seen.goaway = body.readUInt32BE(4);
      }
    }
  });
  await onceConnect(sock);
  sock.write(Buffer.concat([f.PREFACE, frame(f.SETTINGS, 0, 0)]));
  // Wait for our SETTINGS ACK to land: before it both stacks seed the stream window
  // at 65535, not the advertised 8 MiB.
  await waitUntil(() => acked, 'SETTINGS ACK');

  sock.write(frame(f.HEADERS, f.F_END_HEADERS, 1, REQ));
  await waitUntil(() => reqs.length === 1, 'first compat request');
  const parts = [];
  for (let n = 0; n < UPLOAD; n += CHUNK) {
    parts.push(frame(f.DATA, 0, 1, Buffer.alloc(CHUNK, 0x61)));
  }
  sock.write(Buffer.concat(parts));
  return {
    seen,
    reqs,
    get session() {
      return session;
    },
    probe: (sid) => sock.write(frame(f.HEADERS, f.F_END_HEADERS, sid, REQ))
  };
}

function onceConnect(sock) {
  return new Promise((resolve, reject) => {
    sock.once('connect', resolve);
    sock.once('error', reject);
  });
}

test('node compat: unread upload over maxSessionMemory refuses nothing (measured)', async (t) => {
  const state = await compatCreditSession(http2, t);
  // Let the whole 3.5 MiB land before probing, then give the peer a settle window.
  await sleep(250);
  state.probe(3);
  state.probe(5);
  await sleep(300);
  assert.deepStrictEqual(state.seen.rst, [],
    `node sent no RST_STREAM (${JSON.stringify(state.seen)})`);
  assert.deepStrictEqual(state.seen.headers, [1],
    `node neither serves nor refuses the over-budget streams (${JSON.stringify(state.seen)})`);
  assert.strictEqual(state.reqs.length, 1, 'node emitted no further compat requests');
});

test('KNOWN DIVERGENCE: h2lean compat refuses with ENHANCE_YOUR_CALM, recovers on read', async (t) => {
  const state = await compatCreditSession(h2lean, t);
  // The charge is exact white-box: every unread wire octet enters session._unreadBytes.
  await waitUntil(() => state.session._unreadBytes === UPLOAD, 'full unread charge');
  assert.strictEqual(state.session._unreadBytes, UPLOAD, 'exact unread charge');

  state.probe(3);
  state.probe(5);
  await waitUntil(() => state.seen.rst.length === 2, 'two ENHANCE_YOUR_CALM refusals');
  assert.deepStrictEqual(state.seen.rst, [
    { sid: 3, code: f.ENHANCE_YOUR_CALM },
    { sid: 5, code: f.ENHANCE_YOUR_CALM }
  ], 'both new streams are refused with ENHANCE_YOUR_CALM');
  assert.deepStrictEqual(state.seen.headers, [1], 'refused streams are not served');
  assert.strictEqual(state.seen.goaway, null, 'session survives the refusals');
  assert.strictEqual(state.reqs.length, 1, 'no compat handler ran for refused streams');

  // Reading through the compat req releases the charge, so a later stream is served.
  state.reqs[0].resume();
  await waitUntil(() => state.session._unreadBytes === 0, 'charge released by compat read');
  state.probe(7);
  await waitUntil(() => state.seen.headers.includes(7), 'post-recovery stream served');
  assert.deepStrictEqual(state.seen.headers, [1, 7], 'the later stream is served');
  assert.deepStrictEqual(state.seen.rst, [
    { sid: 3, code: f.ENHANCE_YOUR_CALM },
    { sid: 5, code: f.ENHANCE_YOUR_CALM }
  ], 'no refusal after the recovery');
  assert.strictEqual(state.reqs.length, 2, 'the recovered compat request was delivered');
});

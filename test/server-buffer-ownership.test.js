// Server staging-buffer ownership. A net/TLS socket copies or encrypts at flush, so its
// write callback is a real boundary and a completed stage may be reused. A generic
// Duplex can hand the very buffer it was given to its peer and hold it until the peer
// reads; there the callback fires too early and a reused stage rewrites bytes already
// promised. The paused-peer tests below snapshot the LIVE views at write time, the
// white-box ones follow a stage into the pool and back.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const { EventEmitter } = require('node:events');
const net = require('node:net');
const { duplexPair } = require('node:stream');
const h2lean = require('../index');
const f = require('../lib/frames');

function netStub() {
  const sock = new net.Socket();
  Object.defineProperty(sock, 'destroyed', { value: false, writable: true, configurable: true });
  const written = [];
  sock._write = (buf, enc, cb) => {
    written.push({ buf, snap: Buffer.from(buf), cb: cb || null, done: false });
  };
  sock.cork = () => {};
  sock.uncork = () => {};
  sock.destroy = () => {
    sock.destroyed = true;
  };
  return { sock, written };
}

function genericStub() {
  const sock = new EventEmitter();
  sock.writable = true;
  sock.connecting = false;
  sock.destroyed = false;
  const written = [];
  sock.write = (buf, cb) => {
    written.push({ buf, snap: Buffer.from(buf), cb: cb || null, done: false });
    return true;
  };
  sock.cork = () => {};
  sock.uncork = () => {};
  sock.destroy = () => {
    sock.destroyed = true;
  };
  return { sock, written };
}

function drain(written) {
  for (let guard = 0; guard < 30; guard++) {
    const pending = written.filter((w) => w.cb && !w.done);
    if (pending.length === 0) {
      return;
    }
    for (const w of pending) {
      w.done = true;
      w.cb();
    }
  }
  throw new Error('the outbound queue never drained');
}

async function connected(kind, options) {
  const { sock, written } = kind === 'net' ? netStub() : genericStub();
  const session = h2lean.performServerHandshake(sock, options);
  session.on('error', () => {});
  await new Promise((r) => setImmediate(r));
  drain(written);
  return { sock, session, written };
}

function ping(fill) {
  const b = Buffer.allocUnsafe(f.HEADER_LEN + 8);
  f.writeHeader(b, 0, 8, f.PING, 0, 0);
  b.fill(fill, f.HEADER_LEN);
  return b;
}

function sendBatch(session, written, fill) {
  session._inBatch = true;
  session._frame(f.PING, 0, 0, Buffer.alloc(8, fill), true);
  const stage = session._stage;
  session._flush();
  const at = written.length - 1;
  assert.ok(written[at].buf.equals(ping(fill)),
    `batch ${fill}: the bytes staged are the bytes handed over`);
  assert.strictEqual(written[at].buf.buffer, stage.buffer,
    `batch ${fill}: the socket gets the live stage view, not a copy`);
  return { stage, at };
}

// A paused peer holds every byte the server writes by reference. Once the server's
// final GOAWAY batch has gone out, no buffer it was handed may have changed; only then
// is the peer allowed to read and decide whether the wire made sense.
async function pausedPeer(options) {
  const [clientSide, serverSide] = duplexPair();
  const written = [];
  const origWrite = serverSide.write.bind(serverSide);
  serverSide.write = (buf, cb) => {
    written.push({ buf, snap: Buffer.from(buf) });
    return origWrite(buf, cb);
  };
  const client = h2lean.connect('http://example.com', { createConnection: () => clientSide });
  let clientErr = null;
  let reqErr = null;
  let answer = null;
  client.on('error', (e) => {
    clientErr = e;
  });
  clientSide.pause();
  const req = client.request({ ':path': '/ownership' });
  req.on('error', (e) => {
    reqErr = e;
  });
  req.on('response', (headers) => {
    answer = { status: headers[':status'], body: '' };
    req.on('data', (d) => {
      answer.body += d.toString();
    });
  });
  req.end();
  await new Promise((r) => setTimeout(r, 50));
  const session = h2lean.performServerHandshake(serverSide, options);
  session.on('error', () => {});
  session.on('stream', (stream) => {
    stream.respond({ ':status': 200 });
    stream.end('ok');
  });
  await new Promise((r) => setTimeout(r, 50));
  session.destroy();
  await new Promise((r) => setTimeout(r, 50));
  const mutated = written.filter((w) => !w.buf.equals(w.snap)).length;
  clientSide.resume();
  await new Promise((r) => setTimeout(r, 60));
  const rec = {
    writes: written.length, mutated, answer,
    err: clientErr && clientErr.message || reqErr && reqErr.message || null
  };
  client.destroy();
  session.destroy();
  return rec;
}

test('a paused generic peer gets intact bytes and a clean response', async () => {
  const rec = await pausedPeer({ reuseBuffers: true });
  assert.ok(rec.writes >= 2, 'the server wrote more than one batch');
  assert.strictEqual(rec.mutated, 0, 'no buffer was rewritten while the peer held it');
  assert.strictEqual(rec.err, null, 'the peer did not report a protocol error');
  assert.deepStrictEqual(rec.answer, { status: 200, body: 'ok' });
});

test('reuseBuffers:false keeps the same ownership on a paused peer', async () => {
  const rec = await pausedPeer({ reuseBuffers: false });
  assert.ok(rec.writes >= 2, 'the server wrote more than one batch');
  assert.strictEqual(rec.mutated, 0, 'the opt-out allocates every batch');
  assert.strictEqual(rec.err, null, 'the peer did not report a protocol error');
  assert.deepStrictEqual(rec.answer, { status: 200, body: 'ok' });
});

test('pooling is enabled only for net.Socket sessions', async () => {
  const on = await connected('net', {});
  const off = await connected('net', { reuseBuffers: false });
  const generic = await connected('generic', { reuseBuffers: true });
  assert.strictEqual(on.session._canPool, true, 'a real socket has an ownership boundary');
  assert.ok(Array.isArray(on.session._pool));
  assert.strictEqual(off.session._canPool, false, 'the opt-out has no pool');
  assert.strictEqual(off.session._pool, null);
  assert.strictEqual(generic.session._canPool, false,
    'a stream that may retain the buffer past its callback is not pooled');
  assert.ok(Array.isArray(generic.session._pool), 'only the pool gate changes');
});

test('a net.Socket reuses completed stages without rewriting a handed view', async () => {
  const { session, written } = await connected('net', {});
  const first = sendBatch(session, written, 0x11);
  assert.strictEqual(session._pool.length, 0, 'nothing is pooled before the callback');
  drain(written);
  assert.ok(session._pool.includes(first.stage), 'the completed stage was returned');
  const second = sendBatch(session, written, 0x22);
  assert.strictEqual(second.stage, first.stage, 'the next batch took that same buffer');
  assert.ok(written[first.at].snap.equals(ping(0x11)), 'the promised bytes are intact');
  drain(written);
});

test('a generic stream allocates every batch and never rewrites a handed view', async () => {
  const { session, written } = await connected('generic', { reuseBuffers: true });
  const first = sendBatch(session, written, 0x33);
  drain(written);
  assert.strictEqual(session._pool.length, 0, 'no stage was returned to the pool');
  const second = sendBatch(session, written, 0x44);
  assert.notStrictEqual(second.stage, first.stage, 'a fresh stage was allocated');
  assert.ok(written[first.at].snap.equals(ping(0x33)),
    'the earlier buffer stayed byte-identical after the callback and a later batch');
  drain(written);
});

test('the server pool is capped at MAX_STAGE_POOL buffers', async () => {
  const { session } = await connected('net', {});
  session._returning = Array.from({ length: 40 }, (_, i) => Buffer.alloc(16, i));
  session._onWritten();
  assert.strictEqual(session._pool.length, 32, 'the extra buffers are dropped, not retained');
});

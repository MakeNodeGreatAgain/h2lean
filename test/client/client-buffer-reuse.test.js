// Client-side staging-buffer pooling. White-box on purpose: the point is buffer identity
// and ownership, which a real loopback socket hides (it copies the bytes before the next
// tick). The stub keeps every write callback until the test releases it, so "in flight"
// and "completely written" are two observable states rather than a race.
//
// The server has the same pool (test/buffer-reuse.test.js); there is no server object on
// the client side to own one, so a caller that wants a pool across sessions supplies it
// as `stagingPool`, and `reuseBuffers: false` keeps the allocate-per-batch behaviour.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const { EventEmitter } = require('node:events');
const net = require('node:net');
const { Http2ClientSession } = require('../../lib/client/Http2ClientSession');
const f = require('../../lib/frames');

function stubSocket() {
  // A real net.Socket with its sink overridden: _canPool is true for it, and the
  // written view is the LIVE stage buffer, so a premature reuse shows up as changed
  // bytes. A plain EventEmitter would be treated as a generic stream, get no pool,
  // and turn the ownership assertions below into tautologies.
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

// Release every outstanding write callback, then any batch that queued up behind them.
function drain(written) {
  for (let guard = 0; guard < 30; guard++) {
    const pending = written.filter((w) => w.cb && !w.done);
    if (pending.length === 0) {
      return;
    }
    for (const w of pending) {
      w.done = true; w.cb();
    }
  }
  throw new Error('the outbound queue never drained');
}

// A connected session whose handshake write has already been acknowledged, so the
// socket is quiet and every later write belongs to a frame the test staged itself.
async function connected(options) {
  const { sock, written } = stubSocket();
  const sess = new Http2ClientSession(sock, options, 'http', 'localhost');
  sess.on('error', () => {});
  await new Promise((r) => setImmediate(r));
  drain(written);
  return { sock, sess, written };
}

function ping(fill) {
  const b = Buffer.allocUnsafe(f.HEADER_LEN + 8);
  f.writeHeader(b, 0, 8, f.PING, 0, 0);
  b.fill(fill, f.HEADER_LEN);
  return b;
}

// Stage one PING batch and hand it to the socket. `stage` is the whole buffer (the write
// gets a subarray view of it), so its identity can be followed into the pool and back.
function sendBatch(sess, written, fill) {
  sess._inBatch = true; // no microtask write: _flush below is the only handover
  sess._frame(f.PING, 0, 0, Buffer.alloc(8, fill), true);
  const stage = sess._stage;
  sess._flush();
  const at = written.length - 1;
  assert.ok(written[at].buf.equals(ping(fill)),
    `batch ${fill}: the bytes staged are the bytes handed over`);
  assert.strictEqual(written[at].buf.buffer, stage.buffer,
    `batch ${fill}: a real socket gets the stage view, not a copy`);
  assert.ok(written[at].snap.equals(ping(fill)),
    `batch ${fill}: the snapshot taken at handover is intact`);
  return { stage, at };
}

test('reuseBuffers defaults on and a supplied stagingPool is shared', async () => {
  const pool = [];
  const { sess } = await connected({ stagingPool: pool });
  assert.strictEqual(sess._reuseBuffers, true);
  assert.strictEqual(sess._pool, pool);
  const plain = await connected({});
  assert.strictEqual(plain.sess._reuseBuffers, true);
  assert.ok(Array.isArray(plain.sess._pool), 'the default is a per-session pool');
});

test('a completed stage goes back into the pool and is reused by the next batch',
  async () => {
    const pool = [];
    const { sess, written } = await connected({ stagingPool: pool });
    const first = sendBatch(sess, written, 0x11);
    assert.strictEqual(pool.length, 0, 'nothing is pooled before the write callback');
    drain(written);
    assert.ok(pool.includes(first.stage), 'the completed stage was returned');

    const second = sendBatch(sess, written, 0x22);
    assert.strictEqual(second.stage, first.stage, 'the next batch took that same buffer');
    drain(written);
    assert.ok(pool.includes(first.stage), 'the second batch returned it too');
  });

test('bytes stay intact across batches that reuse the same buffer', async () => {
  const pool = [];
  const { sess, written } = await connected({ stagingPool: pool });
  const fills = [0x11, 0x22, 0x33, 0x44, 0x55];
  const stages = [];
  for (const fill of fills) {
    const { stage, at } = sendBatch(sess, written, fill);
    stages.push(stage);
    // Re-check the snapshot AFTER the callback: a pool that handed the buffer back too
    // early would let a later batch rewrite the bytes the socket was promised.
    assert.ok(written[at].snap.equals(ping(fill)),
      `batch ${fill}: the promised bytes changed before the callback`);
    drain(written);
  }
  assert.ok(stages.slice(1).every((s) => s === stages[0]),
    'every batch reused the one pooled buffer');
  assert.strictEqual(pool.length, 1);
});

test('no buffer is reused while its write callback is still owed', async () => {
  const pool = [];
  const { sess, written } = await connected({ stagingPool: pool });
  const first = sendBatch(sess, written, 0x11);
  assert.strictEqual(pool.length, 0, 'the in-flight buffer is not in the pool');
  sess._inBatch = true;
  sess._frame(f.PING, 0, 0, Buffer.alloc(8, 0x22), true);
  assert.notStrictEqual(sess._stage, first.stage,
    'a second stage cannot take a buffer the socket still owns');
  sess._flush(); // _writing is true, so this only queues the second batch
  assert.strictEqual(pool.length, 0, 'still not pooled before the callback');
  drain(written); // callback releases the first, then the second batch goes out
  assert.ok(pool.includes(first.stage), 'the first buffer returns only after its callback');
});

test('reuseBuffers:false keeps _pool null and never reuses a buffer', async () => {
  const pool = [];
  const { sess, written } = await connected({ reuseBuffers: false, stagingPool: pool });
  assert.strictEqual(sess._reuseBuffers, false);
  assert.strictEqual(sess._pool, null);
  const first = sendBatch(sess, written, 0x33);
  drain(written);
  assert.strictEqual(pool.length, 0, 'the opt-out never touches a supplied pool');
  const second = sendBatch(sess, written, 0x44);
  assert.notStrictEqual(second.stage, first.stage, 'each batch allocates afresh');
  drain(written);
});

test('destroy hands buffers to the socket without pooling them', async () => {
  const pool = [];
  const { sess, written } = await connected({ stagingPool: pool });
  sess._inBatch = true;
  sess._frame(f.PING, 0, 0, Buffer.alloc(8, 0x66), true);
  const staged = sess._stage;
  const before = pool.slice(); // after the pop that supplied `staged`
  const writesBefore = written.length;
  sess.destroy();
  assert.ok(written.length > writesBefore, 'the staged batch went to the socket');
  assert.strictEqual(sess._pending.length, 0, 'the dying session retains no pending buffer');
  assert.strictEqual(sess._returning, null, 'the dying session retains no in-flight list');
  assert.deepStrictEqual(pool, before, 'no buffer was pooled on the terminal path');
  assert.ok(!pool.includes(staged), 'the handed-over buffer was not returned');
});

test('a generic stream keeps the allocate-per-batch path', async () => {
  const sock = new EventEmitter();
  sock.writable = true;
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
  const sess = new Http2ClientSession(sock, { reuseBuffers: true }, 'http', 'localhost');
  sess.on('error', () => {});
  await new Promise((r) => setImmediate(r));
  drain(written);
  assert.strictEqual(sess._canPool, false,
    'a stream that may retain the buffer past its callback is not pooled');
  const first = sendBatch(sess, written, 0x77);
  drain(written);
  const second = sendBatch(sess, written, 0x88);
  assert.notStrictEqual(second.stage, first.stage, 'no stage is reused');
  drain(written);
});

test('the pool is capped at MAX_STAGE_POOL buffers', async () => {
  const pool = [];
  const { sess } = await connected({ stagingPool: pool });
  sess._returning = Array.from({ length: 40 }, (_, i) => Buffer.alloc(16, i));
  sess._onWritten();
  assert.strictEqual(pool.length, 32, 'the extra buffers are dropped, not retained');
});

// The client's receive-credit pass, driven through a stub socket so the rules the
// credit path has to hold at once can be pinned without a scheduler in the loop:
//
//   1. connection credit returns when DATA reaches the readable; stream credit returns
//      ONLY when the application consumes. The default cadence is node v26.15.0's:
//      a crossing of half the window releases min(accrued, ceil(window/2)) on a batched
//      pass (32768 then 32767 at 65535) and the consumed-so-far amount on each single
//      consumption. `creditUpdateThreshold` substitutes an absolute step clamped to each
//      window's live size. Credit below a step is CARRIED, not forgotten;
//   2. the updates due from one pass leave as ONE write, in wire order, correctly framed
//      (RFC 9113 6.9: the increment is what the window gained, and a malformed control
//      frame is a connection error the peer reports for the whole session);
//   3. a WINDOW_UPDATE never overtakes a frame that is still QUEUED, and a frame that is
//      merely in flight is already ahead of it on the wire.
//
// The two steps are independent: the stream step scales with our advertised
// initialWindowSize (our SETTINGS precede any request on the wire), while the connection
// step stays half of the connection window the state getter reports. Raising settings
// alone must not raise the connection step or the getter.
//
// Plus the ownership rule of AGENTS.md 5: a chunk handed to the socket belongs to the
// socket, and here every handed-out chunk is snapshotted and re-checked at the end, so
// the buffer the credit pass coalesces into cannot be rewritten under an outstanding
// write. A real socket would make that invisible (loopback takes the bytes immediately);
// the stub makes it observable and deterministic -- and the two passes are deliberately
// given DIFFERENT increments, so an implementation that handed over a view of the shared
// buffer would show the first write's octets changing under it.
//
// Not a differential: node's client releases credit inside nghttp2's C, so there is no
// JS surface to compare against here. The increments pin node's cadence
// (tools/probe-flow-cadence.js, tools/probe-flow-client-shapes.js) and the opt-in
// threshold shape; the live transcript is covered by the flow-control differential tests.
//
// Every DATA payload here is <= 16 384 because that is the SETTINGS_MAX_FRAME_SIZE the
// client advertises, and _allowFrame() refuses anything longer -- as well it should: a
// probe that got that far measured GOAWAY(FRAME_SIZE_ERROR) instead of credit.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const { EventEmitter } = require('node:events');
const { Http2ClientSession } = require('../../lib/client/Http2ClientSession');
const f = require('../../lib/frames');

const MAX_FRAME = 16384; // what we advertise, so what the peer may send

function frame(type, flags, sid, payload) {
  const len = payload ? payload.length : 0;
  const buf = Buffer.allocUnsafe(f.HEADER_LEN + len);
  f.writeHeader(buf, 0, len, type, flags, sid);
  if (len) {
    payload.copy(buf, f.HEADER_LEN);
  }
  return buf;
}

// One socket read carrying DATA frames of the given sizes on `sid`. Each size stays under
// MAX_FRAME; the point of batching them into one chunk is that one read is one arrival
// period, whatever number of frames it happened to contain.
function data(sid, sizes, fill) {
  const out = [];
  for (const n of sizes) {
    assert.ok(n <= MAX_FRAME, `a ${n}-octet DATA frame is over the advertised frame size`);
    out.push(frame(f.DATA, 0, sid, Buffer.alloc(n, fill)));
  }
  return Buffer.concat(out);
}

// A socket that records what it was given and holds the write callback until the test
// asks for it: not running the callback is what keeps `_writing` true, i.e. exactly the
// state a client is in while a batch is still on its way to the peer.
function stubSocket() {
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
  sock.ref = () => sock;
  sock.unref = () => sock;
  return { sock, written };
}

// Let every outstanding write complete, which drains what the queue held behind it and
// can hand over a new batch; iterate until the socket has nothing pending.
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

// Every frame the socket was ever given, in wire order.
function transcript(written) {
  const out = [];
  const all = Buffer.concat(written.map((w) => w.buf));
  let i = 0;
  if (all.subarray(0, 24).toString('latin1').startsWith('PRI * HTTP/2.0')) {
    i = 24;
  }
  while (i + f.HEADER_LEN <= all.length) {
    f.readHeader(all, i);
    const at = i + f.HEADER_LEN;
    const entry = { type: f.FH_TYPE, flags: f.FH_FLAGS, sid: f.FH_SID, len: f.FH_LEN };
    if (entry.type === f.WINDOW_UPDATE) {
      entry.inc = all.readUInt32BE(at);
    }
    out.push(entry);
    i = at + f.FH_LEN;
  }
  return out;
}

const updates = (list) => list.filter((e) => e.type === f.WINDOW_UPDATE)
  .map((e) => `${e.sid}/${e.inc}`);

// The whole transcript as `NAME/sid`, for the assertions that are about ORDER rather
// than about credit.
const NAMES = { [f.DATA]: 'DATA', [f.HEADERS]: 'HEADERS', [f.PRIORITY]: 'PRIORITY',
  [f.RST_STREAM]: 'RST', [f.SETTINGS]: 'SETTINGS', [f.PUSH_PROMISE]: 'PUSH',
  [f.PING]: 'PING', [f.GOAWAY]: 'GOAWAY', [f.WINDOW_UPDATE]: 'WU',
  [f.CONTINUATION]: 'CONT' };
const wire = (list) => list.map((e) => `${NAMES[e.type] || e.type}/${e.sid}`).join(' ');

// One client session on the stub, past the handshake and with one request open: the peer
// has advertised nothing and its SETTINGS have been applied, which is what lets the request
// out of the concurrency gate in _enqueue(). With no options both sides run the 65 535
// default, which is what every real arm here does too; opts can raise our advertised
// stream window. Everything the handshake produced is already on the wire and
// acknowledged, so the session starts from a quiet socket. `reading` attaches the
// application's 'data' listener (consumption-driving credit); leave it off to park DATA.
async function connected(opts = {}, reading = false) {
  const { sock, written } = stubSocket();
  const sess = new Http2ClientSession(sock, opts, 'http', 'localhost');
  sock.emit('data', frame(f.SETTINGS, 0, 0, null));
  const stream = sess.request({ ':method': 'GET', ':path': '/' });
  await new Promise((r) => setImmediate(r));
  drain(written);
  assert.strictEqual(sess._writing, false, 'the handshake should be fully written by now');
  assert.strictEqual(sess._outLen, 0, 'the handshake should have left the queue by now');
  assert.deepStrictEqual(updates(transcript(written)), [], 'handshake must not emit credit');
  if (reading) {
    stream.on('data', () => {});
  }
  return { sock, sess, stream, written };
}

test('unread DATA earns connection credit only; stream credit waits for consumption',
  async () => {
    const { sock, sess, stream, written } = await connected();
    const before = written.length;

    // Three 16 000-octet frames park in the readable: the connection's share crosses its
    // 32 767 half-window step on arrival, while the stream window shrinks with the debit
    // and returns NO credit (node shape b/e: peer stalls at the stream window).
    sock.emit('data', data(1, [16000, 16000], 0x61));
    assert.deepStrictEqual(updates(transcript(written)), []);
    assert.strictEqual(stream._recvUsed, 32000, 'the unread window debit accumulates');
    assert.strictEqual(stream._unannounced, 0, 'unread bytes are not owed as stream credit');
    assert.strictEqual(sess._debt.length, 0, 'no stream entered the credit list');

    sock.emit('data', data(1, [16000], 0x62));
    assert.deepStrictEqual(updates(transcript(written)), ['0/32768'],
      'connection credit returns on arrival, before any read, in a half-window step');
    assert.strictEqual(sess._connRecvUsed, 15232, 'the excess over the step is carried');
    assert.strictEqual(stream._recvUsed, 48000, 'the window is still debited');
    assert.strictEqual(written.length, before + 1, 'one connection update = one write');

    // Now the application takes all 48 000 bytes: stream credit crosses its own step
    // and releases the whole consumed-so-far amount (node's per-consumption rule).
    stream._onBytesConsumed(48000);
    assert.deepStrictEqual(updates(transcript(written)), ['0/32768', '1/48000']);
    assert.strictEqual(stream._recvUsed, 0, 'consumption restores the window debit');
    assert.strictEqual(stream._unannounced, 0, 'released credit must not be paid twice');
    assert.strictEqual(sess._debt.length, 0, 'a released stream leaves the debt list');

    // Sub-step consumption is carried in _unannounced, not forgotten; the carried
    // connection share crosses again on the next arrival.
    const before2 = written.length;
    sock.emit('data', data(1, [16000, 16000], 0x63));
    stream._onBytesConsumed(32000);
    assert.deepStrictEqual(updates(transcript(written)).slice(-1), ['0/32768'],
      'the carried connection credit crosses half the window again');
    assert.strictEqual(written.length, before2 + 1, 'one connection update = one write');
    assert.strictEqual(stream._unannounced, 32000, 'the owed credit must accumulate');
    assert.strictEqual(sess._debt.length, 1, 'the stream must stay in the credit list');

    // 17 000 more settles 49 000: a different increment from the first release on purpose.
    sock.emit('data', data(1, [16000, 1000], 0x64));
    stream._onBytesConsumed(17000);
    assert.deepStrictEqual(updates(transcript(written)).slice(-2), ['0/32768', '1/49000']);
    assert.strictEqual(stream._unannounced, 0, 'the carried credit was released once');
    assert.strictEqual(sess._debt.length, 0);

    // nothing the socket was given was rewritten after it was handed over
    for (const w of written) {
      assert.deepStrictEqual(Buffer.from(w.buf), w.snap, 'an issued chunk changed under the socket');
    }
    sess.destroy();
  });

test('a WINDOW_UPDATE does not overtake a queued HEADERS, and does not wait for one',
  async () => {
    const { sock, sess, written } = await connected({}, true);
    const pending = () => written.filter((w) => w.cb && !w.done).length;

    // A second request, so that a HEADERS is in flight when the credit comes due. Nothing
    // is QUEUED behind it: that is the state in which the credit pass may hand its bytes
    // to the socket directly, and they still go out behind the HEADERS.
    sess.request({ ':method': 'GET', ':path': '/two' });
    await new Promise((r) => setImmediate(r));
    assert.ok(pending() > 0, 'the second request should be an outstanding write');
    const list0 = transcript(written);
    const headersAt = list0.findIndex((e) => e.type === f.HEADERS && e.sid === 3);
    assert.ok(headersAt >= 0, 'the second HEADERS is missing from the transcript');
    const before = written.length;

    // credit for stream 1 while that write is still in flight
    sock.emit('data', data(1, [16000, 16000, 16000], 0x61));
    assert.strictEqual(written.length, before + 1,
      'the whole read batch of credit leaves as one write behind the in-flight HEADERS');

    // a second release, still with the first write unacknowledged and different
    // increments: the buffer the pass coalesces into is reused, so an issued VIEW would
    // now read different octets where the socket was given the first ones
    sock.emit('data', data(1, [16000, 16000], 0x62));
    sock.emit('data', data(1, [16000, 1000], 0x63));

    const list = transcript(written);
    assert.ok(list.every((e, i) => e.type !== f.WINDOW_UPDATE || i > headersAt),
      'a WINDOW_UPDATE went out ahead of the HEADERS that opened its own stream');
    assert.deepStrictEqual(updates(list),
      ['1/48000', '0/32768', '0/32768', '1/48000']);
    for (const w of written) {
      assert.deepStrictEqual(Buffer.from(w.buf), w.snap, 'an issued chunk changed under the socket');
    }
    drain(written);
    sess.destroy();
  });

// The other half of rule 3, and the reason the direct write is conditional at all. Here
// the handshake write is deliberately left unacknowledged, so the SETTINGS ACK and the
// request's HEADERS are still QUEUED (`_outLen > 0`) when credit comes due: writing the
// update straight to the socket would put it on the wire ahead of the HEADERS that opens
// the stream it names, and the peer reads a WINDOW_UPDATE for a stream it has not seen --
// an error of its own making, reported for the whole connection.
test('credit that comes due while frames are queued goes behind them', async () => {
  const { sock, written } = stubSocket();
  const sess = new Http2ClientSession(sock, {}, 'http', 'localhost');
  sock.emit('data', frame(f.SETTINGS, 0, 0, null));
  const stream = sess.request({ ':method': 'GET', ':path': '/' });
  await new Promise((r) => setImmediate(r));
  stream.on('data', () => {});
  // one write on the wire (preface + SETTINGS), everything else held behind it
  assert.strictEqual(written.length, 1, 'the handshake write must still be outstanding');
  assert.ok(sess._outLen > 0, 'the SETTINGS ACK and the HEADERS must still be queued');
  const queued = sess._outLen;

  sock.emit('data', data(1, [16000, 16000, 16000], 0x61));
  assert.strictEqual(written.length, 1,
    'an update overtaking the queue reaches the peer before the HEADERS it names');
  assert.strictEqual(sess._outLen, queued + 26, 'both updates must have joined the queue');

  drain(written);
  const list = transcript(written);
  assert.strictEqual(wire(list),
    'SETTINGS/0 SETTINGS/0 HEADERS/1 WU/1 WU/0', // ours, then the ACK of the peer's
    'the queued frames must still leave first, both updates behind the HEADERS');
  assert.deepStrictEqual(updates(list), ['1/48000', '0/32768']);
  for (const w of written) {
    assert.deepStrictEqual(Buffer.from(w.buf), w.snap, 'an issued chunk changed under the socket');
  }
  sess.destroy();
});

test('a large stream window scales only the stream step, not the connection step',
  async () => {
    const { sock, sess, stream, written } = await connected({
      settings: { initialWindowSize: 1048576 }
    }, true);
    assert.strictEqual(sess.state.effectiveLocalWindowSize, 65535,
      'node reports the connection window, not the stream window');

    // 262144 octets in 16 KiB frames, eight reads of 32768. The stream step is half
    // of 1048576, so none of that credit is due; the connection step is half of 65535,
    // so one such read already crosses the 32767 threshold and releases 32768.
    sock.emit('data', data(1, [16384, 16384], 0x61));
    assert.deepStrictEqual(updates(transcript(written)), ['0/32768'],
      'the stream update must not appear, and the connection step must stay at 32767');
    for (let i = 1; i < 8; i++) {
      sock.emit('data', data(1, [16384, 16384], 0x62));
    }
    const due = updates(transcript(written));
    assert.strictEqual(due.length, 8,
      `expected one connection release per read, got ${due.length}: ${due}`);
    assert.ok(due.every((u) => u === '0/32768'),
      `a stream update or a wrong connection increment appeared: ${due}`);
    assert.strictEqual(stream._unannounced, 262144,
      'with a 1 MiB stream window none of the consumed stream credit is released');
    assert.strictEqual(sess._debt.length, 1, 'the stream must stay owed its credit');
    assert.strictEqual(sess._connRecvWin, 65535,
      'a release restores the availability, it does not grow the window size');
    assert.strictEqual(sess.state.localWindowSize, 65535,
      'node reports the availability, which returns to the window size after a release');
    sess.destroy();
  });

// The connection window's size does not follow the advertised stream window in either
// direction: SETTINGS_INITIAL_WINDOW_SIZE raises stream windows only (RFC 9113 6.9.2),
// so a window BELOW the default must not shrink the connection the peer actually runs
// with. The release threshold stays at half of 65535, and credit below it is carried to
// a later pass instead of leaving as a small update every batch.
test('a stream window below the default does not shrink the connection step', async () => {
  const { sock, sess, stream, written } = await connected({
    settings: { initialWindowSize: 1024 }
  }, true);
  sock.emit('data', data(1, [16000], 0x61));
  assert.deepStrictEqual(updates(transcript(written)), ['1/16000'],
    'the stream step follows the 1024 window; 16000 octets are below the 32767 '
    + 'connection threshold and stay owed');
  sock.emit('data', data(1, [16384, 384], 0x61));
  assert.deepStrictEqual(updates(transcript(written)),
    ['1/16000', '1/16384', '0/32768'],
    'the stream step follows each consumption, and the carried connection credit '
    + 'leaves when it crosses half the connection window');
  assert.strictEqual(stream._unannounced, 384,
    'the sub-step remainder is carried to the next consumption');
  assert.strictEqual(sess._connRecvWin, 65535,
    'the connection window keeps the default size the peer actually runs with');
  assert.strictEqual(sess.state.localWindowSize, 65535,
    'the availability returned to the window size, it did not grow past it');
  sess.destroy();
});

// setLocalWindowSize is the same connection window: a raise grants the difference
// between the requested size and the AVAILABLE window (size - used), not size - window.
// The grant raises the availability to exactly the requested size, so the tracked size
// becomes size + used and both the getter and the release guard read the new size.
test('setLocalWindowSize grants the delta against availability, not the window size',
  async () => {
    const { sock, sess, written } = await connected();
    sock.emit('data', data(1, [16000], 0x61));
    assert.strictEqual(sess._connRecvUsed, 16000, '16000 octets are consumed but not due');
    assert.strictEqual(sess.state.localWindowSize, 49535, 'the availability fell by 16000');

    sess.setLocalWindowSize(2 ** 20);
    await new Promise((r) => setImmediate(r));
    assert.deepStrictEqual(updates(transcript(written)), ['0/999041'],
      'node grants 1048576 - (65535 - 16000), the whole availability increase');
    assert.strictEqual(sess._connRecvWin, 2 ** 20 + 16000,
      'the size grows by the grant so availability stays size - used');
    assert.strictEqual(sess.state.localWindowSize, 2 ** 20,
      'the getter reports the new availability, exactly the requested size');
    assert.strictEqual(sess.state.effectiveLocalWindowSize, 2 ** 20);
    sess.destroy();
  });

test('setLocalWindowSize decrease grants nothing and leaves the live window alone',
  async () => {
    const { sess, written } = await connected();
    const before = written.length;
    sess.setLocalWindowSize(20);
    await new Promise((r) => setImmediate(r));
    assert.strictEqual(written.length, before, 'nghttp2 never reclaims connection credit');
    assert.strictEqual(sess.state.effectiveLocalWindowSize, 20);
    assert.strictEqual(sess.state.localWindowSize, 65535, 'the live window cannot shrink');
    assert.strictEqual(sess._connRecvWin, 65535);
    sess.destroy();
  });

// A peer may send DATA for a stream that is already gone (completed, reset, or never
// opened). RFC 7540 6.9: the connection window must still be debited even though there
// is no stream to hand the octets to. Measured on node v26.15.0: 70 000 octets of late
// DATA on a completed request stream draw two WINDOW_UPDATE(0, +32768) and no GOAWAY.
// Dropping the bytes without debiting lets a peer drain the connection window against
// dead ids and leave every live stream waiting for credit that never comes.
test('late DATA on a completed stream credits the connection window only', async () => {
  const { sock, sess, stream, written } = await connected();
  stream.resume();
  sock.emit('data', frame(f.HEADERS, f.F_END_HEADERS | f.F_END_STREAM, 1, Buffer.from([0x88])));
  await new Promise((r) => setImmediate(r));
  await new Promise((r) => setImmediate(r));
  assert.strictEqual(sess._streams.has(1), false,
    'the stream must be retired before the late octets arrive');
  assert.deepStrictEqual(updates(transcript(written)), [], 'the response carries no credit');
  // Two 32768-octet reads, the cadence node's half-window release uses on the wire.
  sock.emit('data', data(1, [16384, 16384], 0x61));
  assert.deepStrictEqual(updates(transcript(written)), ['0/32768']);
  sock.emit('data', data(1, [16384, 16384], 0x62));
  assert.deepStrictEqual(updates(transcript(written)), ['0/32768', '0/32768'],
    'both updates name the connection, never the dead stream');
  // The sub-step remainder is carried, as it is for live DATA; the peer still has credit.
  sock.emit('data', data(1, [4464], 0x63));
  assert.deepStrictEqual(updates(transcript(written)), ['0/32768', '0/32768']);
  assert.strictEqual(sess._connRecvUsed, 4464, 'the remainder is owed, not lost');
  assert.strictEqual(sess.state.localWindowSize, 65535 - 4464,
    'the peer keeps a positive connection window after the late frames');
  assert.strictEqual(sess._debt.length, 0, 'no dead stream entered the stream-credit list');
  assert.strictEqual(sess._open, true, 'late DATA on a dead id is not a connection error');
  sess.destroy();
});

// creditUpdateThreshold is a fraction of each LIVE window. The default 0.5 reproduces
// node's half-window pairs (pinned above); 1 announces the whole consumed/unannounced
// window at a crossing, and 0.75 emits at three quarters of the window with the rest carried.
test('creditUpdateThreshold: 1 produces full-window updates on both levels', async () => {
  const { sock, sess, stream, written } = await connected({ creditUpdateThreshold: 1 }, true);
  assert.strictEqual(sess._creditMult, 1);
  assert.strictEqual(sess._connCreditThreshold, 65535);
  assert.strictEqual(sess._streamCreditThreshold, 65535);
  // One full window (65535) in one read: no crossing until the last octet, then one
  // full-window update on each level (stream credit released on consumption).
  sock.emit('data', data(1, [16384, 16384, 16384, 16383], 0x61));
  assert.deepStrictEqual(updates(transcript(written)), ['1/65535', '0/65535']);
  assert.strictEqual(stream._unannounced, 0);
  assert.strictEqual(sess._connRecvUsed, 0);
  sess.destroy();
});

test('creditUpdateThreshold: 0.75 emits at three quarters of the live window', async () => {
  const { sock, sess, stream, written } = await connected({ creditUpdateThreshold: 0.75 }, true);
  assert.strictEqual(sess._connCreditThreshold, 49151);
  assert.strictEqual(sess._connCreditCap, 49152);
  assert.strictEqual(sess._streamCreditThreshold, 49151);
  assert.strictEqual(sess._streamCreditCap, 49152);
  // 49152 = ceil(65535 * 0.75): both levels cross with a 49152-octet update; the
  // remaining 16383 octets are below the threshold and carry to the next batch.
  sock.emit('data', data(1, [16384, 16384, 16384], 0x61));
  assert.deepStrictEqual(updates(transcript(written)), ['1/49152', '0/49152']);
  assert.strictEqual(stream._unannounced, 0);
  assert.strictEqual(sess._connRecvUsed, 0);
  sock.emit('data', data(1, [16384], 0x62));
  assert.deepStrictEqual(updates(transcript(written)), ['1/49152', '0/49152']);
  assert.strictEqual(stream._unannounced, 16384);
  assert.strictEqual(sess._connRecvUsed, 16384);
  sess.destroy();
});

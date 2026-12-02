// What session.ping(payload, callback) accepts, what it puts on the wire, what it hands back
// and what it owes the callback, measured against a live node:http2 pair in this same run.
//
// ping() is one method on node's Http2Session (internal/http2/core.js), inherited by both
// halves, so the client session and the server session of one stack have to agree with each
// other and with node. The verdicts below came out identical on the two node halves, which is
// what makes the matrix worth pinning twice rather than once.
//
// The prologue, in node's order: destroyed -> ERR_HTTP2_INVALID_SESSION; a function in the
// payload slot is the callback; then `if (payload)` -- so a *falsy* payload skips validation
// entirely (0, -0, NaN, '', null, false all send a PING) -- and the type test is validateBuffer's
// isArrayBufferView, which refuses a string, a bare ArrayBuffer, an Array and a plain object even
// though Buffer.from() would have turned three of them into octets. An accepted view must be
// exactly 8 octets by *byteLength*, so a 4-element Uint16Array passes and a 7-byte DataView does
// not. Then validateFunction on the callback, unconditionally: unlike settings(), where node
// guards the same check with `if (callback)`, ping(buf8) throws when the callback is missing.
//
// Why the length check matters beyond parity: taking Math.min(len, 8) octets into an 8-octet body
// leaves the tail whatever that pool memory last held, i.e. octets from somebody else's frames.
// A raw peer read 'ABCDEFGH' followed by six uninitialised octets for the input 'AB'; that is the
// bug this file's 'buffer6' case pins as a throw rather than as a short payload.
//
// The rest of the contract, each half measured on both node halves:
//   * the return value is nghttp2's submit result, a boolean true (not the session, not the octets)
//   * the 'ping' event fires for a PING *without* the ACK flag only, with one argument, the
//     payload Buffer -- on the client too, not just on the server
//   * a PING|ACK that answers one this side sent resolves the callback as (null, duration, pong),
//     duration a millisecond number and pong the echoed Buffer, and emits no event
//   * destroy() with a ping outstanding calls the callback with ERR_HTTP2_PING_CANCEL, deferred:
//     measured unfired both synchronously and on process.nextTick, fired by setImmediate
//   * a pong settles the OLDEST outstanding ping, not the one whose octets match (the fourth test
//     below discriminates the two designs, and node's answer is the queue)
//
// One case is deliberately not pinned: the octets of a ping the caller did not name. node lets
// its C++ layer choose them and h2lean sends zeros, and the chosen values were observed to cost
// two of six same-tick calls a frame on the wire -- a property of that generator, not of any
// contract an application can hold, so the event lists here compare only the payloads the caller
// wrote out.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const net = require('node:net');
const nodeHttp2 = require('node:http2');
const h2lean = require('../index');
const f = require('../lib/frames');
const { closeServer } = require('./diff-harness');

const NOCB = Symbol('no callback');
const buf = (s) => Buffer.from(s, 'latin1');
// an 8-octet view that does not start at octet 0 of its store, to catch a sender that copies from
// the backing store instead of from the view
const store = new ArrayBuffer(24);
new Uint8Array(store, 8, 8).set([1, 2, 3, 4, 5, 6, 7, 8]);

const CASES = [
  ['nothing', undefined, NOCB],
  ['cb-only', () => {}, NOCB],
  ['buffer8-no-cb', buf('ABCDEFGH'), NOCB],
  ['buffer8', buf('ABCDEFGH'), 'cb'],
  ['buffer6', buf('ABCDEF'), 'cb'],
  ['buffer9', buf('ABCDEFGHI'), 'cb'],
  ['buffer32', Buffer.alloc(32, 7), 'cb'],
  ['buffer0', Buffer.alloc(0), 'cb'],
  ['uint8-8', new Uint8Array(8), 'cb'],
  ['uint8-8-offset', new Uint8Array(store, 8, 8), 'cb'],
  ['uint8-6', new Uint8Array(6), 'cb'],
  ['uint16-4', new Uint16Array(4), 'cb'],
  ['dataView-8', new DataView(store, 8, 8), 'cb'],
  ['dataView-7', new DataView(store, 8, 7), 'cb'],
  ['arrayBuffer-8', new ArrayBuffer(8), 'cb'],
  ['string8', 'ABCDEFGH', 'cb'],
  ['object', { a: 1 }, 'cb'],
  ['array', [1, 2, 3, 4, 5, 6, 7, 8], 'cb'],
  ['zero', 0, 'cb'],
  ['negZero', -0, 'cb'],
  ['nan', NaN, 'cb'],
  ['emptyString', '', 'cb'],
  ['null', null, 'cb'],
  ['false', false, 'cb'],
  ['bigint', 1n, 'cb'],
  ['symbol', Symbol('sym'), 'cb'],
  ['callback-number', buf('ABCDEFGH'), 42],
  ['callback-object', buf('ABCDEFGH'), {}],
  ['callback-string', buf('ABCDEFGH'), 'nope'],
  ['callback-null', buf('ABCDEFGH'), null]
];

// The events whose octets the caller wrote out: 'ABCDEFGH' once per direction, and the two
// 8-octet views over the same 24-byte store, which both read 0102030405060708. Distinct from any
// value h2lean's own unnamed pings can produce, so the two arms can be compared literally.
const named = (list) => list
  .filter((l) => / (4142434445464748|0102030405060708) /.test(l)).sort();

function verdict(f2) {
  try {
    const r = f2();
    return `ok returns ${typeof r}`;
  } catch (e) {
    return `${e.constructor.name} ${e.code} ${e.message}`;
  }
}

// Every case against both session halves of one implementation, over a real connection, so an
// accepted payload goes out and the peer's 'ping' event can be recorded.
async function matrix(impl) {
  const got = [];
  const srv = impl.createServer();
  srv.on('error', () => {});
  let serverSession = null;
  srv.on('session', (session) => {
    if (serverSession === null) {
      serverSession = session;
      session.on('error', () => {});
      session.on('ping', (payload, ...rest) => {
        got.push(`srv-side ${payload.toString('hex')} extra=${rest.length}`);
      });
    }
  });
  srv.on('request', (req, res) => {
    res.writeHead(200);
    res.end();
  });
  const port = await new Promise((resolve, reject) => {
    srv.listen(0, '127.0.0.1', () => resolve(srv.address().port));
    srv.once('error', reject);
  });
  const cli = impl.connect(`http://127.0.0.1:${port}`);
  cli.on('error', () => {});
  cli.on('ping', (payload, ...rest) => {
    got.push(`cli-side ${payload.toString('hex')} extra=${rest.length}`);
  });
  await new Promise((resolve) => cli.on('connect', resolve));
  await new Promise((resolve) => setTimeout(resolve, 100));
  const lines = [];
  try {
    for (const [label, payload, cb] of CASES) {
      const callback = cb === NOCB ? undefined : cb === 'cb' ? () => {} : cb;
      lines.push(`SRV ${label} ${verdict(() => serverSession.ping(payload, callback))}`);
      lines.push(`CLI ${label} ${verdict(() => cli.ping(payload, callback))}`);
    }
    await new Promise((resolve) => setTimeout(resolve, 300));
  } finally {
    cli.destroy();
    serverSession.destroy();
    await closeServer(srv);
  }
  return { lines, got };
}

test('ping() refuses and accepts exactly what node refuses and accepts, on both halves',
  async () => {
    const node = await matrix(nodeHttp2);
    const ours = await matrix(h2lean);
    assert.strictEqual(node.lines.length, CASES.length * 2);
    for (let i = 0; i < node.lines.length; i++) {
      assert.strictEqual(ours.lines[i], node.lines[i],
        `case ${node.lines[i].split(' ')[1]}\n  node: ${node.lines[i]}\n  ours: ${ours.lines[i]}`);
    }
    // Every accepted call sends a frame, and every frame the peer can name arrives: the
    // comparison below covers the calls whose octets the caller wrote. What it cannot cover is
    // the falsy-payload cases, whose octets are the implementation's own -- node generates them
    // in the C++ layer, h2lean sends zeros -- and node's generated values were observed to cost
    // two of six calls a frame on the wire in one batch, which is a property of its generator
    // and not of any contract an application can hold.
  });

test("the 'ping' event carries the payload alone, and a PING|ACK is not an event", async () => {
  const node = await matrix(nodeHttp2);
  const ours = await matrix(h2lean);
  for (const line of [...node.got, ...ours.got]) {
    assert.ok(line.endsWith('extra=0'), `'ping' was emitted with more than a payload: ${line}`);
  }
  // Three named calls per direction, and each of them is answered by a PING|ACK going back and
  // forth: if an ACK counted as a ping the way a naive reader assumes, the same payload would
  // show up twice per call.
  assert.deepStrictEqual(named(node.got), named(ours.got));
  assert.strictEqual(named(node.got).length, 6, 'a ping event appeared or vanished between arms');
});

test('an accepted payload goes on the wire as the eight octets of the view, not of its store',
  async () => {
    const node = await matrix(nodeHttp2);
    const ours = await matrix(h2lean);
    // the cases whose octets the caller wrote out, so the two stacks must agree on them exactly:
    // 'ABCDEFGH' once per direction, and the two 8-octet views over the 24-byte store -- which
    // start at octet 8, so a sender that read the store instead of the view would say zeros
    assert.deepStrictEqual(named(ours.got), named(node.got));
    assert.strictEqual(named(node.got).length, 6, 'the reference arm skipped a named payload');
    assert.ok(node.got.some((l) => l.includes(' 0102030405060708 ')),
      'the reference arm did not exercise an offset view');
    // and no frame ever carried a short payload: an event that got here is 8 octets long
    for (const line of [...node.got, ...ours.got]) {
      assert.strictEqual(line.split(' ')[1].length, 16, `a payload of the wrong length: ${line}`);
    }
  });

// The callback contract, over a live exchange rather than a throw: (null, ms, pong) for the
// answer, and ERR_HTTP2_PING_CANCEL for a ping the peer never answers once the session ends.
async function callbacks(impl) {
  const out = [];
  const srv = impl.createServer();
  srv.on('error', () => {});
  let serverSession = null;
  srv.on('session', (s) => {
    if (serverSession === null) {
      serverSession = s;
      s.on('error', () => {});
    }
  });
  const port = await new Promise((resolve, reject) => {
    srv.listen(0, '127.0.0.1', () => resolve(srv.address().port));
    srv.once('error', reject);
  });
  const cli = impl.connect(`http://127.0.0.1:${port}`);
  cli.on('error', () => {});
  const shape = (name) => (err, duration, pong) => {
    out.push(`${name} err=${err === null ? 'null' : err && err.code} duration=${typeof duration}`
      + ` pong=${pong === undefined ? 'undefined' : `${pong.constructor.name}:${pong.toString('hex')}`}`);
  };
  await new Promise((resolve) => cli.on('connect', resolve));
  await new Promise((resolve) => setTimeout(resolve, 100));
  const ret = cli.ping(buf('ABCDEFGH'), shape('cli'));
  out.push(`cli ret=${typeof ret}`);
  await new Promise((resolve) => setTimeout(resolve, 250));
  const sret = serverSession.ping(buf('IJKLMNOP'), shape('srv'));
  out.push(`srv ret=${typeof sret}`);
  await new Promise((resolve) => setTimeout(resolve, 250));
  // a peer that never answers: the connection is with a raw socket that reads and stays silent
  const mute = net.createServer(() => {});
  await new Promise((resolve) => mute.listen(0, '127.0.0.1', resolve));
  const lonely = impl.connect(`http://127.0.0.1:${mute.address().port}`);
  lonely.on('error', () => {});
  await new Promise((resolve) => lonely.on('connect', resolve));
  lonely.ping(buf('NUNUNUNU'), shape('cancelled'));
  lonely.destroy();
  out.push('after destroy (sync)');
  await new Promise((resolve) => setImmediate(resolve));
  await new Promise((resolve) => setTimeout(resolve, 100));
  cli.destroy();
  serverSession.destroy();
  lonely.destroy();
  mute.close();
  await closeServer(srv);
  return out;
}

// A peer that answers exactly one PING: the second it sees, with that frame's own octets, and
// stays silent about the first. node keeps outstanding pings in submission order rather than
// indexed by payload -- measured: the pong of the second answers the FIRST callback, and the
// second callback is left to the teardown cancellation. A registry keyed by the octets produces
// the opposite pairing, and silently loses a callback whenever the application pings twice with
// the same payload.
function answerSecondPing(sock, asServer) {
  let acc = Buffer.alloc(0);
  let prefaceSeen = !asServer;
  let pings = 0;
  sock.on('data', (d) => {
    acc = Buffer.concat([acc, d]);
    if (!prefaceSeen) {
      if (acc.length < 24) {
        return;
      }
      acc = acc.subarray(24);
      prefaceSeen = true;
      sock.write(rawFrame(f.SETTINGS, 0, 0, Buffer.alloc(0)));
    }
    let i = 0;
    while (i + 9 <= acc.length) {
      const len = acc.readUIntBE(i, 3);
      if (i + 9 + len > acc.length) {
        break;
      }
      if (acc[i + 3] === f.PING && !(acc[i + 4] & f.F_ACK)) {
        pings++;
        if (pings === 2) {
          sock.write(rawFrame(f.PING, f.F_ACK, 0, acc.subarray(i + 9, i + 17)));
        }
      }
      i += 9 + len;
    }
    acc = acc.subarray(i);
  });
}

function rawFrame(type, flags, sid, body) {
  const b = Buffer.alloc(9 + body.length);
  f.writeHeader(b, 0, body.length, type, flags, sid);
  if (body.length) {
    body.copy(b, 9);
  }
  return b;
}

async function ordering(impl, half) {
  const out = [];
  const note = (name) => (err, duration, pong) => out.push(
    `${half}-${name} err=${err === null ? 'null' : err && err.code}`
      + ` pong=${pong === undefined ? 'undefined' : pong.toString('latin1')}`);
  let session = null;
  const srv = impl.createServer();
  srv.on('error', () => {});
  srv.on('session', (s) => {
    if (session === null) {
      session = s;
      s.on('error', () => {});
    }
  });
  const raw = net.createServer((sock) => answerSecondPing(sock, true));
  await new Promise((resolve) => raw.listen(0, '127.0.0.1', resolve));
  await new Promise((resolve) => srv.listen(0, '127.0.0.1', resolve));
  if (half === 'cli') {
    const cli = impl.connect(`http://127.0.0.1:${raw.address().port}`);
    cli.on('error', () => {});
    await new Promise((resolve) => cli.on('connect', resolve));
    cli.ping(buf('AAAAAAAA'), note('a'));
    cli.ping(buf('BBBBBBBB'), note('b'));
    await new Promise((resolve) => setTimeout(resolve, 250));
    cli.destroy();
    await new Promise((resolve) => setImmediate(resolve));
    cli.destroy();
  } else {
    // the impl server pings, and the raw socket is the client that answers one of them
    const sock = net.connect(srv.address().port, '127.0.0.1', () => {
      sock.write(Buffer.from('PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n', 'latin1'));
      sock.write(rawFrame(f.SETTINGS, 0, 0, Buffer.alloc(0)));
    });
    // the same peer rule, from the other side of the connection: no preface to skip here
    answerSecondPing(sock, false);
    sock.on('error', () => {});
    await new Promise((resolve) => setTimeout(() => resolve(session !== null), 200));
    session.ping(buf('AAAAAAAA'), note('a'));
    session.ping(buf('BBBBBBBB'), note('b'));
    await new Promise((resolve) => setTimeout(resolve, 250));
    session.destroy();
    await new Promise((resolve) => setImmediate(resolve));
    sock.destroy();
  }
  raw.close();
  await closeServer(srv);
  return out;
}

test('an answer to one ping settles the oldest outstanding one, as node does, on both halves',
  async () => {
    const nodeCli = await ordering(nodeHttp2, 'cli');
    const oursCli = await ordering(h2lean, 'cli');
    const nodeSrv = await ordering(nodeHttp2, 'srv');
    const oursSrv = await ordering(h2lean, 'srv');
    assert.deepStrictEqual(nodeCli, ['cli-a err=null pong=BBBBBBBB', 'cli-b err=ERR_HTTP2_PING_CANCEL pong=undefined'],
      `the reference arm did not answer in order:\n${nodeCli.join('\n')}`);
    assert.deepStrictEqual(oursCli, nodeCli);
    assert.deepStrictEqual(nodeSrv, ['srv-a err=null pong=BBBBBBBB', 'srv-b err=ERR_HTTP2_PING_CANCEL pong=undefined'],
      `the reference server half did not answer in order:\n${nodeSrv.join('\n')}`);
    assert.deepStrictEqual(oursSrv, nodeSrv);
  });

// The destroyed guard is the first thing ping() does, ahead of every argument check: a dead
// session answers a bad argument with ERR_HTTP2_INVALID_SESSION rather than with the type error
// the identical call raises while the session lives (measured on all four halves). The error is a
// plain Error, not one of the validators' TypeErrors, so it does not come from extError.
async function dead(impl) {
  const srv = impl.createServer();
  srv.on('error', () => {});
  let serverSession = null;
  srv.on('session', (s) => {
    if (serverSession === null) {
      serverSession = s;
      s.on('error', () => {});
    }
  });
  const port = await new Promise((resolve, reject) => {
    srv.listen(0, '127.0.0.1', () => resolve(srv.address().port));
    srv.once('error', reject);
  });
  const cli = impl.connect(`http://127.0.0.1:${port}`);
  cli.on('error', () => {});
  await new Promise((resolve) => cli.on('connect', resolve));
  await new Promise((resolve) => setTimeout(resolve, 100));
  serverSession.destroy();
  cli.destroy();
  await new Promise((resolve) => setTimeout(resolve, 50));
  const out = [];
  for (const [label, payload, cb] of [['ok', buf('ABCDEFGH'), () => {}], ['nocb', buf('ABCDEFGH'), NOCB],
    ['string', 'ABCDEFGH', () => {}], ['short', buf('AB'), () => {}]]) {
    out.push(`SRV ${label} ${verdict(() => serverSession.ping(payload, cb === NOCB ? undefined : cb))}`);
    out.push(`CLI ${label} ${verdict(() => cli.ping(payload, cb === NOCB ? undefined : cb))}`);
  }
  cli.unref();
  await closeServer(srv);
  return out;
}

test('a destroyed session refuses every ping() with ERR_HTTP2_INVALID_SESSION, before validating',
  async () => {
    const node = await dead(nodeHttp2);
    const ours = await dead(h2lean);
    assert.strictEqual(node.length, 8);
    for (const line of node) {
      assert.ok(line.includes('Error ERR_HTTP2_INVALID_SESSION'), `unexpected reference verdict: ${line}`);
    }
    assert.deepStrictEqual(ours, node);
  });

test('ping callbacks: (null, ms, pong) on the answer, ERR_HTTP2_PING_CANCEL on teardown',
  async () => {
    const node = await callbacks(nodeHttp2);
    const ours = await callbacks(h2lean);
    assert.ok(node.some((l) => l.includes('err=null duration=number pong=Buffer:4142434445464748')),
      `the reference arm did not produce an answered ping callback:\n${node.join('\n')}`);
    assert.ok(node.some((l) => l.includes('err=ERR_HTTP2_PING_CANCEL')),
      `the reference arm did not cancel an unanswered ping:\n${node.join('\n')}`);
    // only the pong echoes and the timings are implementation-owned; the shapes are not
    const norm = (l) => l.replace(/:[0-9a-f]{16}/, 'HEX');
    assert.deepStrictEqual(ours.map(norm), node.map(norm));
  });

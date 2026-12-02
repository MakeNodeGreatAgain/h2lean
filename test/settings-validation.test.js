// What session.settings(settings, callback) accepts, what it refuses, what it puts on the wire
// and in which order it decides, measured against a live node:http2 pair in this same run.
//
// settings() is one method on node's Http2Session (internal/http2/core.js), inherited by both
// halves, so the client session and the server session of one stack owe each other the same
// verdicts. The prologue, in node's order: destroyed -> ERR_HTTP2_INVALID_SESSION (a plain
// Error, internal/errors.js); assertIsObject(settings, 'settings'); validateSettings; and only
// then `if (callback) validateFunction(callback, 'callback')`. Two consequences the order alone
// decides, and both are pinned below: a bad argument on a destroyed session reports the session
// error rather than the type error the identical call raises while it lives, and a refused call
// submits NOTHING -- node throws before updateSettingsBuffer/submitSettings run, so a peer sees
// no frame for a call that threw.
//
// The validation itself splits into three verdict families, each measured on both node halves:
//   * null, a string, a number, an array, a boolean, a symbol, a bigint and a function are
//     ERR_INVALID_ARG_TYPE (TypeError) -- a function is REFUSED here although ping() takes that
//     same argument in its callback slot, which is the two methods' most visible disagreement;
//     undefined is legal and submits an empty SETTINGS frame, and a Buffer is an object whose
//     setting properties are all undefined, so it passes and submits nothing;
//   * a number outside a range is ERR_HTTP2_INVALID_SETTING_VALUE built as a RANGEERROR, with
//     .min/.max/.actual (internal/http2/util.js assertWithinRange -> the .RangeError variant);
//   * a non-boolean enablePush/enableConnectProtocol is the same code built as a TypeError, with
//     .actual and no range. The message is identical in both shapes and names only the setting
//     and the value -- it is not ERR_OUT_OF_RANGE's, which quotes the bounds.
// The ranges are kMaxInt for headerTableSize/maxConcurrentStreams/maxHeaderListSize, 2**31-1 for
// initialWindowSize, and 16384..2**24-1 for maxFrameSize (RFC 9113 6.5.2). maxFrameSize is
// pinned from both sides because it is the only floor; the ceilings are pinned from both sides
// because a value past 2**32 is what an application typo produces. A fraction and a NaN pass on
// both stacks, and pass for the same reason: the test is `< min || > max`, and every comparison
// with NaN is false.
//
// Two things are pinned as DIFFERENCES rather than as parity, because h2lean does not follow node
// and asserting equality would hide them: node validates and submits a `customSettings` object of
// raw id/value pairs (MAX_ADDITIONAL_SETTINGS = 10, internal/http2/util.js) while h2lean ignores
// that key, and node submits only the entries the CURRENT call names while h2lean re-advertises
// everything the session has ever been told to advertise. Both are written up in the affected
// file (the lib/client-session.js header, the _advertised comment in lib/session.js).
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const net = require('node:net');
const nodeHttp2 = require('node:http2');
const h2lean = require('../index');
const f = require('../lib/frames');
const { closeServer } = require('./diff-harness');

const NOCB = Symbol('no callback');
const MAX_INT = 0xffffffff;

// [label, settings argument, callback]. NOCB means the argument is omitted, which is not the same
// as passing undefined: a missing callback is legal here.
const CASES = [
  ['noargs', undefined, NOCB],
  ['undef-cb', undefined, 'cb'],
  ['null', null, NOCB],
  ['empty', {}, NOCB],
  ['buffer', Buffer.alloc(6), NOCB],
  ['array', [], NOCB],
  ['array2', [1, 2], NOCB],
  ['string', 'x', NOCB],
  ['number', 42, NOCB],
  ['fn', function namedFn() {}, NOCB],
  ['true', true, NOCB],
  ['symbol', Symbol('sym'), NOCB],
  ['bigint', 1n, NOCB],
  ['unknown-key', { nonsense: 5 }, NOCB],
  ['hts-neg', { headerTableSize: -1 }, NOCB],
  ['hts-max', { headerTableSize: MAX_INT }, NOCB],
  ['hts-over', { headerTableSize: MAX_INT + 1 }, NOCB],
  ['hts-string', { headerTableSize: 'x' }, NOCB],
  ['hts-nan', { headerTableSize: NaN }, NOCB],
  ['iws-max', { initialWindowSize: 0x7fffffff }, NOCB],
  ['iws-over', { initialWindowSize: 0x80000000 }, NOCB],
  ['mfs-low', { maxFrameSize: 16383 }, NOCB],
  ['mfs-exact', { maxFrameSize: 16384 }, NOCB],
  ['mfs-max', { maxFrameSize: 0xffffff }, NOCB],
  ['mfs-over', { maxFrameSize: 0x1000000 }, NOCB],
  ['mcs-neg', { maxConcurrentStreams: -1 }, NOCB],
  ['mhs-alias', { maxHeaderSize: 1234 }, NOCB],
  ['mhs-over', { maxHeaderListSize: MAX_INT + 1 }, NOCB],
  ['push-number', { enablePush: 1 }, NOCB],
  ['push-string', { enablePush: 'true' }, NOCB],
  ['push-true', { enablePush: true }, NOCB],
  ['conn-string', { enableConnectProtocol: 'yes' }, NOCB],
  ['fraction', { maxFrameSize: 16384.5 }, NOCB],
  ['cb-string', {}, 'nope'],
  ['cb-number', {}, 42],
  ['cb-null', {}, null],
  ['cb-undef', {}, undefined],
  ['cb-fn', {}, 'cb']
];

const shape = (fn) => {
  try {
    return `ok ${typeof fn()}`;
  } catch (e) {
    return `${e.constructor.name} ${e.code} "${e.message}" actual=${e.actual} min=${e.min} max=${e.max}`;
  }
};

// One pass of the matrix over both session halves of one implementation. Each case gets its own
// connection on purpose: a value that is legal to node's validators but that node's own peer
// refuses when it reaches the wire (SETTINGS_ENABLE_PUSH=1 from a server, measured) tears the
// connection down, and a shared pair would report ERR_HTTP2_INVALID_SESSION for every case after
// it. The verdicts are read synchronously, so the call under test cannot be affected by what its
// frame did to the peer. `dead` destroys both sessions of one pair first, which is how the
// prologue's first line is separated from the rest: every case, including the ones whose argument
// is bad in some other way, then reports the session error.
async function matrix(impl, { dead = false } = {}) {
  const srv = impl.createServer();
  srv.on('error', () => {});
  let serverSession = null;
  srv.on('session', (s) => {
    serverSession = s;
    s.on('error', () => {});
  });
  const port = await new Promise((resolve, reject) => {
    srv.listen(0, '127.0.0.1', () => resolve(srv.address().port));
    srv.once('error', reject);
  });
  const lines = [];
  try {
    for (const [label, settings, cb] of CASES) {
      const cli = impl.connect(`http://127.0.0.1:${port}`);
      cli.on('error', () => {});
      await new Promise((resolve) => cli.on('connect', resolve));
      await new Promise((resolve) => setTimeout(resolve, 30));
      if (dead) {
        serverSession.destroy();
        cli.destroy();
        await new Promise((resolve) => setTimeout(resolve, 30));
      }
      const callback = cb === NOCB ? undefined : cb === 'cb' ? () => {} : cb;
      const args = cb === NOCB ? [settings] : [settings, callback];
      lines.push(`SRV ${label} ${shape(() => serverSession.settings(...args))}`);
      lines.push(`CLI ${label} ${shape(() => cli.settings(...args))}`);
      cli.destroy();
      serverSession.destroy();
      cli.unref();
    }
    await new Promise((resolve) => setTimeout(resolve, 100));
  } finally {
    await closeServer(srv);
  }
  return lines;
}

function rawFrame(type, flags, sid, body) {
  const b = Buffer.alloc(9 + body.length);
  f.writeHeader(b, 0, body.length, type, flags, sid);
  if (body.length) {
    body.copy(b, 9);
  }
  return b;
}

// The impl's server session driven against a raw client socket, with every SETTINGS frame it
// sends recorded as its id=value entries. The peer never ACKs anything, so what the session
// submits is the only thing that can make the list grow -- which is the point: a call node refuses
// has to leave the list the length it was.
async function withPeer(impl, run) {
  const frames = [];
  const srv = impl.createServer();
  srv.on('error', () => {});
  let session = null;
  srv.on('session', (s) => {
    if (session === null) {
      session = s;
      s.on('error', () => {});
    }
  });
  const port = await new Promise((resolve, reject) => {
    srv.listen(0, '127.0.0.1', () => resolve(srv.address().port));
    srv.once('error', reject);
  });
  const sock = net.connect(port, '127.0.0.1', () => {
    sock.write(Buffer.from('PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n', 'latin1'));
    sock.write(rawFrame(f.SETTINGS, 0, 0, Buffer.alloc(0)));
  });
  sock.on('error', () => {});
  let acc = Buffer.alloc(0);
  sock.on('data', (d) => {
    acc = Buffer.concat([acc, d]);
    let i = 0;
    while (i + 9 <= acc.length) {
      const len = acc.readUIntBE(i, 3);
      if (i + 9 + len > acc.length) {
        break;
      }
      if (acc[i + 3] === f.SETTINGS && !(acc[i + 4] & f.F_ACK)) {
        const entries = [];
        for (let k = 0; k + 6 <= len; k += 6) {
          entries.push(`${acc.readUInt16BE(i + 9 + k)}=${acc.readUInt32BE(i + 9 + k + 2)}`);
        }
        frames.push(entries.join(','));
      }
      i += 9 + len;
    }
    acc = acc.subarray(i);
  });
  try {
    await new Promise((resolve) => setTimeout(() => resolve(session !== null), 300));
    return await run(session, frames);
  } finally {
    session.destroy();
    sock.destroy();
    srv.unref();
    await closeServer(srv);
  }
}

test('settings() refuses and accepts exactly what node refuses and accepts, on both halves',
  async () => {
    const node = await matrix(nodeHttp2);
    const ours = await matrix(h2lean);
    assert.strictEqual(node.length, CASES.length * 2);
    for (let i = 0; i < node.length; i++) {
      assert.strictEqual(ours[i], node[i],
        `case ${node[i].split(' ')[1]}\n  node: ${node[i]}\n  ours: ${ours[i]}`);
    }
    // the reference arm has to contain the verdicts this file is about, or a harness that compared
    // two identical wrong lists would pass
    const rangeVerdict = 'RangeError ERR_HTTP2_INVALID_SETTING_VALUE "Invalid value for setting "'
      + 'maxFrameSize": 16383" actual=16383 min=16384 max=16777215';
    assert.ok(node.some((l) => l.includes(rangeVerdict)),
      `the reference arm did not range-check maxFrameSize:\n${node.join('\n')}`);
    const pushVerdict = 'TypeError ERR_HTTP2_INVALID_SETTING_VALUE "Invalid value for setting "'
      + 'enablePush": 1" actual=1 min=undefined max=undefined';
    assert.ok(node.some((l) => l.startsWith('SRV push-number ' + pushVerdict)),
      'the reference arm did not type-check enablePush');
    const objectVerdict = 'TypeError ERR_INVALID_ARG_TYPE "The "settings" argument must be of type '
      + 'object. Received null"';
    assert.ok(node.some((l) => l.startsWith('SRV null ' + objectVerdict)),
      'the reference arm accepted null');
    assert.ok(node.some((l) => l.includes('Received function namedFn')),
      'the reference arm did not refuse a function in the settings slot');
    assert.ok(node.some((l) => l.includes('cb-null ok')),
      'the reference arm refused settings({}, null), which node allows');
  });

test('a destroyed session refuses every settings() with ERR_HTTP2_INVALID_SESSION, before validating',
  async () => {
    const node = await matrix(nodeHttp2, { dead: true });
    const ours = await matrix(h2lean, { dead: true });
    for (const line of node) {
      assert.ok(line.includes('Error ERR_HTTP2_INVALID_SESSION "The session has been destroyed"'),
        `unexpected reference verdict: ${line}`);
    }
    assert.deepStrictEqual(ours, node);
  });

test('a call node refuses submits nothing: the throw comes before the SETTINGS frame', async () => {
  const calls = [
    ['refused-range', (s) => s.settings({ maxFrameSize: 1 })],
    ['refused-null', (s) => s.settings(null)],
    ['refused-cb', (s) => s.settings({}, 'nope')],
    ['refused-string', (s) => s.settings('x')],
    ['accepted', (s) => s.settings({ maxConcurrentStreams: 5 })]
  ];
  const drive = async (session, frames) => {
    const out = [];
    for (const [label, fn] of calls) {
      const before = frames.length;
      const verdict = shape(() => fn(session));
      // the frame leaves with the write, not with the call, so the count is taken after the wait
      await new Promise((resolve) => setTimeout(resolve, 120));
      out.push(`${label} ${verdict} new=${frames.length - before}`);
    }
    return out;
  };
  const node = await withPeer(nodeHttp2, drive);
  const ours = await withPeer(h2lean, drive);
  assert.deepStrictEqual(ours, node);
  // every refused call adds no frame and the one accepted call adds exactly one; the assertion is
  // about both directions, because a harness that recorded nothing would otherwise pass it too
  for (const line of node) {
    const wanted = line.startsWith('refused') ? 'new=0' : 'new=1';
    assert.ok(line.includes(wanted), `${wanted} expected: ${line}`);
  }
});

// The two standing divergences, pinned as differences so closing either one has to come through
// this file. Both are on the wire, where the application cannot see them but the peer can.
test('KNOWN DIVERGENCE: customSettings is node-validated and node-submitted, ignored here',
  async () => {
    const once = async (s, fr) => {
      const before = fr.length;
      const verdict = shape(() => s.settings({ customSettings: { 60000: 1 } }));
      await new Promise((resolve) => setTimeout(resolve, 120));
      return [verdict, fr.slice(before).join('|')];
    };
    const node = await withPeer(nodeHttp2, once);
    const ours = await withPeer(h2lean, once);
    // neither stack throws, so the difference is only visible on the wire: node puts the raw
    // id/value pair in the frame, h2lean sends the frame without it
    assert.strictEqual(node[0], 'ok undefined');
    assert.strictEqual(ours[0], 'ok undefined');
    assert.ok(node[1].includes('60000=1'), `the reference arm hid the custom id: ${node[1]}`);
    assert.ok(!ours[1].includes('60000=1'), 'h2lean now advertises a custom setting');
  });

test('KNOWN DIVERGENCE: a second settings() re-advertises everything here, only the new entry on node',
  async () => {
    const two = async (session, frames) => {
      session.settings({ maxFrameSize: 32768 });
      await new Promise((resolve) => setTimeout(resolve, 120));
      session.settings({ maxConcurrentStreams: 5 });
      await new Promise((resolve) => setTimeout(resolve, 120));
      return frames.slice(1).join('|');
    };
    const node = await withPeer(nodeHttp2, two);
    const ours = await withPeer(h2lean, two);
    assert.strictEqual(node, '5=32768|3=5', `the reference arm: ${node}`);
    assert.strictEqual(ours, '5=32768|5=32768,3=5', `ours: ${ours}`);
  });

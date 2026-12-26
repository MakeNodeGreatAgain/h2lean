// creditUpdateThreshold (h2lean-only): fraction of each live receive window that triggers
// an inbound credit WINDOW_UPDATE. Default 0.5 = node v26.15.0's half-window cadence
// (alternating 32768/32767 pairs at 65535); 1 = full-window updates; 0.75 = three-quarter
// steps. The multiplier applies to BOTH roles and both levels (connection and stream),
// recomputed only where a window changes (options start, settings ACK, setLocalWindowSize).
//
// Node ignores unknown options entirely, so validation here is h2lean's own and follows
// the repo's option style (validateConnectionWindowSize): ERR_INVALID_ARG_TYPE for a
// non-number, ERR_OUT_OF_RANGE for non-finite values or outside (0, 1].
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const net = require('node:net');
const h2lean = require('../index');
const { RawPeer } = require('../tools/probe-flow-common');

const TOTAL = 4 * 65535; // four full windows of 16384-octet DATA frames

async function upload(opts) {
  const peer = new RawPeer({ role: 'client', total: TOTAL, chunkSize: 16384 });
  const srv = h2lean.createServer(opts);
  srv.on('stream', (stream) => {
    stream.on('error', () => {});
    stream.on('data', () => {});
    stream.on('end', () => stream.respond({ ':status': 200 }, { endStream: true }));
  });
  await new Promise((r) => srv.listen(0, '127.0.0.1', r));
  await peer.connect(srv.address().port);
  await new Promise((r) => setTimeout(r, 180));
  const wu = peer.events.filter((e) => e.kind === 'WINDOW_UPDATE')
    .map((e) => `${e.sid}+${e.delta}`);
  peer.stop();
  srv.close();
  return { sent: peer.sent, wu };
}

test('the default server cadence matches node\'s 32768/32767 half-window pairs', async () => {
  const { sent, wu } = await upload({});
  assert.strictEqual(sent, TOTAL);
  assert.strictEqual(wu[0], '1+32768');
  assert.strictEqual(wu[1], '0+32768');
  assert.strictEqual(wu[2], '1+32767');
  assert.strictEqual(wu[3], '0+32767');
  assert.deepStrictEqual(wu.slice(0, 8), [
    '1+32768', '0+32768', '1+32767', '0+32767',
    '1+32768', '0+32768', '1+32767', '0+32767'
  ]);
});

test('creditUpdateThreshold: 1 gives one full-window update per level on the server',
  async () => {
    const { sent, wu } = await upload({ creditUpdateThreshold: 1 });
    assert.strictEqual(sent, TOTAL);
    assert.deepStrictEqual(wu, [
      '1+65535', '0+65535', '1+65535', '0+65535',
      '1+65535', '0+65535', '1+65535', '0+65535'
    ]);
  });

test('creditUpdateThreshold: 0.75 emits at three quarters of the live window on the server',
  async () => {
    const { sent, wu } = await upload({ creditUpdateThreshold: 0.75 });
    assert.strictEqual(sent, TOTAL);
    assert.ok(wu.every((s) => s.endsWith('+49152') || s.endsWith('+49151')),
      `unexpected increments: ${wu.join(' ')}`);
    assert.ok(wu.length > 8 && wu.length < 15, `unexpected update count: ${wu.length}`);
  });

test('creditUpdateThreshold validation matches the repo\'s option style', () => {
  const bad = [0, -1, -0.5, 1.5, 2, NaN, Infinity, -Infinity, '1', null, {}, []];
  const fronts = [
    ['createServer', (v) => h2lean.createServer({ creditUpdateThreshold: v }).close()],
    ['createSecureServer', (v) => h2lean.createSecureServer({ creditUpdateThreshold: v }).close()],
    ['connect', (v) => h2lean.connect('http://127.0.0.1:1', { creditUpdateThreshold: v }).destroy()],
    ['performServerHandshake', (v) => h2lean.performServerHandshake(
      new net.Socket(), { creditUpdateThreshold: v }).destroy()]
  ];
  for (const [name, make] of fronts) {
    for (const value of bad) {
      const typeofNumber = typeof value === 'number';
      assert.throws(() => make(value), (err) => {
        assert.strictEqual(err.code,
          typeofNumber ? 'ERR_OUT_OF_RANGE' : 'ERR_INVALID_ARG_TYPE',
          `${name} with ${String(value)}`);
        assert.strictEqual(err instanceof TypeError, !typeofNumber);
        return true;
      });
    }
    for (const value of [0.1, 0.5, 0.75, 1]) {
      const obj = { creditUpdateThreshold: value };
      if (name === 'createSecureServer') {
        h2lean.createSecureServer(obj).close();
      } else if (name === 'createServer') {
        h2lean.createServer(obj).close();
      } else if (name === 'connect') {
        h2lean.connect('http://127.0.0.1:1', obj).destroy();
      } else {
        h2lean.performServerHandshake(new net.Socket(), obj).destroy();
      }
    }
  }
});

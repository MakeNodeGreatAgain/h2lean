'use strict';
// Differential tests for customSettings / remoteCustomSettings parity against node/http2.
// Measured on live node v26 client vs raw frame-decoding peer.
// References: internal/http2/util.js updateSettingsBuffer/getSettings,
// internal/http2/core.js setupHandle/validateSessionOptions,
// src/node_http2.cc UpdateLocalCustomSettings/Http2Settings::Init.
const test = require('node:test');
const assert = require('node:assert');
const net = require('node:net');
const http2Node = require('node:http2');
const h2 = require('../index');
const f = require('../lib/frames');

/* ── helpers ─────────────────────────────────────────────────────────────── */

/** Build one raw HPACK frame. */
function frame(type, flags, sid, body) {
  const b = Buffer.alloc(9 + body.length);
  f.writeHeader(b, 0, body.length, type, flags, sid);
  body.copy(b, 9);
  return b;
}

/** Shape error → class code message; ok → 'ok <type>'. */
const shape = (fn) => {
  try {
    const r = fn(); return 'ok ' + (r === undefined ? 'undefined' : typeof r);
  } catch (e) {
    return e.constructor.name + ' ' + e.code + ' "' + e.message + '"';
  }
};

/** Pack-settings shaper returning comma-separated wire values or error string. */
const shP = (f) => {
  try {
    const r = f(); return r === undefined ? 'undefined' : [...r].join(',');
  } catch (e) {
    return `${e.constructor.name} ${e.code} ${JSON.stringify(e.message)}`;
  }
};

/**
 * Frame-parsing raw TCP server (peer): returns { port, close(), events[], lastWire() }.
 * The peer sends its initial SETTINGS first and ACKs ours; connections come from an impl
 * client (either node:http2 or h2lean), never from a real server.
 */
function makePeerV2() {
  return new Promise((resolve) => {
    const sockets = [];
    const events = [];
    const srv = net.createServer((sock) => {
      sockets.push(sock);
      sock.on('error', () => {});
      let gotPreface = false;
      let buf = Buffer.alloc(0);
      // Peer declares remote custom id 7 and enableConnectProtocol (id 8), which
      // the test asserts appear in remoteSettings; an empty SETTINGS would not.
      // Body must be exactly 12 bytes (two 6-byte entries) — a multiple of 6.
      const init = Buffer.alloc(12);
      init.writeUInt16BE(7, 0); init.writeUInt32BE(123, 2);
      init.writeUInt16BE(8, 6); init.writeUInt32BE(1, 8);
      sock.write(frame(f.SETTINGS, 0, 0, init));

      sock.on('data', (d) => {
        if (!gotPreface) {
          if (d.length < f.PREFACE_LEN) {
            return;
          }
          gotPreface = true;
          d = d.subarray(f.PREFACE_LEN);
        }
        buf = Buffer.concat([buf, d]);
        let off = 0;
        while (off + f.HEADER_LEN <= buf.length) {
          const len = (buf[off] << 16) | (buf[off + 1] << 8) | buf[off + 2];
          const type = buf[off + 3];
          if (off + f.HEADER_LEN + len > buf.length) {
            break;
          }
          const flags = buf[off + 4];
          const body = buf.subarray(off + f.HEADER_LEN, off + f.HEADER_LEN + len);
          off += f.HEADER_LEN + len;

          if (type === f.SETTINGS && !(flags & 1)) {
            const entries = [];
            for (let k = 0; k + 6 <= body.length; k += 6) {
              entries.push(`${body.readUInt16BE(k)}=${body.readUInt32BE(k + 2)}`);
            }
            events.push({ type: 'settings', entries });
            sock.write(Buffer.from([0, 0, 0, 4, 1, 0, 0, 0, 0]));
          } else if (type === f.SETTINGS && (flags & 1)) {
            events.push({ type: 'settings-ack' });
          }
        }
        buf = buf.subarray(off);
      });
    });
    srv.listen(0, '127.0.0.1', () => {
      resolve({
        get port() {
          return srv.address().port;
        },
        close: () => new Promise(r => {
          for (const s of sockets) {
            s.destroy();
          }
          srv.close(r);
        }),
        events,
        lastWire: () => {
          const last = [...events].reverse().find(e => e.type === 'settings');
          return last ? last.entries.join(',') : null;
        }
      });
    });
  });
}

/* ════════════════════════════════════════════════════════════════════════════
 * 1. OPTION VALIDATION (synchronous, instant)
 * ════════════════════════════════════════════════════════════════════════════ */

test('createServer: remoteCustomSettings must be Array', async () => {
  const badValues = ['x', 42, null, true, {a:1}, () => {}];
  for (const val of badValues) {
    try {
      h2.createServer({ remoteCustomSettings: val }); assert.fail(`should throw: ${val}`);
    } catch (e) {
      assert.strictEqual(e.constructor.name, 'TypeError', `bad: ${val}`);
      assert.strictEqual(e.code, 'ERR_INVALID_ARG_TYPE', `bad: ${val}`);
    }
  }
});

test('createServer: >10 remoteCustomSettings throws ERR_HTTP2_TOO_MANY_CUSTOM_SETTINGS', async () => {
  try {
    h2.createServer({ remoteCustomSettings: Array.from({length:11}, (_,i)=>2000 + i) });
    assert.fail('should throw');
  } catch (e) {
    assert.strictEqual(e.code, 'ERR_HTTP2_TOO_MANY_CUSTOM_SETTINGS');
  }
  // Exactly 10 should NOT throw
  h2.createServer({ remoteCustomSettings: Array.from({length:10}, (_,i)=>2000 + i) });
});

test('connect(): remoteCustomSettings must be Array', async () => {
  try {
    h2.connect('http://x', { remoteCustomSettings: 'x' }); assert.fail();
  } catch (e) {
    assert.strictEqual(e.constructor.name, 'TypeError');
    assert.strictEqual(e.code, 'ERR_INVALID_ARG_TYPE');
  }
});

/* ════════════════════════════════════════════════════════════════════════════
 * 2. GETPACKEDSETTINGS 27-CASE MATRIX
 * ════════════════════════════════════════════════════════════════════════════ */

test('getPackedSettings: 27-case matrix matches node', async () => {
  const cases = {
    plain: { maxFrameSize: 32768, customSettings: { 60000: 7 } },
    foldall: { customSettings: { 0:1024, 1:1, 2:1000, 3:16384, 4:7, 5:1234, 6:1 } },
    foldcustom: { customSettings: { 5:20000, 60000:7 } },
    namedwins: { maxFrameSize:32768, customSettings: { 3:1 } },
    val0: { customSettings: { 1001:0 } },
    valNaN: { customSettings: { 1001:NaN } },
    idNaN: { customSettings: { NaN:1 } },
    valFrac: { customSettings: { 1001:0.5 } },
    idFrac: { customSettings: {'0.5':1} },
    valStr: { customSettings: { 1001:'5'} },
    num: { customSettings: 5 },
    idNeg: { customSettings: {'-1':1} },
    valNeg: { customSettings: { 1001:-1 } },
    idHigh: { customSettings: { 70000:1 } },
    valHigh: { customSettings: { 1001:4294967296 } },
    valU32: { customSettings: { 1001:4294967295 } },
    ep2: { customSettings: { 1:2 } },
    ecp2: { customSettings: { 6:2 } },
    iwsBig: { customSettings: { 2:2147483648 } },
    mfsSmall: { customSettings: { 3:16383 } },
    mfsBig: { customSettings: { 3:16777216 } },
    mfsOk: { customSettings: { 3:16384 } },
    iwsOk: { customSettings: { 2:2147483647 } },
    mcsMax: { customSettings: { 4:4294967295 } },
    mhlsMax: { customSettings: { 5:4294967295 } },
    foldThenNamed: { customSettings: { 6:2 }, enableConnectProtocol: true },
    empty: {}
  };

  let bad = 0;
  for (const [k, o] of Object.entries(cases)) {
    const n = shP(() => http2Node.getPackedSettings(o));
    const h = shP(() => h2.getPackedSettings(o));
    if (n !== h) {
      bad++; console.log(`DIFF ${k}\n  node: ${n}\n  h2l : ${h}`);
    }
  }
  assert.strictEqual(bad, 0, `${Object.keys(cases).length} getPackedSettings cases match`);
});

/* ════════════════════════════════════════════════════════════════════════════
 * 3. GETUNPACKEDSETTINGS: round-trip, buffer, length guard
 * ════════════════════════════════════════════════════════════════════════════ */

test('getUnpackedSettings: round-trip, TypedArray input, length guard', async () => {
  const orig = { maxFrameSize: 32768, customSettings: { 60000: 7 } };
  const packed = h2.getPackedSettings(orig);
  assert.ok(packed instanceof Uint8Array);

  const unpacked = h2.getUnpackedSettings(packed);
  assert.deepStrictEqual(unpacked.maxFrameSize, 32768);
  assert.deepStrictEqual(unpacked.customSettings, { 60000: 7 });

  // Buffer input
  const fromBuf = h2.getUnpackedSettings(Buffer.from(packed));
  assert.deepStrictEqual(fromBuf, unpacked);

  // Length not multiple of 6 → RangeError
  try {
    h2.getUnpackedSettings(Buffer.alloc(7)); assert.fail();
  } catch (e) {
    assert.strictEqual(e.constructor.name, 'RangeError');
  }

  // Empty buffer → node returns {} without filling defaults (verified on live node)
  const empty = h2.getUnpackedSettings(Buffer.alloc(0));
  assert.deepStrictEqual(empty, {});
});

/* ════════════════════════════════════════════════════════════════════════════
 * 4. VERDICT MATRIX: session.settings(customSettings) on connected clients
 * Both stacks to their own raw peers. One connection per implementation.
 * ════════════════════════════════════════════════════════════════════════════ */

test('session.settings(customSettings): 14-case verdict matrix', async () => {
  const CASES = [
    ['ok-custom', { customSettings: { 1001: 43 } }],
    ['ok-fold', { customSettings: { 5: 20000 } }],
    ['num', { customSettings: 5 }],
    ['null', { customSettings: null }],
    ['array', { customSettings: [] }],
    ['string', { customSettings: 'x' }],
    ['id0', { customSettings: { 0: 5 } }],
    ['idNaN', { customSettings: { x: 1 } }],
    ['idHigh', { customSettings: { 70000: 1 } }],
    ['valNeg', { customSettings: { 1001: -1 } }],
    ['valHigh', { customSettings: { 1001: 4294967296 } }],
    ['valStr', { customSettings: { 1001: '5' } }],
    ['eleven', { customSettings: Object.fromEntries(Array.from({length:11},(_,i)=>[2000 + i,i])) }],
    ['ten', { customSettings: Object.fromEntries(Array.from({length:10},(_,i)=>[2000 + i,i])) }]
  ];

  /** Run all cases on impl→raw-peer, return results array. */
  async function collectResults(impl) {
    const peer = await makePeerV2();
    const results = [];
    const sess = impl.connect(`http://127.0.0.1:${peer.port}`);
    sess.on('error', () => {});
    await new Promise(r => sess.once('connect', r));
    await new Promise(r => setTimeout(r, 50));

    for (const [name, arg] of CASES) {
      results.push(name + ' ' + shape(() => sess.settings(arg)));
      await new Promise(r => setTimeout(r, 30));
    }

    sess.destroy();
    await peer.close();
    return results;
  }

  const hResults = await collectResults(h2);
  const nResults = await collectResults(http2Node);

  assert.strictEqual(hResults.length, nResults.length, 'same verdict count');
  for (let i = 0; i < hResults.length; i++) {
    assert.strictEqual(hResults[i], nResults[i],
      `case "${CASES[i][0]}" mismatch:\n  expected: ${nResults[i]}\n  got:      ${hResults[i]}`);
  }
});

/* ════════════════════════════════════════════════════════════════════════════
 * 5. CLIENT WIRE: customSettings appears on the wire + view accumulation
 * ════════════════════════════════════════════════════════════════════════════ */

test('client: customSettings appears on wire; view accumulates', async () => {
  const peer = await makePeerV2();
  const sess = h2.connect(`http://127.0.0.1:${peer.port}`,
    { remoteCustomSettings: [7, 8, 1001] });
  sess.on('error', () => {});
  await new Promise(r => sess.once('connect', r));
  await new Promise(r => setTimeout(r, 50));

  // Call 1: custom id 1001
  await new Promise(r => sess.settings({ customSettings: { 1001: 43 } }, r));
  assert.deepStrictEqual(sess.localSettings.customSettings,
    { '1001': 43 }, 'view after #1');

  // Call 2: accumulate second custom
  await new Promise(r => sess.settings({ customSettings: { 1002: 44 } }, r));
  assert.deepStrictEqual(sess.localSettings.customSettings,
    { '1001': 43, '1002': 44 }, 'accumulated view');

  // Call 3: empty preserves
  await new Promise(r => sess.settings({}, r));
  assert.deepStrictEqual(sess.localSettings.customSettings,
    { '1001': 43, '1002': 44 }, 'empty preserves view');

  // Call 4: fold — custom id 5 → named id 6 (maxHeaderListSize)
  await new Promise(r => sess.settings({ customSettings: { 5: 20000 } }, r));
  // On wire, folded value appears as id 6
  assert.ok(peer.events.some(e => e.entries?.includes('6=20000')),
    'folded maxHeaderListSize on wire as 6=20000');
  assert.strictEqual(sess.localSettings.maxHeaderListSize, 20000, 'fold updates localSettings');

  // Remote customs — declared ids should appear
  assert.strictEqual(sess.remoteSettings.enableConnectProtocol, true, 'id 8 → boolean true');
  assert.ok('7' in (sess.remoteSettings.customSettings || {}), 'declared id 7 in remote');

  sess.destroy();
  await peer.close();
});

/* ════════════════════════════════════════════════════════════════════════════
 * 6. SERVER initial SETTINGS frame includes customs + fold
 * Use h2lean client connecting to our h2lean server.
 * ════════════════════════════════════════════════════════════════════════════ */

test('server: initial SETTINGS frame includes customs and folds', async () => {
  const srv = h2.createServer({
    settings: { maxFrameSize: 32768, customSettings: { 60000: 7, 5: 20000 } },
    remoteCustomSettings: [1001]
  });
  srv.on('error', (e) => {
    throw e;
  });
  await new Promise(r => srv.listen(0, '127.0.0.1', r));

  const sess = h2.connect(`http://127.0.0.1:${srv.address().port}`,
    { remoteCustomSettings: [60000] });
  sess.on('error', () => {});
  await new Promise(r => sess.once('connect', r));
  await new Promise(r => setTimeout(r, 150));

  // remote = what the server sent in its initial SETTINGS: same names, folded.
  assert.strictEqual(sess.remoteSettings.maxFrameSize, 32768,
    'server declares maxFrameSize');
  assert.strictEqual(sess.remoteSettings.maxHeaderListSize, 20000,
    'server folds id 5 to maxHeaderListSize');
  assert.deepStrictEqual(sess.remoteSettings.customSettings, { '60000': 7 },
    'server sends its custom 60000=7');

  sess.destroy();
  await new Promise(r => srv.close(r));
});

// Port of node's `test/parallel/test-http2-update-settings.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: server.updateSettings() folds a new settings object into
// the server's settings on both createServer and createSecureServer, and refuses
// a non-object or a value outside the setting's range. The port records the two
// refusals on each server kind and, because node exposes no public settings
// object, observes the accepted update on the wire: the SETTINGS frame a fresh
// h2c client receives from the server after updateSettings().
//
// Adaptations: upstream's getServerSettings() reads the private Symbol(options)
// slot, which is not surface API; the accepted merge is therefore pinned from
// the peer-visible SETTINGS frame instead. `common`, `common.hasCrypto` and
// `assert.throws` predicates are replaced with recorded { name, code, message }
// objects and a raw loopback socket speaking the client preface. TLS fixtures
// are generated locally for the secure half. Both arms run the same script; the
// raw socket is torn down in finally, the server is closed with closeServer()
// and every await is bounded and resolves on the frame, not only on a deadline.
//
// Node values pinned (read off the running v26.12.1 binary with scratch probes
// out/probe-up-updatesettings.js and out/probe-up-settings-wire.js): updateSettings()
// returns undefined; updateSettings('') throws TypeError/ERR_INVALID_ARG_TYPE
// with 'The "settings" argument must be of type object. Received type string (\'\')';
// { maxHeaderListSize: 'foo' } throws RangeError/ERR_HTTP2_INVALID_SETTING_VALUE
// with 'Invalid value for setting "maxHeaderListSize": foo' — identical on both
// server kinds. After updateSettings({ headerTableSize: 8192, enablePush: false,
// maxFrameSize: 32768 }) the server's first SETTINGS frame has flags 0 and the
// entries { 1: 8192, 2: 0, 5: 32768 } on both stacks. h2lean matches all of these
// facts, including the absence of a public server.settings property.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const net = require('node:net');
const h2lean = require('../../index');
const fixtures = require('../fixtures-tls');
const { listen, closeServer } = require('../diff-harness');
const MAGIC = Buffer.from('PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n');

function capture(fn) {
  try {
    const result = fn();
    return result === undefined ? 'undefined' : typeof result;
  } catch (err) {
    return { name: err.name, code: err.code, message: err.message };
  }
}

function validationArm(impl, kind) {
  const srv = kind === 'secure' ? impl.createSecureServer(fixtures()) : impl.createServer();
  srv.on('error', () => {});
  try {
    let returned;
    try {
      returned = srv.updateSettings(kind === 'secure' ? { enablePush: false } : { headerTableSize: 8192 });
    } catch (err) {
      returned = { code: err.code, message: err.message };
    }
    return {
      returned: returned === undefined ? 'undefined' : (returned === srv ? 'server' : typeof returned),
      settingsProperty: srv.settings === undefined ? 'undefined' : typeof srv.settings,
      invalidType: capture(() => srv.updateSettings('')),
      invalidValue: capture(() => srv.updateSettings({ maxHeaderListSize: 'foo' }))
    };
  } finally {
    srv.close();
  }
}

async function wireArm(impl) {
  const srv = impl.createServer();
  srv.on('error', () => {});
  const returned = capture(() => srv.updateSettings({
    headerTableSize: 8192, enablePush: false, maxFrameSize: 32768
  }));
  const port = await listen(srv);
  const sock = net.connect(port, '127.0.0.1');
  sock.on('error', () => {});
  try {
    const frame = await new Promise((resolve, reject) => {
      let buf = Buffer.alloc(0);
      const timer = setTimeout(() => reject(new Error('timeout: SETTINGS frame')), 6000);
      sock.once('data', (chunk) => {
        buf = Buffer.concat([buf, chunk]);
        if (buf.length < 9) {
          return;
        }
        const len = buf.readUIntBE(0, 3);
        if (buf.length < 9 + len) {
          return;
        }
        const payload = buf.subarray(9, 9 + len);
        const settings = {};
        for (let i = 0; i + 6 <= payload.length; i += 6) {
          settings[payload.readUInt16BE(i)] = payload.readUInt32BE(i + 2);
        }
        clearTimeout(timer);
        resolve({ type: buf[3], flags: buf[4], settings });
      });
      sock.write(MAGIC);
      const empty = Buffer.alloc(9);
      empty[3] = 4;
      sock.write(empty);
    });
    return { returned, frame };
  } finally {
    sock.destroy();
    await closeServer(srv);
  }
}

test('upstream updateSettings: both server kinds reject the same invalid inputs', () => {
  for (const kind of ['plain', 'secure']) {
    const native = validationArm(http2, kind);
    const ours = validationArm(h2lean, kind);
    assert.deepStrictEqual(native.invalidType, {
      name: 'TypeError', code: 'ERR_INVALID_ARG_TYPE',
      message: 'The "settings" argument must be of type object. Received type string (\'\')'
    }, `the string refusal was read off the running node binary (${kind})`);
    assert.deepStrictEqual(native.invalidValue, {
      name: 'RangeError', code: 'ERR_HTTP2_INVALID_SETTING_VALUE',
      message: 'Invalid value for setting "maxHeaderListSize": foo'
    }, `the range refusal was read off the running node binary (${kind})`);
    assert.deepStrictEqual(ours.invalidType, native.invalidType);
    assert.deepStrictEqual(ours.invalidValue, native.invalidValue);
    assert.strictEqual(native.returned, 'undefined');

    assert.strictEqual(native.settingsProperty, 'undefined');
    assert.strictEqual(ours.settingsProperty, native.settingsProperty);
    assert.strictEqual(ours.returned, native.returned);
  }
});

test('upstream updateSettings: the accepted values reach the peer in SETTINGS', async () => {
  const native = await wireArm(http2);
  const ours = await wireArm(h2lean);
  const expected = {
    returned: 'undefined',
    frame: { type: 4, flags: 0, settings: { 1: 8192, 2: 0, 5: 32768 } }
  };
  assert.deepStrictEqual(native, expected,
    'the submitted SETTINGS entries were read off the running node binary');
  assert.deepStrictEqual(ours.frame, native.frame);
  assert.strictEqual(ours.returned, native.returned);
});

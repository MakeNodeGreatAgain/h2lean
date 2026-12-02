// Port of node's `test/parallel/test-http2-binding.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: assert the C++ binding's Http2Session constructor and
// nghttp2ErrorString(-517), then check that every HTTP_STATUS_*, HTTP2_HEADER_*,
// NGHTTP2_* and DEFAULT_SETTINGS_* constant and getDefaultSettings() has the expected
// number or string.
//
// The binding assertions are not applicable and are deliberately not ported: h2lean is a
// pure-JS library with no nghttp2 C++ module (AGENTS.md §1), so there is no
// internalBinding('http2') to compare. The public surface that carries the same protocol
// numbers is ported instead: http2.constants under each prefix and getDefaultSettings().
//
// Adaptations: the upstream expected maps become whole-prefix snapshots of the public
// constants, taken from each arm and compared; a few exact values are pinned as anchors
// read off the running node v26.12.1 binary. The upstream file's initialWindowSize of
// 4194304 is stale: the running binary reports 65535, and that measured value is pinned
// here (AGENTS.md §3). getDefaultSettings() has one deliberate divergence, pinned below.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');

const PREFIXES = ['HTTP_STATUS_', 'HTTP2_HEADER_', 'HTTP2_METHOD_',
  'NGHTTP2_', 'DEFAULT_SETTINGS_'];

function surface(impl) {
  const constants = impl.constants;
  const groups = {};
  for (const prefix of PREFIXES) {
    const group = {};
    // Some NGHTTP2_* entries (the ERR_* and NV_FLAG_* ones) are non-enumerable on
    // node's constants object, so Object.keys() would silently drop them.
    for (const name of Object.getOwnPropertyNames(constants)
      .filter((key) => key.startsWith(prefix)).sort()) {
      group[name] = constants[name];
    }
    groups[prefix] = group;
  }
  return { groups, defaults: impl.getDefaultSettings() };
}

test('upstream: public http2 constants match node', () => {
  const node = surface(http2);
  const ours = surface(h2lean);
  assert.deepStrictEqual(ours.groups, node.groups);
  const constants = node.groups;
  assert.strictEqual(constants.HTTP_STATUS_.HTTP_STATUS_SWITCHING_PROTOCOLS, 101,
    'read off the running node binary');
  assert.strictEqual(constants.HTTP2_HEADER_.HTTP2_HEADER_STATUS, ':status',
    'read off the running node binary');
  assert.strictEqual(constants.HTTP2_HEADER_.HTTP2_HEADER_PRIORITY, 'priority',
    'read off the running node binary');
  assert.strictEqual(constants.HTTP2_METHOD_.HTTP2_METHOD_GET, 'GET',
    'read off the running node binary');
  assert.strictEqual(constants.NGHTTP2_.NGHTTP2_SESSION_SERVER, 0,
    'read off the running node binary');
  assert.strictEqual(constants.NGHTTP2_.NGHTTP2_ERR_STREAM_CLOSED, -510,
    'read off the running node binary');
  assert.strictEqual(constants.NGHTTP2_.NGHTTP2_SETTINGS_ENABLE_CONNECT_PROTOCOL, 8,
    'read off the running node binary');
  assert.strictEqual(constants.DEFAULT_SETTINGS_.DEFAULT_SETTINGS_ENABLE_PUSH, 1,
    'read off the running node binary');
  assert.strictEqual(constants.DEFAULT_SETTINGS_.DEFAULT_SETTINGS_INITIAL_WINDOW_SIZE, 65535,
    'read off the running node binary; the upstream file pins 4194304');
  assert.deepStrictEqual(Object.fromEntries(PREFIXES.map((p) => [p, Object.keys(constants[p]).length])), {
    HTTP_STATUS_: 63, HTTP2_HEADER_: 86, HTTP2_METHOD_: 39,
    NGHTTP2_: 49, DEFAULT_SETTINGS_: 7
  }, 'the constant counts were read off the running node binary');
});

test('upstream: getDefaultSettings matches node', () => {
  const node = surface(http2).defaults;
  const ours = surface(h2lean).defaults;
  // node's getDefaultSettings() returns a null-prototype object; spread it before
  // comparing the measured values with a plain literal.
  assert.deepStrictEqual({ ...node }, {
    headerTableSize: 4096,
    enablePush: true,
    initialWindowSize: 65535,
    maxFrameSize: 16384,
    maxConcurrentStreams: 4294967295,
    maxHeaderSize: 65535,
    maxHeaderListSize: 65535,
    enableConnectProtocol: false
  }, 'the whole default settings object was read off the running node binary');
  // h2lean now returns node's whole default object, including enablePush: true.
  // This is a view-only value: the server still advertises nothing by default and
  // an inbound PUSH_PROMISE is refused on the wire regardless of advertisement.
  assert.deepStrictEqual({ ...ours }, { ...node });
});

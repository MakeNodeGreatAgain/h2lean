// Port of node's `test/parallel/test-http2-createserver-options.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a (CONTRIBUTING.md §1: the upstream file is a
// scenario source, node's measured value is the expectation).
//
// Upstream scenario: createServer() refuses a non-object options argument and a
// non-object options.settings property with ERR_INVALID_ARG_TYPE, and refuses negative
// and non-integer maxSessionInvalidFrames / maxSessionRejectedStreams with
// ERR_OUT_OF_RANGE. A function is a valid first argument (the request handler), so it
// is deliberately not in the cleartext server's invalid-options list.
//
// Adaptations: assert.throws predicates become captured { name, code, message } records
// so both arms produce plain comparable values; common's invalidArgTypeHelper is not
// available, so node's own received-value wording is pinned below as read from the
// running binary. Every created server that is NOT refused is closed with an error sink
// before the facts are returned, so no handle is left behind.
//
// Node values pinned (read off the running v26.12.1 binary): each invalid options or
// options.settings value throws TypeError / ERR_INVALID_ARG_TYPE with node's
// received-type wording; -1 throws RangeError / ERR_OUT_OF_RANGE with
// "It must be >= 0 && <= 4294967295. Received -1" and -Infinity with
// "It must be an integer. Received -Infinity", for both session-limit options.
// The argument name inside the ERR_OUT_OF_RANGE message changed between majors:
// 22.23.5 says "The value of \"maxSessionInvalidFrames\" ...", while 24.22.3 and
// 26.12.1 say "The value of \"options.maxSessionInvalidFrames\" ..." (measured off
// each binary in the same session). The node-side expectation follows that measured
// 22->24 boundary; h2lean's own transcript keeps the 26 wording on every major.
//
// h2lean now runs the same creation-time checks as node's initializeOptions, so its
// transcript matches the node values above; the limits are still resolved per session
// once a server is accepted, only the synchronous refusal at creation is new. h2lean
// keeps the v26.12.1 "options." argument name on every major (test/node-version.js);
// node 22's bare name is gated on the node arm below, not followed by h2lean.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');

const symbol = Symbol('test');
const invalid = [1, true, 'test', null, symbol];
const invalidSettings = [() => {}, 1, 'test', null, symbol];

// Measured on 22.23.5 (bare option name), 24.22.3 and 26.12.1 ("options." prefix)
// in this session; the gate uses that measured 22->24 boundary.
const NODE_MAJOR = Number(process.versions.node.split('.')[0]);
const LIMIT_ARG_PREFIX = NODE_MAJOR >= 24 ? 'options.' : '';

function capture(fn) {
  try {
    const server = fn();
    server.on('error', () => {});
    server.close(() => {});
    return null;
  } catch (err) {
    return { name: err.name, code: err.code, message: err.message };
  }
}

function arm(lib) {
  return {
    options: invalid.map((value) => capture(() => lib.createServer(value))),
    settings: invalidSettings.map((value) => capture(() => lib.createServer({ settings: value }))),
    limits: ['maxSessionInvalidFrames', 'maxSessionRejectedStreams'].flatMap((opt) => [
      capture(() => lib.createServer({ [opt]: -1 })),
      capture(() => lib.createServer({ [opt]: Number.NEGATIVE_INFINITY }))
    ])
  };
}

const NODE_INVALID = [
  { name: 'TypeError', code: 'ERR_INVALID_ARG_TYPE',
    message: 'The "options" argument must be of type object. Received type number (1)' },
  { name: 'TypeError', code: 'ERR_INVALID_ARG_TYPE',
    message: 'The "options" argument must be of type object. Received type boolean (true)' },
  { name: 'TypeError', code: 'ERR_INVALID_ARG_TYPE',
    message: 'The "options" argument must be of type object. Received type string (\'test\')' },
  { name: 'TypeError', code: 'ERR_INVALID_ARG_TYPE',
    message: 'The "options" argument must be of type object. Received null' },
  { name: 'TypeError', code: 'ERR_INVALID_ARG_TYPE',
    message: 'The "options" argument must be of type object. Received type symbol (Symbol(test))' }
];
const NODE_SETTINGS = [
  { name: 'TypeError', code: 'ERR_INVALID_ARG_TYPE',
    message: 'The "options.settings" property must be of type object. Received function ' },
  { name: 'TypeError', code: 'ERR_INVALID_ARG_TYPE',
    message: 'The "options.settings" property must be of type object. Received type number (1)' },
  { name: 'TypeError', code: 'ERR_INVALID_ARG_TYPE',
    message: 'The "options.settings" property must be of type object. Received type string (\'test\')' },
  { name: 'TypeError', code: 'ERR_INVALID_ARG_TYPE',
    message: 'The "options.settings" property must be of type object. Received null' },
  { name: 'TypeError', code: 'ERR_INVALID_ARG_TYPE',
    message: 'The "options.settings" property must be of type object. Received type symbol (Symbol(test))' }
];
function limitsWith(prefix) {
  return ['maxSessionInvalidFrames', 'maxSessionRejectedStreams'].flatMap((name) => [
    { name: 'RangeError', code: 'ERR_OUT_OF_RANGE',
      message: `The value of "${prefix}${name}" is out of range. `
        + 'It must be >= 0 && <= 4294967295. Received -1' },
    { name: 'RangeError', code: 'ERR_OUT_OF_RANGE',
      message: `The value of "${prefix}${name}" is out of range. `
        + 'It must be an integer. Received -Infinity' }
  ]);
}
const NODE_LIMITS = limitsWith(LIMIT_ARG_PREFIX);
const H2LEAN_LIMITS = limitsWith('options.');

test('upstream createserver-options: invalid options and settings throw on node', () => {
  const native = arm(http2);
  assert.deepStrictEqual(native.options, NODE_INVALID, 'read off the running v26.12.1 binary');
  assert.deepStrictEqual(native.settings, NODE_SETTINGS, 'read off the running v26.12.1 binary');
});

test('upstream createserver-options: invalid session limits throw on node', () => {
  const native = arm(http2);
  assert.deepStrictEqual(native.limits, NODE_LIMITS,
    'read off the running binary; argument name measured on 22.23.5, 24.22.3 and 26.12.1');
});

test('upstream createserver-options: h2lean throws node\'s values at creation', () => {
  const ours = arm(h2lean);
  assert.deepStrictEqual(ours.options, NODE_INVALID, 'read off the running v26.12.1 binary');
  assert.deepStrictEqual(ours.settings, NODE_SETTINGS, 'read off the running v26.12.1 binary');
  assert.deepStrictEqual(ours.limits, H2LEAN_LIMITS, 'h2lean follows v26.12.1 on every major');
  const native = arm(http2);
  assert.deepStrictEqual(ours.options, native.options);
  assert.deepStrictEqual(ours.settings, native.settings);
  if (NODE_MAJOR >= 24) {
    assert.deepStrictEqual(ours.limits, native.limits);
  } else {
    assert.notDeepStrictEqual(ours.limits, native.limits,
      'node <24 names the bare option; h2lean keeps the pinned v26 wording');
  }
});

// Measured on the running v26.12.1 binary: option type is checked before range,
// so a Date is ERR_INVALID_ARG_TYPE on both sides (it is not coerced into a
// RangeError). Records are captured the same way as the cases above.
const EXTRA = [
  ['unknownProtocolTimeout', new Date(0)],
  ['unknownProtocolTimeout', -1],
  ['strictSingleValueFields', new Date(0)]
];

function extraArm(lib) {
  return EXTRA.map(([opt, value]) => capture(() => lib.createServer({ [opt]: value })));
}

const EXTRA_EXPECTED = [
  { name: 'TypeError', code: 'ERR_INVALID_ARG_TYPE',
    message: 'The "options.unknownProtocolTimeout" property must be of type number. '
      + 'Received an instance of Date' },
  { name: 'RangeError', code: 'ERR_OUT_OF_RANGE',
    message: 'The value of "options.unknownProtocolTimeout" is out of range. '
      + 'It must be >= 0 && <= 4294967295. Received -1' },
  { name: 'TypeError', code: 'ERR_INVALID_ARG_TYPE',
    message: 'The "options.strictSingleValueFields" property must be of type boolean. '
      + 'Received an instance of Date' }
];

// Measured on 22.23.5: the native message names the bare argument and says
// "argument", the range message has no "options." prefix, and a Date passed as
// strictSingleValueFields is ignored (null in the transcript). 24/26 match
// EXTRA_EXPECTED; only the node arm follows this gate.
const EXTRA_V22 = [
  { name: 'TypeError', code: 'ERR_INVALID_ARG_TYPE',
    message: 'The "unknownProtocolTimeout" argument must be of type number. '
      + 'Received an instance of Date' },
  { name: 'RangeError', code: 'ERR_OUT_OF_RANGE',
    message: 'The value of "unknownProtocolTimeout" is out of range. '
      + 'It must be >= 0 && <= 4294967295. Received -1' },
  null
];

test('upstream createserver-options: type before range, including a Date', () => {
  const nativeExpected = NODE_MAJOR >= 24 ? EXTRA_EXPECTED : EXTRA_V22;
  assert.deepStrictEqual(extraArm(http2), nativeExpected,
    'read off the running binary; v22 names the bare argument and ignores a Date strictSingleValueFields');
  assert.deepStrictEqual(extraArm(h2lean), EXTRA_EXPECTED);
});

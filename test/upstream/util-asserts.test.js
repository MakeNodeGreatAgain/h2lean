// Port of node's `test/parallel/test-http2-util-asserts.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: the internal assertIsObject() helper accepts undefined,
// plain and null-prototype objects, Dates and class instances, and rejects
// numbers, booleans, strings, NaN, Infinity and arrays; assertWithinRange()
// accepts a value inside its bounds and refuses one outside with
// ERR_HTTP2_INVALID_SETTING_VALUE. The port drives both helpers through
// ClientHttp2Session.settings(), the public call that performs both checks.
//
// Adaptations: `--expose-internals`, `internal/http2/util` and
// `common.invalidArgTypeHelper` are unavailable here, so each verdict is
// recorded as { name, code, message } or 'ok' on a live session instead of
// being asserted against an internal function. This file covers the full
// accepted-type set and the range boundaries; the string/array settings calls
// already pinned in test/upstream/misc-util.test.js are not repeated. Both arms
// run the same session; the client is destroyed and the server closed in a
// finally block, with error sinks and bounded waits. No response header is part
// of the comparison.
//
// Node values pinned (read off the running v26.12.1 binary with scratch probe
// out/probe-up-surface.js): settings() returns true for undefined, {}, a
// null-prototype object, a Date and a class instance; each primitive and both
// array forms throws TypeError/ERR_INVALID_ARG_TYPE with the exact received-
// type message (number 1, boolean false, string 'hello', number NaN, number
// Infinity, and 'Received an instance of Array' for both arrays). For
// headerTableSize, -1 throws RangeError/ERR_HTTP2_INVALID_SETTING_VALUE
// 'Invalid value for setting "headerTableSize": -1', 0 and 4294967295 are
// accepted, and 4294967296 throws with its decimal value in the message.
// h2lean agrees on every one of these facts.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

function capture(fn) {
  try {
    const result = fn();
    return result === undefined ? 'ok' : result;
  } catch (err) {
    return { name: err.name, code: err.code, message: err.message };
  }
}

async function withClient(impl, inspect) {
  const srv = impl.createServer(() => {});
  srv.on('error', () => {});
  const port = await listen(srv);
  const client = impl.connect(`http://127.0.0.1:${port}`);
  client.on('error', () => {});
  try {
    await new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error('timeout: connect')), 6000);
      client.once('connect', () => {
        clearTimeout(timer);
        resolve();
      });
    });
    return await inspect(client);
  } finally {
    client.destroy();
    await closeServer(srv);
  }
}

test('upstream assertIsObject: settings() object types', async () => {
  async function arm(impl) {
    return withClient(impl, (client) => {
      const values = [
        undefined, {}, Object.create(null), new Date(), new (class Foo {})(),
        1, false, 'hello', NaN, Infinity, [], [{}]
      ];
      return values.map((value) => capture(() => client.settings(value)));
    });
  }
  const native = await arm(http2);
  const ours = await arm(h2lean);
  const invalid = (message) => ({ name: 'TypeError', code: 'ERR_INVALID_ARG_TYPE', message });
  const typeMessage = 'The "settings" argument must be of type object. ';
  const expected = [
    'ok', 'ok', 'ok', 'ok', 'ok',
    invalid(`${typeMessage}Received type number (1)`),
    invalid(`${typeMessage}Received type boolean (false)`),
    invalid(`${typeMessage}Received type string ('hello')`),
    invalid(`${typeMessage}Received type number (NaN)`),
    invalid(`${typeMessage}Received type number (Infinity)`),
    invalid(`${typeMessage}Received an instance of Array`),
    invalid(`${typeMessage}Received an instance of Array`)
  ];
  assert.deepStrictEqual(native, expected,
    'the accepted and refused setting types were read off the running node binary');
  assert.deepStrictEqual(ours, expected);
});

test('upstream assertWithinRange: settings() setting bounds', async () => {
  async function arm(impl) {
    return withClient(impl, (client) => ({
      below: capture(() => client.settings({ headerTableSize: -1 })),
      zero: capture(() => client.settings({ headerTableSize: 0 })),
      ceiling: capture(() => client.settings({ headerTableSize: 0xffffffff })),
      above: capture(() => client.settings({ headerTableSize: 0x100000000 }))
    }));
  }
  const native = await arm(http2);
  const ours = await arm(h2lean);
  const outOfRange = (value) => ({
    name: 'RangeError', code: 'ERR_HTTP2_INVALID_SETTING_VALUE',
    message: `Invalid value for setting "headerTableSize": ${value}`
  });
  const expected = { below: outOfRange(-1), zero: 'ok', ceiling: 'ok', above: outOfRange(4294967296) };
  assert.deepStrictEqual(native, expected,
    'the range verdicts were read off the running node binary');
  assert.deepStrictEqual(ours, expected);
});

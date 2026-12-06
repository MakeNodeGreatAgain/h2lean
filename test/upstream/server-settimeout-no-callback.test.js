// Port of node's `test/parallel/test-http2-server-settimeout-no-callback.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: setTimeout(10, callback) rejects six non-function callbacks with
// ERR_INVALID_ARG_TYPE on both createServer and createSecureServer, and setTimeout(10)
// without a callback returns the server with its timeout set to 10.
//
// Adaptations: `common.mustCall` and `common.expectsError` are replaced by recorded
// throw facts; no server is ever listened, so there is no socket to clean up beyond a
// close() call. The secure server uses the same empty options object as upstream (no
// certificate is needed to construct it). Each throw is recorded as { name, code,
// message }, and the returned value is checked by identity with the server itself.
//
// Node values pinned (read off the running v26.12.1 binary with out/probe-upstream-
// batch7.js): all six bad callbacks throw TypeError/ERR_INVALID_ARG_TYPE with message
// 'The "callback" argument must be of type function.' followed by ' Received type
// boolean (true)', ' Received type number (1)', ' Received an instance of Object',
// ' Received an instance of Array', ' Received null' and " Received type string
// ('test')" respectively, on both server kinds. setTimeout(10) returns the server and
// server.timeout is 10. h2lean matches every field on both kinds.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');

const INPUTS = [
  ['boolean', true, ' Received type boolean (true)'],
  ['number', 1, ' Received type number (1)'],
  ['object', {}, ' Received an instance of Object'],
  ['array', [], ' Received an instance of Array'],
  ['null', null, ' Received null'],
  ['string', 'test', " Received type string ('test')"]
];
const PREFIX = 'The "callback" argument must be of type function.';

function capture(fn) {
  try {
    const value = fn();
    return { returnedServer: value };
  } catch (err) {
    return { name: err.name, code: err.code, message: err.message };
  }
}

function arm(impl, secure) {
  const srv = secure ? impl.createSecureServer({}) : impl.createServer();
  const facts = {
    errors: [],
    throws: INPUTS.map(([, value]) => {
      const result = capture(() => srv.setTimeout(10, value));
      return 'returnedServer' in result ? 'returned' : result;
    }),
    noCallback: null,
    timeout: null
  };
  srv.on('error', (err) => facts.errors.push(err.message));
  const returned = srv.setTimeout(10);
  facts.noCallback = returned === srv;
  facts.timeout = srv.timeout;
  srv.close();
  return facts;
}

const NODE_THROWS = INPUTS.map(([, , suffix]) => ({
  name: 'TypeError', code: 'ERR_INVALID_ARG_TYPE', message: PREFIX + suffix
}));
test('upstream server-settimeout-no-callback: createServer validation', () => {
  const native = arm(http2, false);
  assert.deepStrictEqual(native, {
    errors: [], throws: NODE_THROWS, noCallback: true, timeout: 10
  }, 'the validation results were read off the running node binary');

  assert.deepStrictEqual(arm(h2lean, false), {
    errors: [], throws: NODE_THROWS, noCallback: true, timeout: 10
  });
});

test('upstream server-settimeout-no-callback: createSecureServer validation', () => {
  const native = arm(http2, true);
  assert.deepStrictEqual(native, {
    errors: [], throws: NODE_THROWS, noCallback: true, timeout: 10
  }, 'the secure-server validation results were read off the running node binary');
  assert.deepStrictEqual(arm(h2lean, true), {
    errors: [], throws: NODE_THROWS, noCallback: true, timeout: 10
  });
});

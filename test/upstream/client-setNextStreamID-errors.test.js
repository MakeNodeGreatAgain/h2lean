// Port of node's `test/parallel/test-http2-client-setNextStreamID-errors.js` at nodejs/node SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: once a client session is connected, setNextStreamID() refuses an id
// outside 1..2^32-1 and any non-number id, with the argument errors built by node's
// validators. The server upstream opens exists only to give the client a live session.
//
// Adaptations: common.mustCall/invalidArgTypeHelper become captured facts and literal
// messages, common.hasCrypto becomes the plain h2c session this uses, and the connect
// callback becomes a bounded promise. The server is node's on both arms: validation runs
// entirely in the client, so the server library is not part of the comparison.
//
// Node values pinned from the running v26.12.1 binary: out-of-range 2^32, -1 and 0 give
// RangeError/ERR_OUT_OF_RANGE with "The value of \"id\" is out of range. It must be > 0
// and <= 4294967295. Received <n>"; the six non-number types give
// TypeError/ERR_INVALID_ARG_TYPE with node's specType() suffix (boolean true, "function "
// for the array's unnamed arrow, "an instance of Object", "an instance of Array", "null",
// "Symbol(test)");
// id 1 is accepted and returns undefined. h2lean matches all nine verdicts and the
// return value on v26.12.1, so the two arms are compared directly.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const nodeHttp2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');
function withTimeout(promise, ms, label) {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error(`timeout: ${label}`)), ms);
    timer.unref();
    promise.then((value) => {
      clearTimeout(timer);
      resolve(value);
    }, (err) => {
      clearTimeout(timer);
      reject(err);
    });
  });
}
function once(emitter, name) {
  return new Promise((resolve) => emitter.once(name, resolve));
}
const OUT_OF_RANGE = (value) => ({
  name: 'RangeError',
  code: 'ERR_OUT_OF_RANGE',
  message: `The value of "id" is out of range. It must be > 0 and <= 4294967295. Received ${value}`
});
const INVALID_TYPE = (suffix) => ({
  name: 'TypeError',
  code: 'ERR_INVALID_ARG_TYPE',
  message: `The "id" argument must be of type number. Received ${suffix}`
});
const NODE_ERRORS = [
  OUT_OF_RANGE(2 ** 32),
  OUT_OF_RANGE(-1),
  OUT_OF_RANGE(0),
  INVALID_TYPE('type boolean (true)'),
  INVALID_TYPE('function '),
  INVALID_TYPE('an instance of Object'),
  INVALID_TYPE('an instance of Array'),
  INVALID_TYPE('null'),
  INVALID_TYPE('type symbol (Symbol(test))')
];
const VALUES = [2 ** 32, -1, 0, true, () => {}, {}, [], null, Symbol('test')];
async function capture(clientLib, server) {
  const port = server.address().port;
  const client = clientLib.connect(`http://127.0.0.1:${port}`);
  client.on('error', () => {});
  try {
    await withTimeout(once(client, 'connect'), 6000, 'connect');
    const errors = [];
    for (const value of VALUES) {
      try {
        client.setNextStreamID(value);
        errors.push(null);
      } catch (err) {
        errors.push({ name: err.name, code: err.code, message: err.message });
      }
    }
    const accepted = client.setNextStreamID(1);
    return { errors, returnedUndefined: accepted === undefined };
  } finally {
    client.destroy();
  }
}
test('upstream: node and h2lean refuse the same stream IDs', async () => {
  const server = nodeHttp2.createServer();
  server.on('stream', (stream) => {
    stream.respond();
    stream.end('ok');
  });
  server.on('error', () => {});
  const expected = { errors: NODE_ERRORS, returnedUndefined: true };
  try {
    await listen(server);
    assert.deepStrictEqual(await capture(nodeHttp2, server), expected,
      'read off the running v26.12.1 binary');
    assert.deepStrictEqual(await capture(h2lean, server), expected,
      'h2lean: measured on v26.12.1');
  } finally {
    for (const session of server.sessions || []) {
      session.destroy();
    }
    await closeServer(server);
  }
});

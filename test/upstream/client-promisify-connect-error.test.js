// Port of node's `test/parallel/test-http2-client-promisify-connect-error.js`
// at nodejs/node SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream's scenario: promisify(http2.connect) with a custom `lookup` that
// calls back with an Error must reject with that very Error instance.
//
// Adaptations: mustCall becomes a measured outcome; common.hasCrypto/skip are
// dropped. Both connects are promisified directly: node's connect carries
// util.promisify.custom, which rejects with the very same lookup Error, and
// h2lean.connect carries the same symbol. The shape was read out of node's
// bundled internal/http2/core.js and confirmed on the running v26.12.1 binary.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const util = require('node:util');
const nodeHttp2 = require('node:http2');
const h2lean = require('../../index');

const ERROR = new Error('Unable to resolve hostname');
function lookup(hostname, options, callback) {
  callback(ERROR);
}

function withTimeout(promise, ms, label) {
  let timer;
  const deadline = new Promise((_, reject) => {
    timer = setTimeout(() => reject(new Error(`timeout: ${label}`)), ms);
  });
  return Promise.race([promise, deadline]).finally(() => clearTimeout(timer));
}

async function nodeArm() {
  const connect = util.promisify(nodeHttp2.connect);
  try {
    await withTimeout(connect('http://hostname', { lookup }), 4000,
      'node promisified connect error');
    return { outcome: 'resolved' };
  } catch (err) {
    return {
      outcome: 'rejected', sameError: err === ERROR,
      code: err.code, message: err.message
    };
  }
}

async function h2leanArm() {
  const connect = util.promisify(h2lean.connect);
  try {
    await withTimeout(connect('http://hostname', { lookup }), 4000,
      'h2lean promisified connect error');
    return { outcome: 'resolved' };
  } catch (err) {
    return {
      outcome: 'rejected', sameError: err === ERROR,
      code: err.code, message: err.message
    };
  }
}

test('upstream: promisified node connect rejects with the lookup error', async () => {
  assert.deepStrictEqual(await nodeArm(), {
    outcome: 'rejected', sameError: true, code: undefined,
    message: 'Unable to resolve hostname'
  }, 'read off the running v26.12.1 binary');
});

test('upstream: promisified h2lean connect rejects with the lookup error', async () => {
  assert.deepStrictEqual(await h2leanArm(), {
    outcome: 'rejected', sameError: true, code: undefined,
    message: 'Unable to resolve hostname'
  }, 'differential: h2lean.connect carries util.promisify.custom like node');
});

// Port of node's `test/parallel/test-http2-client-request-options-errors.js` at nodejs/node SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: after 'connect', client.request() is called 24 times with
// each wrong type for the four priority-related options (endStream, parent,
// exclusive, silent), asserting a synchronous TypeError with code
// ERR_INVALID_ARG_TYPE every time. The correct type for each option is skipped.
//
// Adaptations: common.hasCrypto/skip/mustNotCall become a plain server with an
// error sink, a bounded 'connect' promise and recorded throw results; the
// requests that are not refused are destroyed instead of being left open. Only
// the client library varies: the refusal is synchronous in request(), before a
// frame or a server is involved, so the server stack cannot affect the result.
//
// Node values pinned (read off the running v26.12.1 binary): all 24 combinations
// throw TypeError/ERR_INVALID_ARG_TYPE with a message of the form
// 'The "options.<name>" property must be of type <type>. Received <value>'.
// h2lean validates the same four options in ClientHttp2Session.request() before
// it reserves a stream, so the differential case compares the whole 24-cell
// verdict table. h2lean ignores the priority values (RFC 9113 removed priority
// signalling); only the type checks are ported.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const nodeHttp2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

const optionsToTest = {
  endStream: 'boolean',
  parent: 'number',
  exclusive: 'boolean',
  silent: 'boolean'
};
const types = {
  boolean: true,
  function: () => {},
  number: 1,
  object: {},
  array: [],
  null: null,
  symbol: Symbol('test')
};

function once(emitter, name) {
  return new Promise((resolve) => emitter.once(name, resolve));
}

function withTimeout(promise, ms, label) {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error(`timeout: ${label}`)), ms);
    timer.unref();
    promise.then(resolve, reject);
  });
}

async function optionErrorsArm(clientLib) {
  const srv = nodeHttp2.createServer();
  srv.on('error', () => {});
  srv.on('sessionError', () => {});
  const port = await listen(srv);
  const client = clientLib.connect(`http://127.0.0.1:${port}`);
  client.on('error', () => {});
  try {
    await withTimeout(once(client, 'connect'), 6000, 'client connect');
    const facts = {};
    for (const [option, correctType] of Object.entries(optionsToTest)) {
      facts[option] = {};
      for (const [type, value] of Object.entries(types)) {
        if (type === correctType) {
          continue;
        }
        try {
          const req = client.request({
            ':method': 'CONNECT',
            ':authority': `127.0.0.1:${port}`
          }, { [option]: value });
          req.on('error', () => {});
          req.destroy();
          facts[option][type] = 'no-throw';
        } catch (err) {
          facts[option][type] = `${err.name}/${err.code}`;
        }
      }
    }
    return facts;
  } finally {
    client.destroy();
    for (const session of srv.sessions || []) {
      session.destroy();
    }
    await closeServer(srv);
  }
}

const nodeFacts = {};
for (const [option, correctType] of Object.entries(optionsToTest)) {
  nodeFacts[option] = {};
  for (const type of Object.keys(types)) {
    if (type !== correctType) {
      nodeFacts[option][type] = 'TypeError/ERR_INVALID_ARG_TYPE';
    }
  }
}

test('upstream: node rejects every wrong-typed request option', async () => {
  const measured = await optionErrorsArm(nodeHttp2);
  assert.deepStrictEqual(measured, nodeFacts, 'read off the running v26.12.1 binary');
});

test('upstream: h2lean rejects every wrong-typed request option', async () => {
  const measured = await optionErrorsArm(h2lean);
  assert.deepStrictEqual(measured, nodeFacts,
    'differential: h2lean throws the same 24 type verdicts as node');
});

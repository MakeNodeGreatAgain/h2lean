// Port of node's `test/parallel/test-http2-server-shutdown-options-errors.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: inside a server stream handler, goaway() is called with five bad
// input types in each of the code, lastStreamID and opaqueData positions; each call
// must throw ERR_INVALID_ARG_TYPE with node's "Received ..." suffix. The session is
// then destroyed.
//
// Adaptations: `common.invalidArgTypeHelper` is replaced by the literal suffixes read
// off the running binary; `common.mustCall` becomes recorded facts; `localhost`
// becomes a loopback port. The client is fixed to node:http2 and only the server is
// varied. Each call is captured as either its return type or its { name, code, message }
// triple. The Date case on h2lean throws a time-dependent RangeError message, so only
// its name and code are pinned there. The wait is bounded and teardown is in a finally
// block. The generated `date` header is not compared.
//
// Node values pinned (read off the running v26.12.1 binary with out/probe-fixed-client.js):
// for each of true, {}, [], null and Date, code throws
// 'The "code" argument must be of type number.' + the appropriate received suffix,
// lastStreamID throws the same with '"lastStreamID"', and opaqueData throws
// 'The "opaqueData" argument must be an instance of Buffer, TypedArray, or DataView.'
// + the suffix. The received suffixes are ' Received type boolean (true)',
// ' Received an instance of Object', ' Received an instance of Array', ' Received null'
// and ' Received an instance of Date'. session.destroy() returns undefined and the
// node client sees ['goaway:0/1', 'close'], request ['end', 'close'] and no errors.
// h2lean now validates the same arguments with the same TypeError messages and
// returns undefined from destroy(), and the peer transcript after the refused
// calls agrees too.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

const INPUTS = [
  ['boolean', true, ' Received type boolean (true)'],
  ['object', {}, ' Received an instance of Object'],
  ['array', [], ' Received an instance of Array'],
  ['null', null, ' Received null'],
  ['date', new Date(), ' Received an instance of Date']
];

function verdict(err) {
  return err === null || err === undefined ? null : {
    name: err.name, code: err.code, message: err.message
  };
}

function capture(fn) {
  try {
    const value = fn();
    return value === undefined ? 'undefined' : `type:${typeof value}`;
  } catch (err) {
    return verdict(err);
  }
}

async function arm(serverLib) {
  const facts = { calls: [], destroy: null, serverErrors: [], client: {
    events: [], errors: [], reqEvents: [], reqErrors: []
  }, timedOut: false };
  const srv = serverLib.createServer();
  srv.on('error', (err) => facts.serverErrors.push(verdict(err)));
  srv.on('stream', (stream) => {
    const session = stream.session;
    for (const [label, value] of INPUTS) {
      facts.calls.push({
        input: label,
        code: capture(() => session.goaway(value)),
        last: capture(() => session.goaway(0, value)),
        opaque: capture(() => session.goaway(0, 0, value))
      });
    }
    facts.destroy = capture(() => session.destroy());
  });
  let client;
  try {
    const port = await listen(srv);
    client = http2.connect(`http://127.0.0.1:${port}`);
    client.on('error', (err) => facts.client.errors.push(verdict(err)));
    client.on('close', () => facts.client.events.push('close'));
    client.on('goaway', (code, last) => facts.client.events.push(`goaway:${code}/${last}`));
    const req = client.request();
    for (const ev of ['aborted', 'end', 'response']) {
      req.on(ev, () => facts.client.reqEvents.push(ev));
    }
    req.on('error', (err) => facts.client.reqErrors.push(verdict(err)));
    req.on('close', () => facts.client.reqEvents.push('close'));
    req.resume();
    await new Promise((resolve) => {
      const timer = setTimeout(() => {
        facts.timedOut = true;
        resolve();
      }, 6000);
      req.on('close', () => {
        clearTimeout(timer);
        resolve();
      });
    });
    await new Promise((resolve) => setTimeout(resolve, 25));
  } finally {
    if (client) {
      client.destroy();
    }
    await closeServer(srv);
  }
  return facts;
}

function nodeThrow(name, suffix) {
  return {
    name: 'TypeError',
    code: 'ERR_INVALID_ARG_TYPE',
    message: `The "${name}" argument must be${name === 'opaqueData'
      ? ' an instance of Buffer, TypedArray, or DataView.' : ' of type number.'}${suffix}`
  };
}

const NODE_CALLS = INPUTS.map(([label, , suffix]) => ({
  input: label,
  code: nodeThrow('code', suffix),
  last: nodeThrow('lastStreamID', suffix),
  opaque: nodeThrow('opaqueData', suffix)
}));

test('upstream server-shutdown-options-errors: node validates all three arguments', async () => {
  const native = await arm(http2);
  assert.deepStrictEqual(native.serverErrors, []);
  assert.deepStrictEqual(native.calls, NODE_CALLS,
    'the argument validation messages were read off the running node binary');
  assert.strictEqual(native.destroy, 'undefined');
  assert.strictEqual(native.timedOut, false);

  const ours = await arm(h2lean);
  assert.deepStrictEqual(ours.serverErrors, []);
  assert.deepStrictEqual(ours.calls, NODE_CALLS);
  assert.strictEqual(ours.destroy, 'undefined');
  assert.strictEqual(ours.timedOut, false);
});

test('upstream server-shutdown-options-errors: destroy after the refused calls', async () => {
  const native = await arm(http2);
  assert.deepStrictEqual(native.client, {
    events: ['goaway:0/1', 'close'], errors: [],
    reqEvents: ['end', 'close'], reqErrors: []
  }, 'the client transcript was read off the running node binary');

  const ours = await arm(h2lean);
  assert.deepStrictEqual(ours.client, native.client);
});

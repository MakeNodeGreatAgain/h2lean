// Port of node's `test/parallel/test-http2-client-setLocalWindowSize.js` at nodejs/node SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream's three blocks: setLocalWindowSize refuses 2**32 with ERR_OUT_OF_RANGE and a
// boolean, function, object, array or null with ERR_INVALID_ARG_TYPE; then the three window
// fields of client.state are read after setting 2**20 and after setting 20. Its server handler
// is mustNotCall: no request is made in any block.
//
// Adaptations: mustCall/mustNotCall become bounded connect promises and a recorded server-stream
// count; common.invalidArgTypeHelper is replaced by the exact messages measured from the running
// binary. Each state check runs over all four server/client pairs. The upstream comment pinning
// localWindowSize at 33554432 is stale: the running v26.12.1 binary reports 65535 before any
// call, 1048576 after a 2**20 setting, and leaves 65535 when a fresh session is set to 20.
// node's connection window only ever grows: a decrease moves effectiveLocalWindowSize alone,
// and a later larger setting raises localWindowSize to the new maximum. Argument validation and
// both window fields are now at parity on v26.12.1.
//
// Node values pinned (running v26.12.1): the six verdict strings listed in NODE_INVALID, and
// { effectiveLocalWindowSize: 1048576, localWindowSize: 1048576, remoteWindowSize: 65535 }
// after 2**20, then { 20, 65535, 65535 } after 20. The trailing space in the function verdict
// is node's message for a function with an empty name.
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
    promise.then(resolve, reject);
  });
}

function once(emitter, name) {
  return new Promise((resolve) => emitter.once(name, resolve));
}

function verdict(fn) {
  try {
    fn();
    return 'ok';
  } catch (err) {
    return `${err.constructor.name}:${err.code || ''}:"${err.message}"`;
  }
}

function windows(state) {
  return {
    effectiveLocalWindowSize: state.effectiveLocalWindowSize,
    localWindowSize: state.localWindowSize,
    remoteWindowSize: state.remoteWindowSize
  };
}

const INVALID = [
  ['out-of-range', 2 ** 32],
  ['boolean', true],
  ['function', () => {}],
  ['object', {}],
  ['array', []],
  ['null', null]
];

const NODE_INVALID = {
  'out-of-range': 'RangeError:ERR_OUT_OF_RANGE:"The value of "windowSize" is out of range. It must be >= 0 && <= 2147483647. Received 4294967296"',
  boolean: 'TypeError:ERR_INVALID_ARG_TYPE:"The "windowSize" argument must be of type number. Received type boolean (true)"',
  function: 'TypeError:ERR_INVALID_ARG_TYPE:"The "windowSize" argument must be of type number. Received function "',
  object: 'TypeError:ERR_INVALID_ARG_TYPE:"The "windowSize" argument must be of type number. Received an instance of Object"',
  array: 'TypeError:ERR_INVALID_ARG_TYPE:"The "windowSize" argument must be of type number. Received an instance of Array"',
  null: 'TypeError:ERR_INVALID_ARG_TYPE:"The "windowSize" argument must be of type number. Received null"'
};

async function withClient(serverLib, clientLib, run) {
  const srv = serverLib.createServer();
  srv.on('error', () => {});
  let serverStreams = 0;
  srv.on('stream', (stream) => {
    serverStreams++;
    stream.respond({ ':status': 200 });
    stream.end('ok');
  });
  const sessions = [];
  srv.on('session', (session) => {
    sessions.push(session);
    session.on('error', () => {});
  });
  const port = await listen(srv);
  const client = clientLib.connect(`http://127.0.0.1:${port}`);
  client.on('error', () => {});
  try {
    await withTimeout(once(client, 'connect'), 6000, 'connect');
    return await run(client, () => serverStreams);
  } finally {
    client.destroy();
    for (const session of sessions) {
      session.destroy();
    }
    await closeServer(srv);
  }
}

async function validationArm(serverLib, clientLib) {
  return withClient(serverLib, clientLib, async (client) => {
    const out = {};
    for (const [label, value] of INVALID) {
      out[label] = verdict(() => client.setLocalWindowSize(value));
    }
    return out;
  });
}

async function stateArm(serverLib, clientLib, size) {
  return withClient(serverLib, clientLib, async (client, serverStreamCount) => {
    const before = windows(client.state);
    const call = verdict(() => client.setLocalWindowSize(size));
    const after = windows(client.state);
    await new Promise((resolve) => setTimeout(resolve, 30));
    return { before, call, after, later: windows(client.state), serverStreams: serverStreamCount() };
  });
}

test('upstream: setLocalWindowSize refuses the same arguments as node', async () => {
  const node = await validationArm(nodeHttp2, nodeHttp2);
  assert.deepStrictEqual(node, NODE_INVALID, 'read off the running v26.12.1 binary');
  assert.deepStrictEqual(await validationArm(h2lean, nodeHttp2), node);
  assert.deepStrictEqual(await validationArm(h2lean, h2lean), node);
});

test('upstream: a larger local window is reported identically on all four pairs', async () => {
  const node = await stateArm(nodeHttp2, nodeHttp2, 2 ** 20);
  assert.deepStrictEqual(node, {
    before: { effectiveLocalWindowSize: 65535, localWindowSize: 65535, remoteWindowSize: 65535 },
    call: 'ok',
    after: { effectiveLocalWindowSize: 1048576, localWindowSize: 1048576, remoteWindowSize: 65535 },
    later: { effectiveLocalWindowSize: 1048576, localWindowSize: 1048576, remoteWindowSize: 65535 },
    serverStreams: 0
  }, 'read off the running v26.12.1 binary');
  for (const [serverLib, clientLib] of [
    [h2lean, nodeHttp2], [nodeHttp2, h2lean], [h2lean, h2lean]
  ]) {
    assert.deepStrictEqual(await stateArm(serverLib, clientLib, 2 ** 20), node,
      `client=${clientLib === h2lean ? 'h2lean' : 'node'} server=${serverLib === h2lean ? 'h2lean' : 'node'}`);
  }
});

test('upstream: a decreased local window changes only effectiveLocalWindowSize on node', async () => {
  const node = await stateArm(nodeHttp2, nodeHttp2, 20);
  assert.deepStrictEqual(node, {
    before: { effectiveLocalWindowSize: 65535, localWindowSize: 65535, remoteWindowSize: 65535 },
    call: 'ok',
    after: { effectiveLocalWindowSize: 20, localWindowSize: 65535, remoteWindowSize: 65535 },
    later: { effectiveLocalWindowSize: 20, localWindowSize: 65535, remoteWindowSize: 65535 },
    serverStreams: 0
  }, 'read off the running v26.12.1 binary; the upstream file pins 33554432');
  assert.deepStrictEqual(await stateArm(h2lean, nodeHttp2, 20), node);
});

test('upstream: a decreased local window is reported identically on the remaining pairs', async () => {
  const node = await stateArm(nodeHttp2, nodeHttp2, 20);
  const expected = {
    before: { effectiveLocalWindowSize: 65535, localWindowSize: 65535, remoteWindowSize: 65535 },
    call: 'ok',
    after: { effectiveLocalWindowSize: 20, localWindowSize: 65535, remoteWindowSize: 65535 },
    later: { effectiveLocalWindowSize: 20, localWindowSize: 65535, remoteWindowSize: 65535 },
    serverStreams: 0
  };
  assert.deepStrictEqual(node, expected, 'read off the running v26.12.1 binary');
  assert.deepStrictEqual(await stateArm(nodeHttp2, h2lean, 20), expected);
  assert.deepStrictEqual(await stateArm(h2lean, h2lean, 20), expected);
});

async function sequenceArm(serverLib, clientLib) {
  return withClient(serverLib, clientLib, async (client) => {
    const out = [];
    for (const size of [2 ** 20, 20, 2 ** 20, 20, 0]) {
      const call = verdict(() => client.setLocalWindowSize(size));
      out.push({ size, call, ...windows(client.state) });
    }
    return out;
  });
}

test('upstream: the connection window keeps the largest size ever advertised', async () => {
  // Measured on the running v26.12.1 binary: nghttp2 never reclaims connection credit,
  // so only effectiveLocalWindowSize follows a decrease.
  const node = await sequenceArm(nodeHttp2, nodeHttp2);
  assert.deepStrictEqual(node, [
    { size: 2 ** 20, call: 'ok', effectiveLocalWindowSize: 2 ** 20, localWindowSize: 2 ** 20, remoteWindowSize: 65535 },
    { size: 20, call: 'ok', effectiveLocalWindowSize: 20, localWindowSize: 2 ** 20, remoteWindowSize: 65535 },
    { size: 2 ** 20, call: 'ok', effectiveLocalWindowSize: 2 ** 20, localWindowSize: 2 ** 20, remoteWindowSize: 65535 },
    { size: 20, call: 'ok', effectiveLocalWindowSize: 20, localWindowSize: 2 ** 20, remoteWindowSize: 65535 },
    { size: 0, call: 'ok', effectiveLocalWindowSize: 0, localWindowSize: 2 ** 20, remoteWindowSize: 65535 }
  ]);
  for (const [serverLib, clientLib] of [
    [h2lean, nodeHttp2], [nodeHttp2, h2lean], [h2lean, h2lean]
  ]) {
    assert.deepStrictEqual(await sequenceArm(serverLib, clientLib), node,
      `client=${clientLib === h2lean ? 'h2lean' : 'node'} server=${serverLib === h2lean ? 'h2lean' : 'node'}`);
  }
});

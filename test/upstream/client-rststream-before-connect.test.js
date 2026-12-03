// Port of node's `test/parallel/test-http2-client-rststream-before-connect.js` at nodejs/node SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: a request is created before the socket connects and closed locally
// with RST_STREAM(PROTOCOL_ERROR). It checks the code/callback validators, that the first
// close takes effect and a second one is a no-op, that the peer sees a stream error, and
// that no response is delivered. Upstream's `_destroy` override becomes an observable
// check of `destroyed` at 'close'; mustCall/mustNotCall become captured events.
//
// Adaptations: the validation errors are recorded as name/code/message triples, all waits
// are bounded and both ends are destroyed in finally. An h2lean server paired with node's
// client reproduces the node transcript exactly, so that pair is asserted against it.
//
// Node values pinned from the running v26.12.1 binary: close(2^32) throws
// RangeError/ERR_OUT_OF_RANGE "The value of \"code\" is out of range. It must be >= 0 &&
// <= 4294967295. Received 4294967296"; each non-function callback throws
// TypeError/ERR_INVALID_ARG_TYPE with node's specType() suffix; closed is false until the
// first valid close, the callback runs once, and at 'close' destroyed/rstCode/closed are
// true/1/true. Both sides report ERR_HTTP2_STREAM_ERROR "Stream closed with error code
// NGHTTP2_PROTOCOL_ERROR"; the server sees ['stream', 'error', 'close'] and the client
// ['end', 'error', 'close'] with no response. Upstream's mustNotCall('end') is stale: the
// running binary delivers the EOF as 'end' after the reset.
//
// The validator classes are the node ones (TypeError/ERR_INVALID_ARG_TYPE,
// RangeError/ERR_OUT_OF_RANGE) with the same codes and messages; the wire, events
// and code after an early close are at parity with node.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const net = require('node:net');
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
const STREAM_ERROR = {
  name: 'Error', code: 'ERR_HTTP2_STREAM_ERROR',
  message: 'Stream closed with error code NGHTTP2_PROTOCOL_ERROR'
};
const CALLBACK_SUFFIXES = [
  'type boolean (true)', 'type number (1)', 'an instance of Object',
  'an instance of Array', 'null', "type string ('test')"
];
async function resetArm(serverLib, clientLib) {
  const facts = {
    throws: [], closedAfterRange: null, closedAfterBadCallbacks: null,
    closedAfterClose: null, callbackCalls: 0, closeState: null,
    clientEvents: [], clientErrors: [], serverEvents: [], serverErrors: [],
    responses: 0, ends: 0
  };
  const srv = serverLib.createServer();
  srv.on('error', (err) => facts.serverErrors.push({ name: err.name, code: err.code, message: err.message }));
  let client = null;
  try {
    await listen(srv);
    client = clientLib.connect(`http://127.0.0.1:${srv.address().port}`);
    client.on('error', () => {});
    const req = client.request();
    const capture = (fn) => {
      try {
        fn();
        facts.throws.push(null);
      } catch (err) {
        facts.throws.push({ name: err.name, code: err.code, message: err.message });
      }
    };
    capture(() => req.close(2 ** 32));
    facts.closedAfterRange = req.closed;
    for (const value of [true, 1, {}, [], null, 'test']) {
      capture(() => req.close(1, value));
    }
    facts.closedAfterBadCallbacks = req.closed;
    req.close(1, () => {
      facts.callbackCalls++;
    });
    facts.closedAfterClose = req.closed;
    req.close(2);
    const closed = new Promise((resolve) => req.once('close', () => resolve({
      destroyed: req.destroyed, rstCode: req.rstCode, closed: req.closed
    })));
    srv.on('stream', (stream) => {
      facts.serverEvents.push('stream');
      stream.on('error', (err) => {
        facts.serverEvents.push('error');
        facts.serverErrors.push({ name: err.name, code: err.code, message: err.message });
      });
      stream.once('close', () => facts.serverEvents.push('close'));
    });
    req.on('error', (err) => {
      facts.clientEvents.push('error');
      facts.clientErrors.push({ name: err.name, code: err.code, message: err.message });
    });
    req.on('response', () => {
      facts.clientEvents.push('response');
      facts.responses++;
    });
    req.on('end', () => {
      facts.clientEvents.push('end');
      facts.ends++;
    });
    req.on('close', () => facts.clientEvents.push('close'));
    req.resume();
    req.end();
    facts.closeState = await withTimeout(closed, 6000, 'request close');
    // A peer that never opened a stream has no terminal event of its own; a short grace
    // lets node's error/close land before the snapshot without making the wait unbounded.
    await new Promise((resolve) => setTimeout(resolve, 100));
  } finally {
    if (client !== null) {
      client.destroy();
    }
    for (const session of srv.sessions || []) {
      session.destroy();
    }
    await closeServer(srv);
  }
  return facts;
}
const NODE_WIRE = [
  // SETTINGS
  { type: 4, flags: 0, sid: 0 },
  // HEADERS | END_STREAM
  { type: 1, flags: 5, sid: 1 },
  // RST_STREAM(PROTOCOL_ERROR)
  { type: 3, flags: 0, sid: 1, code: 1 }
];

async function wireArm(clientLib) {
  // Read frame headers off a raw peer so the HEADERS / RST order is observable, not
  // inferred from the server's events. The transcript ends on the terminal reset.
  const frames = [];
  let sock = null;
  let client = null;
  let terminal = null;
  const settled = new Promise((resolve) => {
    terminal = resolve;
  });
  const srv = net.createServer((s) => {
    sock = s;
    let pending = Buffer.alloc(0);
    let prefaceDone = false;
    s.on('data', (chunk) => {
      pending = Buffer.concat([pending, chunk]);
      if (!prefaceDone) {
        if (pending.length < 24) {
          return;
        }
        pending = pending.subarray(24);
        prefaceDone = true;
      }
      for (;;) {
        if (pending.length < 9) {
          return;
        }
        const len = pending.readUIntBE(0, 3);
        if (pending.length < 9 + len) {
          return;
        }
        const type = pending[3];
        const frame = { type, flags: pending[4], sid: pending.readUInt32BE(5) & 0x7fffffff };
        if (type === 3) {
          frame.code = pending.readUInt32BE(9);
        }
        frames.push(frame);
        pending = pending.subarray(9 + len);
        if (type === 3) {
          terminal();
          return;
        }
      }
    });
  });
  srv.on('error', () => {});
  try {
    await new Promise((resolve, reject) => {
      srv.once('error', reject);
      srv.listen(0, '127.0.0.1', resolve);
    });
    client = clientLib.connect(`http://127.0.0.1:${srv.address().port}`);
    client.on('error', () => {});
    const req = client.request();
    req.on('error', () => {});
    req.close(1);
    req.end();
    await withTimeout(settled, 6000, 'early-close wire');
    return frames;
  } finally {
    if (client !== null) {
      client.destroy();
    }
    if (sock !== null) {
      sock.destroy();
    }
    await new Promise((resolve) => srv.close(resolve));
  }
}

const NODE_THROWS = [
  {
    name: 'RangeError', code: 'ERR_OUT_OF_RANGE',
    message: 'The value of "code" is out of range. It must be >= 0 && <= 4294967295. Received 4294967296'
  },
  ...CALLBACK_SUFFIXES.map((suffix) => ({
    name: 'TypeError', code: 'ERR_INVALID_ARG_TYPE',
    message: `The "callback" argument must be of type function. Received ${suffix}`
  }))
];
const NODE_RESET = {
  throws: NODE_THROWS, closedAfterRange: false, closedAfterBadCallbacks: false,
  closedAfterClose: true, callbackCalls: 1,
  closeState: { destroyed: true, rstCode: 1, closed: true },
  clientEvents: ['end', 'error', 'close'], clientErrors: [STREAM_ERROR],
  serverEvents: ['stream', 'error', 'close'], serverErrors: [STREAM_ERROR],
  responses: 0, ends: 1
};
test('upstream: a local RST before connect is reported on both ends', async () => {
  assert.deepStrictEqual(await resetArm(nodeHttp2, nodeHttp2), NODE_RESET);
  assert.deepStrictEqual(await resetArm(h2lean, nodeHttp2), NODE_RESET,
    'an h2lean server paired with node\'s client matches the measured node transcript');
});
test('upstream: an h2lean client sends HEADERS then RST_STREAM before connect', async () => {
  assert.deepStrictEqual(await resetArm(nodeHttp2, h2lean), NODE_RESET,
    'the validator verdicts, wire, events and final code match node');
  assert.deepStrictEqual(await resetArm(h2lean, h2lean), NODE_RESET);
});

test('upstream: an early close puts HEADERS then RST_STREAM on the wire', async () => {
  assert.deepStrictEqual(await wireArm(nodeHttp2), NODE_WIRE,
    'read off the running v26.12.1 binary');
  assert.deepStrictEqual(await wireArm(h2lean), NODE_WIRE);
});

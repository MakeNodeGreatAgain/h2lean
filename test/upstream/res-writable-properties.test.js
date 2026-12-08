// Port of node's `test/parallel/test-http2-res-writable-properties.js` at
// nodejs/node SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: a compat handler checks the response's writable surface
// against the wrapped stream and the request socket: writableHighWaterMark,
// writableObjectMode, writableNeedDrain and writableLength before and after
// writes, plus writableLength/writableFinished in the 'finish' callback.
//
// Adaptations: `common.mustCall` is replaced by recorded facts, the fixture-free
// socket is the real loopback one, and cleanup is explicit in a finally block
// with error sinks and a bounded wait. The generated `date` header is not part
// of the comparison. The probe is out/probe-upstream-ten.js (mode writable).
//
// Node values pinned (read off the running v26.12.1 binary): response and
// socket writableHighWaterMark are both 65536 (16384 below 22, see
// test/node-version.js STREAM_HWM_64K); writableObjectMode and the wrapped
// stream's are false; writableNeedDrain is false before and after the writes
// and agrees with the stream's; writableLength is 0 initially, stays 0 after
// write(''), becomes 3 after write('asd'), and returns to 0 at 'finish' with
// writableFinished true. h2lean now agrees on every property, including
// writableObjectMode and the queued-write length.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');
const { NODE_MAJOR, STREAM_HWM_64K } = require('../node-version');

async function arm(impl) {
  const facts = { errors: [] };
  const srv = impl.createServer((req, res) => {
    req.resume();
    res.on('error', () => {});
    facts.hwm = res.writableHighWaterMark;
    facts.socketHwm = req.socket && req.socket.writableHighWaterMark;
    facts.objectMode = res.writableObjectMode;
    facts.streamPresent = !!res.stream;
    facts.streamObjectMode = res.stream ? res.stream.writableObjectMode : 'absent';
    facts.needDrainInitial = res.writableNeedDrain;
    facts.streamNeedDrainInitial = res.stream ? res.stream.writableNeedDrain : 'absent';
    facts.lengthInitial = res.writableLength;
    res.write('');
    facts.lengthAfterEmpty = res.writableLength;
    res.write('asd');
    facts.lengthAfterAsd = res.writableLength;
    facts.needDrainAfter = res.writableNeedDrain;
    facts.streamNeedDrainAfter = res.stream ? res.stream.writableNeedDrain : 'absent';
    res.on('finish', () => {
      facts.lengthAtFinish = res.writableLength;
      facts.finished = res.writableFinished;
    });
    res.end();
  });
  srv.on('error', (err) => facts.errors.push(`server:${err.code || err.message}`));
  let client;
  try {
    const port = await listen(srv);
    client = impl.connect(`http://127.0.0.1:${port}`);
    client.on('error', (err) => facts.errors.push(`client:${err.code || err.message}`));
    await new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error('timeout: writable properties')), 4000);
      const req = client.request();
      req.on('data', () => {});
      req.on('end', () => {
        clearTimeout(timer);
        resolve();
      });
      req.on('error', () => {});
    });
    return facts;
  } finally {
    if (client) {
      client.destroy();
    }
    await closeServer(srv);
  }
}

test('upstream res writable properties: highWaterMark, drain and length', async () => {
  const native = await arm(http2);
  const ours = await arm(h2lean);
  const hwm = STREAM_HWM_64K ? 65536 : 16384;
  const expected = {
    hwm,
    socketHwm: hwm,
    objectMode: false,
    streamPresent: true,
    streamObjectMode: false,
    needDrainInitial: false,
    streamNeedDrainInitial: false,
    lengthInitial: 0,
    lengthAfterEmpty: 0,
    lengthAfterAsd: 3,
    needDrainAfter: false,
    streamNeedDrainAfter: false,
    lengthAtFinish: 0,
    finished: true,
    errors: []
  };
  // Measured on 22.23.5: the native response leaves writableObjectMode and both
  // writableNeedDrain facts undefined; 24/26 report false. Only the node arm is gated.
  const nativeExpected = NODE_MAJOR >= 24 ? expected : {
    ...expected, objectMode: undefined, needDrainInitial: undefined, needDrainAfter: undefined
  };
  assert.deepStrictEqual(native, nativeExpected,
    'the writable properties were read off the running node binary');

  // The surface facts that agree on both stacks.
  assert.strictEqual(ours.hwm, native.hwm);
  assert.strictEqual(ours.socketHwm, native.socketHwm);
  assert.strictEqual(ours.streamPresent, true);
  assert.strictEqual(ours.streamObjectMode, false);
  assert.strictEqual(ours.needDrainInitial, false);
  assert.strictEqual(ours.streamNeedDrainInitial, false);
  assert.strictEqual(ours.lengthInitial, 0);
  assert.strictEqual(ours.lengthAfterEmpty, 0);
  assert.strictEqual(ours.needDrainAfter, false);
  assert.strictEqual(ours.streamNeedDrainAfter, false);
  assert.strictEqual(ours.lengthAtFinish, 0);
  assert.strictEqual(ours.finished, true);
  assert.deepStrictEqual(ours.errors, []);

  if (NODE_MAJOR >= 24) {
    assert.strictEqual(ours.objectMode, native.objectMode);
  } else {
    // v22's native arm reports undefined here; h2lean's false is pinned on every major.
    assert.strictEqual(ours.objectMode, false);
  }
  assert.strictEqual(ours.lengthAfterAsd, native.lengthAfterAsd);
});

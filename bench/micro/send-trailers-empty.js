// The copy an empty trailers map used to pay for, at the granularity sendTrailers()
// acts on. Both arms call the real method on the same stream fixture; only the map
// identity differs, so the compat arm takes the new shortcut and the raw arm takes
// the old Object.assign path. Interleaved rounds keep a drifting allocation rate
// from being read as a difference between the two.
//
//   node bench/micro/send-trailers-empty.js
'use strict';
const { Http2ServerStream } = require('../../lib/server/Http2ServerStream');
const { ST_OPEN } = require('../../lib/frames');

const stream = Object.create(Http2ServerStream.prototype);
stream._destroyed = false;
stream._state = { state: ST_OPEN };
stream._closedFlag = false;
stream._trailersReady = true;
stream._queued = null;
stream._esStaged = false;
stream._waitForTrailers = false;
stream.id = 1;
stream.session = { _padding: 0, sendData: () => {} };
stream._endLocalSide = () => {};

// The exact shape compat builds: this._trailers = { __proto__: null }.
const trailers = { __proto__: null };
const compat = { _trailers: trailers };

function call(n) {
  for (let i = 0; i < n; i++) {
    stream.sentTrailers = undefined;
    stream.sendTrailers(trailers);
  }
}
function time(fn, n) {
  const t0 = process.hrtime.bigint();
  fn(n);
  const t1 = process.hrtime.bigint();
  return Number(t1 - t0) / n;
}

const N = 300000;
const oldArm = [];
const newArm = [];
for (let r = 0; r < 6; r++) {
  // ABBA: the two orders alternate so a one-way drift cannot favour either arm
  const order = r % 2 === 0
    ? [['old', undefined, oldArm], ['new', compat, newArm],
      ['new', compat, newArm], ['old', undefined, oldArm]]
    : [['new', compat, newArm], ['old', undefined, oldArm],
      ['old', undefined, oldArm], ['new', compat, newArm]];
  for (const [, response, sink] of order) {
    stream._response = response;
    for (let i = 0; i < N / 10; i++) {
      call(1);
    }
    sink.push(time(call, N));
  }
}
function report(name, ns) {
  ns.sort((a, b) => a - b);
  console.log(`${name.padEnd(44)} median ${ns[ns.length >> 1].toFixed(1)} ns/op  ` +
    `min ${ns[0].toFixed(1)} max ${ns[ns.length - 1].toFixed(1)}`);
}
report('old: sendTrailers(empty), Object.assign', oldArm);
report('new: sendTrailers(empty), fresh literal', newArm);

// The two lines being changed, standalone, in the same interleaved order.
const assign = [];
const literal = [];
function doAssign(n) {
  for (let i = 0; i < n; i++) {
    globalThis.sink = Object.assign({ __proto__: null }, trailers);
  }
}
function doLiteral(n) {
  for (let i = 0; i < n; i++) {
    globalThis.sink = { __proto__: null };
  }
}
for (let r = 0; r < 6; r++) {
  const order = r % 2 === 0
    ? [[doAssign, assign], [doLiteral, literal], [doLiteral, literal], [doAssign, assign]]
    : [[doLiteral, literal], [doAssign, assign], [doAssign, assign], [doLiteral, literal]];
  for (const [fn, sink] of order) {
    for (let i = 0; i < N / 10; i++) {
      fn(1);
    }
    sink.push(time(fn, N));
  }
}
report('Object.assign({__proto__:null}, empty map)', assign);
report('fresh { __proto__: null }', literal);

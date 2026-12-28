// Microbench: three compat read-path candidates, paired arms, fresh child per arm.
// Run: node bench/micro/micro-p7-compat.js <label>   (the launcher runs it 6x ABBA)
//   data     — attach the 'data' listener in _read today vs skip it once EOF is in
//   trailers — eager `this._trailers = {}` + `this._rawTrailers = []` per request
//              vs a lazy getter that builds once on first read
//   flow     — pause()/resume() through the Readable 'pause'/'resume' event
//              (emit + one listener) vs a direct forward to the stream
//   calib    — calibration: both arms identical code
'use strict';
const { EventEmitter } = require('node:events');

const N = 1e6;
const label = process.argv[2] || '';
const which = process.argv[3] || '';

function bench(fn) {
  fn(); // warm
  const t0 = process.hrtime.bigint();
  fn();
  const t1 = process.hrtime.bigint();
  return Number(t1 - t0) / N; // ns per op
}

const stream = new EventEmitter();
stream.destroyed = false;
stream.resume = () => {};
function onRequestData() {}

// data arm A: today's shape in _read() (listenerCount check + on() attach)
function dataA() {
  for (let i = 0; i < N; i++) {
    if (stream.listenerCount('data') === 0) {
      stream.on('data', onRequestData);
    } else {
      stream.resume();
    }
    if (i % 2 === 0) {
      stream.removeListener('data', onRequestData);
    } // keep count 0
  }
}
// data arm B: skip when the stream already ended (GET: EOF before the first _read)
function dataB() {
  let ended = false;
  for (let i = 0; i < N; i++) {
    if (!ended) {
      if (stream.listenerCount('data') === 0) {
        stream.on('data', onRequestData);
      } else {
        stream.resume();
      }
      if (i % 2 === 0) {
        stream.removeListener('data', onRequestData);
      }
    }
    if (i === 0) {
      ended = true;
    }
  }
}

// trailers: a request object shape; A allocates eagerly, B lazily
function trailersA() {
  let s = 0;
  for (let i = 0; i < N; i++) {
    const trailers = {};
    const rawTrailers = [];
    rawTrailers.push('x', 'y');
    s += trailers.x !== undefined ? 1 : 0;
  }
  return s;
}
function trailersB() {
  let s = 0;
  for (let i = 0; i < N; i++) {
    let t = null;
    let r = null;
    if (i % 3 === 0) { // only 1 in 3 requests ever reads trailers
      t = {};
      r = [];
      r.push('x', 'y');
    }
    s += (t && t.x !== undefined) || (r && r.length) ? 1 : 0;
  }
  return s;
}

// flow: event dispatch vs direct forward
const req = new EventEmitter();
req.on('pause', function onRequestPause() {
  const st = this._stream;
  if (!this._closed && st !== undefined && !st.destroyed) {
    st.readStop();
  }
});
req._stream = { readStop() {} };
function flowA() {
  for (let i = 0; i < N; i++) {
    req.emit('pause');
  }
}
function flowB() {
  const st = req._stream;
  for (let i = 0; i < N; i++) {
    if (!req._closed && st !== undefined && !st.destroyed) {
      st.readStop();
    }
  }
}

// calibration: identical code both arms
function calib() {
  let s = 0;
  for (let i = 0; i < N; i++) {
    s += (i & 1023) === 0 ? 1 : 0;
  }
  return s;
}

const arms = {
  data: [dataA, dataB],
  trailers: [trailersA, trailersB],
  flow: [flowA, flowB],
  calib: [calib, calib]
};

const pair = arms[which];
if (!pair) {
  console.error('which? data|trailers|flow|calib');
  process.exit(1);
}
const idx = label === 'B' ? 1 : 0;
console.log(`${which} ${label} ${bench(pair[idx]).toFixed(1)} ns/op`);

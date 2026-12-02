'use strict';
// What is the ceiling of the "reuse stream instances instead of constructing
// them" idea? The proposal (bench/micro scratch): park spent Http2ServerStream
// instances in a WeakRef pool and _reset() them at open, instead of running
// `new Http2ServerStream(session, sid)` per stream (lib/server/Http2ServerSession.js accept path).
//
// A _reset() cannot re-run `super()`: node's Stream constructor builds
// _readableState/_writableState, which are not exported and hold the inbound
// buffer lists -- reusing one across requests hands stream N's parked bytes to
// stream N+1. The best possible reset therefore allocates a throwaway base
// Stream per reuse and copies its two state objects over, then rewrites every
// own field the constructor sets. That arm below is the OPTIMISTIC ceiling: it
// carries no pool lookup (a WeakRef deref + validity check would only add cost)
// and misses nothing that the real constructor does.
//
// Arms, identical call shapes, ABBA:
//   base   -- `new Stream()` per op: what the machinery halves cost alone
//   ctor   -- `new Http2ServerStream(session, sid)` per op: the shipped path
//   reset  -- one retained instance, rebuilt per op: throwaway base + copy +
//             the full constructor field list rewritten
// The delta ctor - reset is the most the idea can save per request; the delta
// ctor - base is what h2lean's own field list adds on top of node's machinery.
//
// GC pressure is counted with PerformanceObserver ('gc'), the item 38 method:
// the observer needs a yield to the event loop before its counts are read.
//
//   node bench/micro/stream-construct.js
const { Stream } = require('node:stream');
const { PerformanceObserver } = require('node:perf_hooks');
const { Http2ServerStream } = require('../../lib/server/Http2ServerStream');
const frames = require('../../lib/frames');

// The constructor reads exactly three things off the session.
const session = {
  _tick: (fn) => fn(),
  localSettings: { initialWindowSize: 65535 },
  remoteSettings: { initialWindowSize: 65535 }
};

let sid = 2;

// The retained instance the reset arm reuses.
const reused = new Http2ServerStream(session, 0);
reused.id = 0;

function reset(stream) {
  const tmp = new Stream();
  stream._readableState = tmp._readableState;
  stream._writableState = tmp._writableState;
  stream.id = sid;
  stream.session = session;
  stream._tick = session._tick;
  stream.rstCode = 0;
  stream._closedFlag = false;
  stream._sentSrc = undefined;
  stream._sentStatus = 0;
  stream._sentDate = undefined;
  stream._sentView = undefined;
  stream.sentTrailers = undefined;
  stream._reqFields = null;
  stream._reqMethod = undefined;
  stream._reqPath = undefined;
  stream._reqSensitive = undefined;
  stream.headersSent = false;
  stream.pending = true;
  stream.aborted = false;
  stream.endAfterHeaders = false;
  stream.allowHalfOpen = false;
  stream._state = {
    state: frames.ST_OPEN,
    weight: 16,
    sumDependencyWeight: 0,
    localClose: 0,
    remoteClose: 0,
    localWindowSize: 65535
  };
  stream._sendWin = 65535;
  stream._recvUsed = 0;
  stream._unannounced = 0;
  stream._expLen = -1;
  stream._bodyLen = 0;
  stream._queued = null;
  stream._pending = null;
  stream._pipes = null;
  stream._awaitDrain = null;
  stream._endPending = false;
  stream._consumeState = 0;
  stream._endQueued = false;
  stream._corked = 0;
  stream._gracefulClose = false;
  stream._closeDelivered = false;
  stream._waitForTrailers = false;
  stream._trailersReady = false;
  stream._esStaged = false;
  stream._pendingTrailers = null;
  stream._pendingTrailersBound = 0;
  stream._blockRefused = false;
  stream._destroyed = false;
  stream._compatDispatch = null;
  stream._ending = false;
  stream._writableFinished = false;
  stream._finishQueued = false;
  stream._finishFuse = false;
}

function bench(f, n) {
  return new Promise((done) => {
    for (let i = 0; i < 100000; i++) {
      f();
    }
    global.gc(); global.gc();
    const counts = { c: 0, dur: 0 };
    const obs = new PerformanceObserver((list) => {
      for (const e of list.getEntries()) {
        counts.c += 1;
        counts.dur += e.duration;
      }
    });
    obs.observe({ entryTypes: ['gc'], buffered: true });
    setImmediate(() => {
      const t0 = process.hrtime.bigint();
      let sink = 0;
      for (let i = 0; i < n; i++) {
        sink += f() === undefined ? 0 : 1;
      }
      const ns = Number(process.hrtime.bigint() - t0) / n;
      setImmediate(() => {
        setImmediate(() => {
          console.log(`${ns.toFixed(1)} ns/op  GC ${counts.c} (${counts.dur.toFixed(1)} ms)  sink ${sink & 1}`);
          obs.disconnect();
          done();
        });
      });
    });
  });
}

const OPS = [
  ['base: new Stream()', () => new Stream()],
  ['ctor: new Http2ServerStream()', () => new Http2ServerStream(session, (sid += 2))],
  ['reset: rebuild retained', () => reset(reused)]
];

// ABBA: two rounds in one arm order, two in the other.
const N = 3000000;
async function main() {
  for (let round = 1; round <= 4; round++) {
    console.log(`--- round ${round} (${round % 2 ? 'base,ctor,reset' : 'reset,ctor,base'})`);
    const order = round % 2 ? OPS : [OPS[2], OPS[1], OPS[0]];
    for (const [name, f] of order) {
      console.log(`--- ${name}`);
      await bench(f, N);
    }
    await new Promise((res) => setImmediate(res));
  }
}
main();

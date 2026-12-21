'use strict';
// Isolated per-DATA WU bookkeeping shape. The audit's M6 points at item 19's
// incremental mark idea: keep the pass away from streams that do not need it.
// On the server the pass is the _endBatch clear of _wuQueued, not a scan of all
// streams, so the wire-identical form of that idea is a per-batch generation
// mark: no _wuStreams push and no clear loop. Both arms below emit byte-for-byte
// the same WINDOW_UPDATE sequence (asserted), so any delta is bookkeeping only.
//
// The literal client-style deferral is NOT a valid arm: booking _unannounced for
// the whole batch and granting once at _endBatch emits 131072 where the current
// per-event grant emits 32768 (8 x 16 KiB at the default window). That changes
// DIVERGENCES 32's cadence and is rejected before timing.
//
//   node --expose-gc bench/micro/wu-debt.js [streams] [events] [loop]
const streamsPerBatch = Number(process.argv[2] || 32);
const eventsPerStream = Number(process.argv[3] || 2);
const loop = Number(process.argv[4] || 4000);
const CHUNK = 16384;
const INITIAL = 65535;
const HALF = INITIAL >> 1;

function makeSession() {
  const streams = [];
  for (let i = 0; i < streamsPerBatch; i++) {
    streams.push({
      id: 2 * i + 1,
      _state: { localWindowSize: INITIAL },
      _streamInitialWindow: INITIAL,
      _unannounced: 0,
      _recvUsed: 0,
      _wuQueued: false,
      _wuGen: 0
    });
  }
  const frames = [];
  const s = {
    streams,
    frames,
    _connRecvUsed: 0,
    _inBatch: true,
    _wuStreams: [],
    _gen: 0,
    _windowUpdate(sid, inc) {
      if (inc > 0) {
        frames.push(sid, inc);
      }
    },
    reset() {
      frames.length = 0;
      s._connRecvUsed = 0;
      s._wuStreams.length = 0;
      for (const st of streams) {
        st._state.localWindowSize = INITIAL - eventsPerStream * CHUNK;
        st._unannounced = 0;
        st._recvUsed = eventsPerStream * CHUNK;
        st._wuQueued = false;
        st._wuGen = 0;
      }
      s._gen = 0;
    }
  };
  return s;
}

// Current server shape: grant in _consume, push the stream to _wuStreams so
// _endBatch can clear the queued flag for exactly the streams that granted.
function pushBatch(s) {
  for (const stream of s.streams) {
    for (let e = 0; e < eventsPerStream; e++) {
      stream._recvUsed -= CHUNK;
      s._connRecvUsed += CHUNK;
      stream._unannounced += CHUNK;
      if (!stream._wuQueued) {
        const owed = stream._streamInitialWindow - stream._state.localWindowSize;
        const inc = Math.min(stream._unannounced, owed);
        if (inc >= HALF) {
          stream._unannounced -= inc;
          stream._state.localWindowSize += inc;
          stream._wuQueued = true;
          s._wuStreams.push(stream);
          s._windowUpdate(stream.id, inc);
        }
      }
    }
  }
  if (s._connRecvUsed >= INITIAL >> 1) {
    s._connRecvUsed = 0;
    s._windowUpdate(0, INITIAL);
  }
  for (const stream of s._wuStreams) {
    stream._wuQueued = false;
  }
  s._wuStreams.length = 0;
}

// Wire-identical alternative: the same grant math and WU calls, but the
// "queued this batch" state is a generation stamp instead of a drained array.
// End of batch is one integer increment, independent of stream count.
function genBatch(s) {
  const gen = s._gen + 1;
  for (const stream of s.streams) {
    for (let e = 0; e < eventsPerStream; e++) {
      stream._recvUsed -= CHUNK;
      s._connRecvUsed += CHUNK;
      stream._unannounced += CHUNK;
      if (stream._wuGen !== gen) {
        const owed = stream._streamInitialWindow - stream._state.localWindowSize;
        const inc = Math.min(stream._unannounced, owed);
        if (inc >= HALF) {
          stream._unannounced -= inc;
          stream._state.localWindowSize += inc;
          stream._wuGen = gen;
          s._windowUpdate(stream.id, inc);
        }
      }
    }
  }
  if (s._connRecvUsed >= INITIAL >> 1) {
    s._connRecvUsed = 0;
    s._windowUpdate(0, INITIAL);
  }
  s._gen = gen;
}

function run(kind, n) {
  const s = makeSession();
  const fn = kind === 'push' ? pushBatch : genBatch;
  s.reset(); fn(s);
  const wu = s.frames.join(',');
  // Tier up both shapes before any timed pass: V8's first passes are 3-4x slower
  // and would swamp a per-frame delta this small.
  for (let i = 0; i < loop; i++) {
    s.reset(); fn(s);
  }
  if (global.gc) {
    global.gc();
  }
  const t0 = process.hrtime.bigint();
  for (let i = 0; i < n; i++) {
    s.reset(); fn(s);
  }
  const ns = Number(process.hrtime.bigint() - t0) / n;
  if (s.frames.join(',') !== wu) {
    throw new Error('WU output differs between passes of ' + kind);
  }
  globalThis.sink = s.frames;
  return { ns, wu };
}

const orders = [
  ['push', 'gen', 'gen', 'push'],
  ['gen', 'push', 'push', 'gen']
];
const results = { push: [], gen: [] };
let ref;
for (let round = 0; round < 3; round++) {
  const order = orders[round % 2];
  const row = [];
  for (const kind of order) {
    const r = run(kind, loop);
    if (ref === undefined) {
      ref = r.wu;
    } else if (ref !== r.wu) {
      throw new Error('WU output differs between arms');
    }
    results[kind].push(r.ns);
    row.push(`${kind}=${r.ns.toFixed(1)}ns`);
  }
  console.log(`round ${round + 1}: ${row.join('  ')}`);
}
const med = (a) => a.slice().sort((x, y) => x - y)[Math.floor(a.length / 2)];
const p = med(results.push), g = med(results.gen);
console.log(`streams=${streamsPerBatch} events=${eventsPerStream} loop=${loop} `
  + `push(med)=${p.toFixed(1)}ns gen(med)=${g.toFixed(1)}ns `
  + `delta=${(g - p).toFixed(1)}ns (${((g / p - 1) * 100).toFixed(1)}%)`);
console.log(`WU frames/batch=${ref ? ref.split(',').length / 2 : 0}`);

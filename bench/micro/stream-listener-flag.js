'use strict';
// Call-site granularity: the per-request `listenerCount('stream') > 0` check on
// Http2ServerSession (arm A) against reading the maintained `_streamEmit` boolean
// (arm B). Both arms use the same session-shaped EventEmitter subclass with the
// server's pre-shaped event map, the same call shape (`if (read()) sink += 1`),
// and a sink printed from each fresh child so the read cannot be eliminated.
// ABBA in fresh children, 5 rounds, 10M iterations/arm/round.
//   taskset -c 0-7,16-23 node bench/micro/stream-listener-flag.js
const { spawnSync } = require('node:child_process');
const { EventEmitter } = require('node:events');
const { preshapeEvents } = require('../../lib/utils');

const SESSION_EVENTS = Object.freeze([
  'stream', 'connect', 'goaway', 'ping', 'frameError', 'localSettings',
  'remoteSettings', 'altsvc', 'origin', 'socketError', 'timeout',
  'newListener', 'removeListener'
]);

function onNew(event) {
  if (event === 'stream') {
    this._streamEmit = true;
  }
}
function onRemove(event) {
  if (event === 'stream') {
    this._streamEmit = this.listenerCount('stream') > 0;
  }
}

class Session extends EventEmitter {
  constructor() {
    super();
    preshapeEvents(this, SESSION_EVENTS);
    this._streamEmit = false;
    this.on('newListener', onNew);
    this.on('removeListener', onRemove);
  }
}

function readA(session) {
  return session.listenerCount('stream') > 0;
}

function readB(session) {
  return session._streamEmit;
}

function runChild(arm, ops) {
  // Identical population of sessions with and without a 'stream' listener, so the
  // branch is data-dependent and neither arm can be constant-folded out of the loop.
  const sessions = [];
  for (let i = 0; i < 64; i++) {
    const session = new Session();
    if (i & 1) {
      session.on('stream', () => {});
    }
    sessions.push(session);
  }
  const read = arm === 'A' ? readA : readB;
  let sink = 0;
  for (let i = 0; i < 1000000; i++) {
    if (read(sessions[i & 63])) {
      sink += 1;
    }
  }
  const t0 = process.hrtime.bigint();
  for (let i = 0; i < ops; i++) {
    if (read(sessions[i & 63])) {
      sink += 1;
    }
  }
  const ns = Number(process.hrtime.bigint() - t0) / ops;
  console.log(`${ns.toFixed(3)} ${sink & 1}`);
}

if (process.argv[2] === '--child') {
  runChild(process.argv[3], Number(process.argv[4]));
} else {
  const ROUNDS = 5;
  const OPS = 10000000;
  const samples = { A: [], B: [] };
  for (let round = 1; round <= ROUNDS; round++) {
    const seq = round % 2 ? ['A', 'B', 'B', 'A'] : ['B', 'A', 'A', 'B'];
    const r = {};
    for (const arm of seq) {
      const child = spawnSync(process.execPath,
        [__filename, '--child', arm, String(OPS)], { encoding: 'utf8' });
      if (child.status !== 0) {
        throw new Error(`child ${arm} failed: ${child.stderr}`);
      }
      const [ns, sink] = child.stdout.trim().split(' ');
      r[arm] = Number(ns);
      r[`${arm}Sink`] = sink;
      samples[arm].push(r[arm]);
    }
    if (r.ASink !== r.BSink) {
      throw new Error(`arm sink mismatch in round ${round}: ${r.ASink} vs ${r.BSink}`);
    }
    console.log(`round ${round} (${seq.join('')})  A ${r.A.toFixed(2)}  B ${r.B.toFixed(2)}  ns/op`);
  }
  const med = (a) => {
    const s = [...a].sort((x, y) => x - y);
    return (s[Math.floor(s.length / 2) - 1] + s[Math.floor(s.length / 2)]) / 2;
  };
  const mA = med(samples.A);
  const mB = med(samples.B);
  const loA = Math.min(...samples.A);
  const hiA = Math.max(...samples.A);
  const loB = Math.min(...samples.B);
  const hiB = Math.max(...samples.B);
  console.log(`A:listenerCount ${mA.toFixed(2)} (${loA.toFixed(2)}..${hiA.toFixed(2)}) ns/op`);
  console.log(`B:boolean      ${mB.toFixed(2)} (${loB.toFixed(2)}..${hiB.toFixed(2)}) ns/op`);
  console.log(`delta ${(mA - mB).toFixed(2)} ns/op, ranges ${hiA >= loB && hiB >= loA ? 'overlap' : 'disjoint'}`);
}

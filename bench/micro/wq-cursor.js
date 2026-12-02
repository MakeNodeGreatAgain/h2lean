'use strict';
// Client stream write queue: Array.shift() against an index cursor. Live counter
// on a 3 000-request, four-chunk-per-request client loop: 12 000 shifts (4/req)
// at client-stream.js:1065 with queue lengths {1:6032, 2:2984, 3:2984}; the
// session queues (_settingsAcks 1 shift, _outboundQueue/_pingQ 0) are cold.
// Both arms expose push/take/size with the same call shape and drain the same
// four pairs per iteration; only the dequeue mechanism differs.
//
//   node bench/micro/wq-cursor.js
const CHUNKS = 4;
let sink = 0;

function shiftArm() {
  const q = [];
  return {
    push: (x) => {
      q.push(x);
    },
    take: () => q.shift(),
    size: () => q.length
  };
}

function cursorArm() {
  const q = [];
  let i = 0;
  return {
    push: (x) => {
      q.push(x);
    },
    take: () => {
      const x = q[i++];
      if (i === q.length) {
        q.length = 0;
        i = 0;
      }
      return x;
    },
    size: () => q.length - i
  };
}

const ARMS = [['shift', shiftArm], ['cursor', cursorArm]];
const OPS = 1000000;
const pair = [Buffer.alloc(1024, 0x61), () => {
  sink++;
}];
const bench = (make) => {
  const q = make();
  for (let r = 0; r < OPS / 10; r++) {
    for (let k = 0; k < CHUNKS; k++) {
      q.push(pair);
    }
    for (let k = 0; k < CHUNKS; k++) {
      sink += q.size() + q.take()[0].length;
    }
  }
  const t0 = process.hrtime.bigint();
  for (let r = 0; r < OPS; r++) {
    for (let k = 0; k < CHUNKS; k++) {
      q.push(pair);
    }
    for (let k = 0; k < CHUNKS; k++) {
      sink += q.size() + q.take()[0].length;
    }
  }
  return Number(process.hrtime.bigint() - t0) / OPS;
};
for (const [, make] of ARMS) {
  bench(make);
}
const samples = { shift: [], cursor: [] };
for (let round = 1; round <= 4; round++) {
  const seq = round % 2 ? [ARMS[0], ARMS[1], ARMS[1], ARMS[0]]
    : [ARMS[1], ARMS[0], ARMS[0], ARMS[1]];
  const line = [];
  for (const [name, make] of seq) {
    const ns = bench(make);
    samples[name].push(ns);
    line.push(`${name} ${ns.toFixed(1)}`);
  }
  console.log(`round ${round}: ${line.join('  ')} ns/request`);
}
const med = (a) => {
  const s = [...a].sort((x, y) => x - y); return (s[3] + s[4]) / 2;
};
for (const name of ['shift', 'cursor']) {
  const s = samples[name];
  console.log(`${name}: median ${med(s).toFixed(1)} ns range ${Math.min(...s).toFixed(1)}..${Math.max(...s).toFixed(1)}`);
}
console.log(`saved ${(med(samples.shift) - med(samples.cursor)).toFixed(1)} ns/request; sink=${sink}`);

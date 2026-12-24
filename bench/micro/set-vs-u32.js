'use strict';
// Set.add vs a preallocated Uint32Array append for the server session's ended-id
// history (_rememberEnded/_endedHas/_onSocketDataPrologue in
// lib/server/Http2ServerSession.js). Uint32Array has no .push(): the typed-array
// equivalent is a cursor write `arr[len++] = sid` plus a linear membership scan;
// a cursor reset replaces `new Set()` / `.clear()` on each read batch.
//
// Three shapes, each run ABBA over paired rounds on identical operation streams:
//   append : k unique inserts into a freshly reset store
//   lookup : m membership checks against k resident ids (half hits, half misses)
//   batch  : one read turn -- a ended ids, b inbound frame checks with
//            the _maxGoneSid fast path and the MAX_DROPPED_HISTORY = 256 cap
// Two Set reset variants: `set` uses `.clear()`; `setNew` uses `s = new Set()`,
// which is what the per-batch reset used to do. JS Array (push / includes) is
// included for context.
//
//   taskset -c 0-7,16-23 node bench/micro/set-vs-u32.js
const MAX_DROPPED_HISTORY = 256;
let sink = 0;

function makeOps(n, seed) {
  let s = seed | 0;
  const next = () => {
    s ^= s << 13; s ^= s >>> 17; s ^= s << 5;
    return (s >>> 0) % 100000;
  };
  const ops = new Uint32Array(n);
  for (let i = 0; i < n; i++) {
    ops[i] = next();
  }
  return ops;
}

// Each arm returns a function taking one op record (or a batch descriptor).
const arms = {
  set: {
    append(_k) {
      const s = new Set();
      return (from, count) => {
        s.clear();
        for (let j = 0; j < count; j++) {
          if (s.size < MAX_DROPPED_HISTORY) {
            s.add(from + j);
          }
        }
        sink += s.size;
      };
    },
    lookup(k, ids, probes) {
      const s = new Set();
      for (let j = 0; j < k; j++) {
        s.add(ids[j]);
      }
      const m = probes.length;
      return () => {
        let hits = 0;
        for (let j = 0; j < m; j++) {
          if (s.has(probes[j])) {
            hits++;
          }
        }
        sink += hits;
      };
    },
    batch() {
      const s = new Set();
      let maxGone = 0;
      return (adds, checks, ops, _base) => {
        s.clear();
        for (let j = 0; j < adds; j++) {
          const sid = ops[j];
          if (s.size < MAX_DROPPED_HISTORY) {
            s.add(sid);
            if (sid > maxGone) {
              maxGone = sid;
            }
          }
        }
        let hits = 0;
        for (let j = adds; j < adds + checks; j++) {
          const sid = ops[j];
          if (sid <= maxGone && s.has(sid)) {
            hits++;
          }
        }
        sink += hits;
      };
    }
  },
  setNew: {
    append(_k) {
      let s = new Set();
      return (from, count) => {
        s = new Set();
        for (let j = 0; j < count; j++) {
          if (s.size < MAX_DROPPED_HISTORY) {
            s.add(from + j);
          }
        }
        sink += s.size;
      };
    },
    lookup(k, ids, probes) {
      const s = new Set();
      for (let j = 0; j < k; j++) {
        s.add(ids[j]);
      }
      const m = probes.length;
      return () => {
        let hits = 0;
        for (let j = 0; j < m; j++) {
          if (s.has(probes[j])) {
            hits++;
          }
        }
        sink += hits;
      };
    },
    batch() {
      let s = new Set();
      let maxGone = 0;
      return (adds, checks, ops, _base) => {
        s = new Set();
        for (let j = 0; j < adds; j++) {
          const sid = ops[j];
          if (s.size < MAX_DROPPED_HISTORY) {
            s.add(sid);
            if (sid > maxGone) {
              maxGone = sid;
            }
          }
        }
        let hits = 0;
        for (let j = adds; j < adds + checks; j++) {
          const sid = ops[j];
          if (sid <= maxGone && s.has(sid)) {
            hits++;
          }
        }
        sink += hits;
      };
    }
  },
  u32: {
    append(_k) {
      const a = new Uint32Array(MAX_DROPPED_HISTORY);
      let len = 0;
      return (from, count) => {
        len = 0;
        for (let j = 0; j < count; j++) {
          if (len < MAX_DROPPED_HISTORY) {
            a[len++] = from + j;
          }
        }
        sink += len;
      };
    },
    lookup(k, ids, probes) {
      const a = new Uint32Array(MAX_DROPPED_HISTORY);
      for (let j = 0; j < k; j++) {
        a[j] = ids[j];
      }
      const m = probes.length;
      return () => {
        let hits = 0;
        for (let p = 0; p < m; p++) {
          const sid = probes[p];
          for (let j = 0; j < k; j++) {
            if (a[j] === sid) {
              hits++;
              break;
            }
          }
        }
        sink += hits;
      };
    },
    batch() {
      const a = new Uint32Array(MAX_DROPPED_HISTORY);
      let len = 0;
      let maxGone = 0;
      return (adds, checks, ops, _base) => {
        len = 0;
        for (let j = 0; j < adds; j++) {
          const sid = ops[j];
          if (len < MAX_DROPPED_HISTORY) {
            a[len++] = sid;
            if (sid > maxGone) {
              maxGone = sid;
            }
          }
        }
        let hits = 0;
        for (let j = adds; j < adds + checks; j++) {
          const sid = ops[j];
          if (sid <= maxGone) {
            for (let q = 0; q < len; q++) {
              if (a[q] === sid) {
                hits++;
                break;
              }
            }
          }
        }
        sink += hits;
      };
    }
  },
  array: {
    append(_k) {
      const a = [];
      return (from, count) => {
        a.length = 0;
        for (let j = 0; j < count; j++) {
          if (a.length < MAX_DROPPED_HISTORY) {
            a.push(from + j);
          }
        }
        sink += a.length;
      };
    },
    lookup(k, ids, probes) {
      const a = ids.slice(0, k);
      const m = probes.length;
      return () => {
        let hits = 0;
        for (let j = 0; j < m; j++) {
          if (a.includes(probes[j])) {
            hits++;
          }
        }
        sink += hits;
      };
    },
    batch() {
      const a = [];
      let maxGone = 0;
      return (adds, checks, ops, _base) => {
        a.length = 0;
        for (let j = 0; j < adds; j++) {
          const sid = ops[j];
          if (a.length < MAX_DROPPED_HISTORY) {
            a.push(sid);
            if (sid > maxGone) {
              maxGone = sid;
            }
          }
        }
        let hits = 0;
        for (let j = adds; j < adds + checks; j++) {
          const sid = ops[j];
          if (sid <= maxGone && a.includes(sid)) {
            hits++;
          }
        }
        sink += hits;
      };
    }
  }
};

function bench(label, n, invoke) {
  // ABBA: order [A, B, C, C, B, A] x 2 = 4 timed rounds per arm.
  const names = ['set', 'setNew', 'u32', 'array'];
  const order = [0, 1, 2, 3, 3, 2, 1, 0, 0, 1, 2, 3, 3, 2, 1, 0];
  const times = names.map(() => []);
  for (let idx = 0; idx < order.length; idx++) {
    const arm = arms[names[order[idx]]];
    const fn = invoke(arm);
    for (let i = 0; i < 20000; i++) {
      fn(i); // warm up / tier up
    }
    const t0 = Number(process.hrtime.bigint());
    for (let i = 0; i < n; i++) {
      fn(i);
    }
    const ns = (Number(process.hrtime.bigint()) - t0) / n;
    times[order[idx]].push(ns);
  }
  const med = (arr) => arr.sort((x, y) => x - y)[Math.floor(arr.length / 2)];
  const r = names.map((_, i) => med(times[i]));
  console.log(`${label.padEnd(32)} ` +
    names.map((name, i) => `${name}=${r[i].toFixed(2).padStart(7)}ns`).join('  ') +
    `  u32/setNew=${(r[2] / r[1]).toFixed(2)}x`);
  return r;
}

const results = [];
function run(label, n, invoke) {
  results.push(bench(label, n, invoke));
}

// 1. Pure append (fresh store each op), k = entries inserted per read batch.
for (const k of [1, 8, 32, 256]) {
  run(`append k=${k}`, 3_000_000, (arm) => {
    const fn = arm.append(k);
    return (i) => fn(1000 + i, k);
  });
}

// 2. Pure lookup against k resident ids, m probes each call.
for (const k of [1, 8, 32, 256]) {
  const ids = new Uint32Array(k);
  for (let j = 0; j < k; j++) {
    ids[j] = j * 2 + 1;
  }
  const probes = makeOps(16, 0x1234 + k);
  for (let j = 0; j < 16; j += 2) {
    probes[j] = (j * 2 + 1) % (k * 2); // half hits
  }
  run(`lookup k=${k} m=16`, 2_000_000, (arm) => {
    const fn = arm.lookup(k, ids, probes);
    return () => fn();
  });
}

// 3. Full read-turn simulation: a ended ids + b inbound frame checks;
//    ops are random 0..99999 so nearly all checks take the `_maxGoneSid` exit.
for (const [adds, checks] of [[8, 8], [32, 32], [256, 64]]) {
  const perBatch = adds + checks;
  const n = 2_000_000;
  const ops = makeOps(perBatch * 64, 0x9e3779b9 ^ adds);
  // Inbound frames in realistic batches are mostly new stream ids (above maxGone),
  // sometimes in-flight ids from the same batch (hits).
  for (let b = 0; b < 64; b++) {
    const base = b * perBatch;
    for (let j = 0; j < adds; j++) {
      ops[base + j] = 2 * (b * adds + j) + 1;
    }
    for (let j = 0; j < checks; j++) {
      ops[base + adds + j] = (j & 1) === 0
        ? ops[base + (j >> 1)] // hit a just-ended id
        : 2 * (b * adds + adds + j) + 1; // new id, > maxGone
    }
  }
  run(`batch add=${adds} check=${checks}`, n, (arm) => {
    const fn = arm.batch();
    let batch = 0;
    return () => {
      const base = (batch++ & 63) * perBatch;
      fn(adds, checks, ops, base);
    };
  });
}

// 4. Worst case for the linear scan: 256 ended ids, then 64 checks that all hit
//    the LAST id in the history (deep scan) and are below _maxGoneSid.
{
  const adds = 256, checks = 64, perBatch = adds + checks;
  const ops = new Uint32Array(perBatch * 64);
  for (let b = 0; b < 64; b++) {
    const base = b * perBatch;
    for (let j = 0; j < adds; j++) {
      ops[base + j] = (b * adds + j) + 1;
    }
    for (let j = 0; j < checks; j++) {
      ops[base + adds + j] = ops[base + adds - 1];
    }
  }
  run('batch add=256 check=64 deep', 1_000_000, (arm) => {
    const fn = arm.batch();
    let batch = 0;
    return () => {
      const base = (batch++ & 63) * perBatch;
      fn(adds, checks, ops, base);
    };
  });
}

console.log(`\nsink=${sink}`);

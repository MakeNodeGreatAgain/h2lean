'use strict';
// Encoder dynamic-table lookup: the current backward scan of `dyn` pairs against
// a name-keyed index. Live frequency under the --uniq h2load workload (2.33M
// requests, measured with a prototype counter): 1.00 findFull and 1.00 findName
// per request, table 5.96 entries on average (max 8), 0.00019 inserts per request.
// One iteration therefore calls each finder once, with a name/value absent from
// the table -- the shape the measured workload actually takes. Both arms have
// the same call shape and return the same result; only the lookup differs.
//
//   node bench/micro/encoder-find-index.js
const OPS = 2000000;
let sink = 0;

function scanArm(n) {
  const dyn = [];
  for (let i = 0; i < n; i++) {
    dyn.push(['a' + i, 'v' + i]);
  }
  const findFull = (name, value) => {
    for (let k = dyn.length - 1; k >= 0; k--) {
      const e = dyn[k];
      if (e[0] === name && e[1] === value) {
        return k + 1;
      }
    }
    return 0;
  };
  const findName = (name) => {
    for (let k = dyn.length - 1; k >= 0; k--) {
      if (dyn[k][0] === name) {
        return k + 1;
      }
    }
    return 0;
  };
  return () => {
    const name = 'x-req';
    const value = 'req-' + (sink & 0xffff);
    sink += findFull(name, value) + findName(name) + name.length + value.length;
  };
}

function indexArm(n) {
  const dyn = [];
  const byName = new Map(); // name -> ascending live positions, newest last
  for (let i = 0; i < n; i++) {
    const name = 'a' + i; const value = 'v' + i;
    dyn.push([name, value]);
    let ks = byName.get(name);
    if (ks === undefined) {
      ks = []; byName.set(name, ks);
    }
    ks.push(i);
  }
  const findFull = (name, value) => {
    const ks = byName.get(name);
    if (ks !== undefined) {
      for (let i = ks.length - 1; i >= 0; i--) {
        if (dyn[ks[i]][1] === value) {
          return ks[i] + 1;
        }
      }
    }
    return 0;
  };
  const findName = (name) => {
    const ks = byName.get(name);
    return ks === undefined || ks.length === 0 ? 0 : ks[ks.length - 1] + 1;
  };
  return () => {
    const name = 'x-req';
    const value = 'req-' + (sink & 0xffff);
    sink += findFull(name, value) + findName(name) + name.length + value.length;
  };
}

const SIZES = [6, 64];
const ARMS = [['scan', scanArm], ['index', indexArm]];
const funcs = new Map();
for (const n of SIZES) {
  for (const [name, make] of ARMS) {
    funcs.set(`${n}:${name}`, make(n));
  }
}
const bench = (f) => {
  for (let i = 0; i < OPS / 10; i++) {
    f();
  }
  const t0 = process.hrtime.bigint();
  for (let i = 0; i < OPS; i++) {
    f();
  }
  return Number(process.hrtime.bigint() - t0) / OPS;
};
for (const f of funcs.values()) {
  bench(f);
}
const samples = {};
for (const n of SIZES) {
  samples[`${n}:scan`] = []; samples[`${n}:index`] = [];
}
for (let round = 1; round <= 4; round++) {
  const A = '6:scan'; const B = '6:index'; const C = '64:scan'; const D = '64:index';
  const seq = round % 2 ? [A, B, B, A, C, D, D, C] : [B, A, A, B, D, C, C, D];
  const line = [];
  for (const key of seq) {
    const ns = bench(funcs.get(key));
    samples[key].push(ns);
    line.push(`${key} ${ns.toFixed(1)}`);
  }
  console.log(`round ${round}: ${line.join('  ')} ns/request`);
}
const med = (a) => {
  const s = [...a].sort((x, y) => x - y); return (s[3] + s[4]) / 2;
};
for (const n of SIZES) {
  const s = samples[`${n}:scan`]; const i = samples[`${n}:index`];
  console.log(`table ${n}: scan ${med(s).toFixed(1)} (${Math.min(...s).toFixed(1)}..${Math.max(...s).toFixed(1)}) ` +
    `index ${med(i).toFixed(1)} (${Math.min(...i).toFixed(1)}..${Math.max(...i).toFixed(1)}) ` +
    `saved ${(med(s) - med(i)).toFixed(1)} ns/request`);
}

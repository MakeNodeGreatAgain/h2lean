'use strict';
// Client request block-cache miss: orderPseudo() builds `pseudo`, `fields`,
// `out`, a byIdx closure and a five-name array on every miss. Live counter on a
// fresh-headers-per-request client loop: 3000 orderPseudo calls for 3000
// requests; a shared frozen headers object gives 1 call for 3000.
// Both arms take the same freshly built flat list of [name, value, never]
// triples and return the same ordered list; only the ordering strategy differs.
//
//   node bench/micro/order-pseudo-inplace.js
const PRIORITY = [':method', ':path', ':scheme', ':authority', ':protocol'];

function fresh() {
  const list = [];
  const fields = [
    [':authority', 'example.com'], ['x-test', 'value'],
    [':method', 'GET'], ['accept', '*/*'], [':path', '/'],
    [':scheme', 'https'], ['x-other', 'v']
  ];
  for (const [name, value] of fields) {
    list.push(name, value, false);
  }
  return list;
}

function allocArm(input) {
  const list = input.slice();
  const pseudo = [];
  const fields = [];
  for (let i = 0; i < list.length; i += 3) {
    (list[i].charCodeAt(0) === 58 ? pseudo : fields).push(list[i], list[i + 1],
      list[i + 2]);
  }
  const byIdx = (n) => {
    for (let i = 0; i < pseudo.length; i += 3) {
      if (pseudo[i] === n) {
        return i;
      }
    }
    return -1;
  };
  const out = [];
  for (const n of [':method', ':path', ':scheme', ':authority', ':protocol']) {
    const idx = byIdx(n);
    if (idx !== -1) {
      out.push(pseudo[idx], pseudo[idx + 1], pseudo[idx + 2]);
    }
  }
  for (let i = 0; i < pseudo.length; i += 3) {
    if (out.indexOf(pseudo[i]) === -1) {
      out.push(pseudo[i], pseudo[i + 1], pseudo[i + 2]);
    }
  }
  for (let i = 0; i < fields.length; i += 3) {
    out.push(fields[i], fields[i + 1], fields[i + 2]);
  }
  return out;
}

function inplaceArm(input) {
  const list = input.slice();
  let w = 0;
  for (let i = 0; i < list.length; i += 3) {
    if (list[i].charCodeAt(0) === 58) {
      if (i !== w) {
        const a = list[i]; const b = list[i + 1]; const c = list[i + 2];
        for (let k = i; k > w; k -= 3) {
          list[k] = list[k - 3]; list[k + 1] = list[k - 2]; list[k + 2] = list[k - 1];
        }
        list[w] = a; list[w + 1] = b; list[w + 2] = c;
      }
      w += 3;
    }
  }
  const n = w / 3;
  let pos = 0;
  for (let p = 0; p < PRIORITY.length; p++) {
    for (let j = pos; j < n; j++) {
      if (list[j * 3] === PRIORITY[p]) {
        const a = list[j * 3]; const b = list[j * 3 + 1]; const c = list[j * 3 + 2];
        for (let k = j; k > pos; k--) {
          list[k * 3] = list[(k - 1) * 3];
          list[k * 3 + 1] = list[(k - 1) * 3 + 1];
          list[k * 3 + 2] = list[(k - 1) * 3 + 2];
        }
        list[pos * 3] = a; list[pos * 3 + 1] = b; list[pos * 3 + 2] = c;
        pos++;
        break;
      }
    }
  }
  let kept = 0;
  for (let j = 0; j < n; j++) {
    const name = list[j * 3];
    let dup = false;
    for (let q = 0; q < kept; q++) {
      if (list[q * 3] === name) {
        dup = true;
        break;
      }
    }
    if (dup) {
      continue;
    }
    if (kept !== j) {
      list[kept * 3] = list[j * 3];
      list[kept * 3 + 1] = list[j * 3 + 1];
      list[kept * 3 + 2] = list[j * 3 + 2];
    }
    kept++;
  }
  if (kept !== n) {
    let d = kept * 3;
    for (let s = n * 3; s < list.length; s += 3) {
      list[d] = list[s];
      list[d + 1] = list[s + 1];
      list[d + 2] = list[s + 2];
      d += 3;
    }
    list.length = d;
  }
  return list;
}

if (JSON.stringify(allocArm(fresh())) !== JSON.stringify(inplaceArm(fresh()))) {
  throw new Error('arms disagree');
}
const ARMS = [['alloc', allocArm], ['inplace', inplaceArm]];
const OPS = 2000000;
let sink = 0;
const bench = (f) => {
  for (let i = 0; i < OPS / 10; i++) {
    sink += f(fresh()).length;
  }
  const t0 = process.hrtime.bigint();
  for (let i = 0; i < OPS; i++) {
    sink += f(fresh()).length;
  }
  return Number(process.hrtime.bigint() - t0) / OPS;
};
bench(allocArm); bench(inplaceArm);
const samples = { alloc: [], inplace: [] };
for (let round = 1; round <= 4; round++) {
  const seq = round % 2 ? [ARMS[0], ARMS[1], ARMS[1], ARMS[0]]
    : [ARMS[1], ARMS[0], ARMS[0], ARMS[1]];
  const line = [];
  for (const [name, f] of seq) {
    const ns = bench(f);
    samples[name].push(ns);
    line.push(`${name} ${ns.toFixed(1)}`);
  }
  console.log(`round ${round}: ${line.join('  ')} ns/request`);
}
const med = (a) => {
  const s = [...a].sort((x, y) => x - y); return (s[3] + s[4]) / 2;
};
for (const name of ['alloc', 'inplace']) {
  const s = samples[name];
  console.log(`${name}: median ${med(s).toFixed(1)} ns ` +
    `range ${Math.min(...s).toFixed(1)}..${Math.max(...s).toFixed(1)}`);
}
console.log(`saved ${(med(samples.alloc) - med(samples.inplace)).toFixed(1)} ns/request; sink=${sink}`);

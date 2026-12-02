'use strict';
// The concat question: to hand out a fresh buffer with the octets of several views, is
// Buffer.concat cheaper than allocUnsafe + the repo's copyInto dispatcher? concat has its
// own floor before any copying happens -- argument validation, the total-length pass, one
// copy call per chunk (each with copyImpl's JS-side validation floor, item 56) -- and
// copyInto replaces the native call with a store loop below 32 octets, which is exactly
// where the per-call floor dominates. The lib's concat sites are `lib/pieces.js`
// (pieceConcat, header blocks that arrived in pieces) and `lib/client/Http2ClientStream.js`'s read()
// gather, so the shapes priced here are 2 and 8 chunks.
//   concat       -- Buffer.concat(list): node's own path, total summed internally
//   concat+len   -- Buffer.concat(list, total): the length the caller already knows
//   alloc+copyInto -- Buffer.allocUnsafe(total) + copyInto per chunk (lib/frames.js)
//   alloc+copy   -- Buffer.allocUnsafe(total) + src.copy per chunk (the native baseline)
// The arms produce byte-identical buffers; the sink keeps the result alive.
//
//   node bench/micro/concat-idioms.js
const { copyInto } = require('../../lib/frames');
const CHUNKS = [4, 8, 16, 32, 64, 128, 256, 512, 1024, 4096, 16384, 65536];
const PARTS = [2, 8];

let sink = 0;

function mk(n, k) {
  const list = [];
  let total = 0;
  for (let i = 0; i < k; i++) {
    const b = Buffer.allocUnsafe(n).fill(0x5a + i);
    list.push(b);
    total += n;
  }
  return { list, total };
}

function opsFor(n, k) {
  const bytes = n * k;
  if (bytes <= 256) {
    return 1000000;
  }
  if (bytes <= 8192) {
    return 300000;
  }
  if (bytes <= 65536) {
    return 100000;
  }
  return 20000;
}

const ARMS = [
  ['concat', (list) => {
    const o = Buffer.concat(list);
    sink += o[0] | o[o.length - 1];
  }],
  ['concat+len', (list, total) => {
    const o = Buffer.concat(list, total);
    sink += o[0] | o[o.length - 1];
  }],
  ['alloc+copyInto', (list, total) => {
    const o = Buffer.allocUnsafe(total);
    let off = 0;
    for (const b of list) {
      copyInto(o, off, b, 0, b.length);
      off += b.length;
    }
    sink += o[0] | o[o.length - 1];
  }],
  ['alloc+copy', (list, total) => {
    const o = Buffer.allocUnsafe(total);
    let off = 0;
    for (const b of list) {
      b.copy(o, off);
      off += b.length;
    }
    sink += o[0] | o[o.length - 1];
  }]
];

function bench(f, list, total, ops) {
  for (let i = 0; i < ops / 10; i++) {
    f(list, total);
  }
  const t0 = process.hrtime.bigint();
  for (let i = 0; i < ops; i++) {
    f(list, total);
  }
  return Number(process.hrtime.bigint() - t0) / ops;
}

for (const k of PARTS) {
  for (const n of CHUNKS) {
    const { list, total } = mk(n, k);
    for (const [, f] of ARMS) {
      bench(f, list, total, 10000);
    }
  }
}

const medians = {};
for (let round = 1; round <= 3; round++) {
  const order = round % 2 ? ARMS : [...ARMS].reverse();
  console.log(`--- round ${round} (${order.map((a) => a[0]).join(',')})`);
  for (const k of PARTS) {
    for (const n of CHUNKS) {
      const { list, total } = mk(n, k);
      for (const [name, f] of order) {
        const ns = bench(f, list, total, opsFor(n, k));
        (medians[`${k}:${n}:${name}`] ||= []).push(ns);
      }
    }
  }
}

console.log('--- medians of 3 rounds (ns per call)');
console.log('parts  chunk     concat  concat+len  alloc+copyInto  alloc+copy');
for (const k of PARTS) {
  for (const n of CHUNKS) {
    const med = (name) => {
      const a = medians[`${k}:${n}:${name}`].slice().sort((x, y) => x - y);
      return a[a.length >> 1];
    };
    console.log(`${String(k).padStart(5)}  ${String(n).padStart(6)}  ` +
      [med('concat'), med('concat+len'), med('alloc+copyInto'), med('alloc+copy')]
        .map((v) => v.toFixed(1).padStart(11)).join('  '));
  }
}
console.log(`sink ${sink & 1}`);

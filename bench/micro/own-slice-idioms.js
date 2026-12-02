'use strict';
// The _ownSlice question: to hand over an independent slice of a buffer, is a
// view (buf.subarray) cheaper than allocate-and-fill (allocUnsafe + copy, or
// allocUnsafe + a manual loop)? The previous bench priced dst.copy into a
// PRE-EXISTENT destination and so excluded the allocation; at a retention
// point the fresh buffer IS the product, so allocUnsafe is in the measured
// cost. Three idioms, offset fixed at 0, range 0..n:
//   sub        -- src.subarray(0, n): no new backing, one view object (~31 ns
//                 flat). Aliases src: legal only where src is stable
//                 (AGENTS.md section 5), forbidden on a reused read buffer.
//   alloc+copy -- const o = allocUnsafe(n); src.copy(o, 0, 0, n): a fresh
//                 independent buffer via memmove.
//   alloc+loop -- const o = allocUnsafe(n); o[j] = src[j]: a fresh buffer
//                 filled by hand.
// The alloc arms differ only in the fill, so (alloc+copy) - sub is the price
// of ownership, and (alloc+loop) - (alloc+copy) is the loop-vs-memmove delta
// at the same size. allocUnsafe(<=3 KiB) rides the 8 KiB slab (no per-call
// malloc) while a larger n takes a malloc each -- the crossover sits there.
//
//   node bench/micro/own-slice-idioms.js
const SIZES = [4, 8, 16, 32, 64, 128, 256, 512, 1024, 2048, 3072, 4096, 8192, 16384, 65536];

const src = Buffer.allocUnsafe(65536).fill(0x5a);
let sink = 0;

function opsFor(n) {
  if (n <= 64) {
    return 2000000;
  }
  if (n <= 512) {
    return 1000000;
  }
  if (n <= 4096) {
    return 300000;
  }
  if (n <= 16384) {
    return 100000;
  }
  return 30000;
}

function armSub(n) {
  const o = src.subarray(0, n);
  sink += o[0] | o[n - 1];
}

function armAllocCopy(n) {
  const o = Buffer.allocUnsafe(n);
  src.copy(o, 0, 0, n);
  sink += o[0] | o[n - 1];
}

function armAllocLoop(n) {
  const o = Buffer.allocUnsafe(n);
  for (let j = 0; j < n; j++) {
    o[j] = src[j];
  }
  sink += o[0] | o[n - 1];
}

const ARMS = [['sub', armSub], ['alloc+copy', armAllocCopy], ['alloc+loop', armAllocLoop]];

function bench(f, n, ops) {
  for (let i = 0; i < ops / 10; i++) {
    f(n);
  }
  const t0 = process.hrtime.bigint();
  for (let i = 0; i < ops; i++) {
    f(n);
  }
  return Number(process.hrtime.bigint() - t0) / ops;
}

for (const n of SIZES) {
  for (const [, f] of ARMS) {
    bench(f, n, 10000);
  }
}

for (let round = 1; round <= 3; round++) {
  const order = round % 2 ? ARMS : [...ARMS].reverse();
  console.log(`--- round ${round} (${order.map((a) => a[0]).join(',')})`);
  console.log('  size        sub   alloc+copy   alloc+loop');
  for (const n of SIZES) {
    const r = {};
    for (const [name, f] of order) {
      r[name] = bench(f, n, opsFor(n));
    }
    console.log(`${String(n).padStart(6)}  ${r.sub.toFixed(1).padStart(9)}  ` +
      `${r['alloc+copy'].toFixed(1).padStart(11)}  ${r['alloc+loop'].toFixed(1).padStart(11)}  ns/call`);
  }
}
console.log(`sink ${sink & 1}`);

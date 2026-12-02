'use strict';
// The whole-buffer question at the DATA site: sendData()/_release() slice the application's
// buffer per frame with buf.subarray(off, off + take). When the body fits in one frame that
// view covers exactly the buffer it is taken from -- the same bytes, the same length, the same
// backing store -- and the object costs what a view costs (bench/micro/own-slice-idioms.js:
// ~31 ns flat, because the body is 11 octets far more often than not: OPTIMIZATION.md item 56).
// Two arms over the real loop shape (max = remoteSettings.maxFrameSize = 16384, windows open):
//   view   -- buf.subarray(off, off + take) every frame (what the tree does today)
//   guard  -- take === total ? buf : the same subarray. `take === total` can only happen at
//             off === 0 (take is bounded by total - off), so one integer compare decides it.
// Sizes below 16385 are the single-frame case the guard skips; 32768 and 65536 are the control,
// where every frame is a genuine slice and the arms must land on the same number. Read the
// control before believing the difference: a body that needs two frames pays nothing for the
// compare and gains nothing.
//
//   node bench/micro/data-full-view.js
const MAX_FRAME = 16384;
const SIZES = [8, 32, 256, 1024, 8192, 16384, 16385, 32768, 65536];

const buf = Buffer.allocUnsafe(65536).fill(0x5a);
let sink = 0;

function opsFor(total) {
  if (total <= 1024) {
    return 2000000;
  }
  if (total <= 16385) {
    return 1000000;
  }
  return 300000;
}

function armView(total) {
  let off = 0;
  while (off < total) {
    const take = Math.min(MAX_FRAME, total - off);
    const p = buf.subarray(off, off + take);
    sink += p.length + p[0];
    off += take;
  }
}

function armGuard(total) {
  let off = 0;
  while (off < total) {
    const take = Math.min(MAX_FRAME, total - off);
    const p = take === total ? buf : buf.subarray(off, off + take);
    sink += p.length + p[0];
    off += take;
  }
}

const ARMS = [['view', armView], ['guard', armGuard]];

function bench(f, total, ops) {
  for (let i = 0; i < ops / 10; i++) {
    f(total);
  }
  const t0 = process.hrtime.bigint();
  for (let i = 0; i < ops; i++) {
    f(total);
  }
  return Number(process.hrtime.bigint() - t0) / ops;
}

for (const n of SIZES) {
  for (const [, f] of ARMS) {
    bench(f, n, 10000);
  }
}

const medians = {};
for (let round = 1; round <= 5; round++) {
  const order = round % 2 ? ARMS : [...ARMS].reverse();
  console.log(`--- round ${round} (${order.map((a) => a[0]).join(',')})`);
  for (const n of SIZES) {
    for (const [name, f] of order) {
      const ns = bench(f, n, opsFor(n));
      (medians[`${n}:${name}`] ||= []).push(ns);
    }
    const v = medians[`${n}:view`].at(-1);
    const g = medians[`${n}:guard`].at(-1);
    console.log(`${String(n).padStart(6)}  view ${v.toFixed(1).padStart(6)}  ` +
      `guard ${g.toFixed(1).padStart(6)}  saved ${(v - g).toFixed(1).padStart(6)}  ns/body`);
  }
}

console.log('--- medians of 5 rounds');
for (const n of SIZES) {
  const med = (name) => {
    const a = medians[`${n}:${name}`].slice().sort((x, y) => x - y);
    return a[a.length >> 1];
  };
  const v = med('view');
  const g = med('guard');
  console.log(`${String(n).padStart(6)}  view ${v.toFixed(1)}  guard ${g.toFixed(1)}  ` +
    `saved ${(v - g).toFixed(1)}  ns/body (${((v - g) / v * 100).toFixed(1)}%)`);
}
console.log(`sink ${sink & 1}`);

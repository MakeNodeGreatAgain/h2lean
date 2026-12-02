'use strict';
// Native Buffer.prototype.copy vs manual copy loops, per size.
//
// What buf.copy actually is, read out of the bundled buffer.js of the
// reference binary: copyImpl runs a JS validation preamble (ArrayBufferIsView
// on both sides, three integer normalizations with their branches, the
// targetStart/sourceStart/sourceEnd range checks) and only then calls the C++
// _copy (a memmove). So the per-call floor of the native arm is validation +
// the JS->C++ transition, and its per-octet cost is memmove's. A manual loop
// pays neither boundary: per-octet it pays a typed-array load+store, which V8
// does not auto-vectorize.
//
// Arms, identical call shape (one fixed 64 KiB src, one fixed dst, offset 0):
//   copy     -- dst.copy(src, 0, 0, n)
//   loop8    -- dst[j] = src[j] per octet
//   loop32   -- Uint32Array words; both views built inside the timed call
//               (an honest shape: in real use src varies per call, so its
//               view cannot be hoisted; the 2-object allocation is the arm's
//               fixed cost and part of what it is priced on)
//   subarray -- src.subarray(0, n): NO octets move, one view object. Priced
//               here because it is the no-copy alternative the copy sites
//               could take -- but it is NOT the same contract: the result
//               aliases the source's backing store, sees every later write to
//               it, and pins the whole backing for as long as it is held.
//               Whether a site may take it is a lifetime question, not a
//               speed one (see the item in OPTIMIZATION.md).
// The destination stores are observable (read back after the loop), so the
// loops cannot be eliminated. Sizes span the shapes the lib actually copies:
// 9-octet frame headers parked in _fragHdr, settings/ping payloads, the
// GOAWAY debug data, and retained DATA payloads of the onread prototype's
// shape (KiB range, up to the read buffer size).
//
// ABBA: per size, three rounds, arm order alternated.
//
//   node bench/micro/copy-loop-vs-native.js
const SIZES = [4, 8, 16, 32, 64, 128, 256, 512, 1024, 2048, 4096, 8192, 16384, 65536];

const src = Buffer.allocUnsafe(65536).fill(0x5a);
const dst = Buffer.allocUnsafe(65536).fill(0);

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

let sink = 0;

function armCopy(n) {
  dst.copy(src, 0, 0, n);
  sink += dst[0] | dst[n - 1];
}

function armLoop8(n) {
  for (let j = 0; j < n; j++) {
    dst[j] = src[j];
  }
  sink += dst[0] | dst[n - 1];
}

function armLoop32(n) {
  const words = n >>> 2;
  const s = new Uint32Array(src.buffer, src.byteOffset, words);
  const d = new Uint32Array(dst.buffer, dst.byteOffset, words);
  for (let j = 0; j < words; j++) {
    d[j] = s[j];
  }
  for (let j = words << 2; j < n; j++) {
    dst[j] = src[j];
  }
  sink += dst[0] | dst[n - 1];
}

function armSubarray(n) {
  const v = src.subarray(0, n);
  sink += v[0] | v[n - 1];
}

const ARMS = [['copy', armCopy], ['loop8', armLoop8], ['loop32', armLoop32], ['sub', armSubarray]];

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

// Warm the three arms once so first-run compilation is not priced.
for (const n of SIZES) {
  for (const [, f] of ARMS) {
    bench(f, n, 10000);
  }
}

for (let round = 1; round <= 3; round++) {
  const order = round % 2 ? ARMS : [...ARMS].reverse();
  console.log(`--- round ${round} (${order.map((a) => a[0]).join(',')})`);
  console.log('  size     copy      loop8     loop32        sub');
  for (const n of SIZES) {
    const r = {};
    for (const [name, f] of order) {
      r[name] = bench(f, n, opsFor(n));
    }
    console.log(`${String(n).padStart(6)}  ${r.copy.toFixed(1).padStart(8)}  ` +
      `${r.loop8.toFixed(1).padStart(8)}  ${r.loop32.toFixed(1).padStart(8)}  ` +
      `${r.sub.toFixed(1).padStart(8)}  ns/call`);
  }
}
console.log(`sink ${sink & 1}`);

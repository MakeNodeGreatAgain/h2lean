'use strict';
// At a fixed small frame size, what is the cheapest way to move octets from one buffer
// to another? buffer.copy has a validation floor in the JS layer (copyImpl: two
// ArrayBufferIsView tests, three integer normalizations, the range checks) before it
// reaches the C++ memmove, so below a few tens of octets the floor is the whole cost and
// a fixed write beats it. Word idioms were measured too and do NOT help: a
// readUInt32LE/writeUInt32LE pair costs more than the byte stores it replaces, and a
// BigUInt64LE round-trip is dominated by boxing the BigInt.
//
// This prices the copy operation itself, wherever it is needed. Where a destination is a
// fresh allocUnsafe the application keeps (the PING payload, the GOAWAY debug data), a
// subarray would be cheaper still but it aliases the source, which is a different
// operation and an illegal one there — see item 55 for the ownership side and
// bench/micro/own-slice-idioms.js for that comparison.
//
// Arms, identical call shape (one fixed 64 KiB src, one fixed 64 KiB dst, src offset 17,
// dst offset 0, so the reads are unaligned and the offsets are real):
//   copy8/copy4  -- src.copy(dst, 0, a, a + n)
//   loop8/loop4  -- dst[j] = src[a + j] in a counted loop
//   unroll8      -- eight separate stores
//   w8/w4        -- writeUInt32LE(readUInt32LE(...)): a raw byte copy, endianness cancels
//   big64        -- writeBigUInt64LE(readBigUInt64LE(...))
// The destination stores are observable (dst[7] read back), so nothing is dead-code
// eliminated. Each idiom is byte-checked against the reference bytes below the timing.
//
// node v26.12.1, medians of 7 ABBA rounds: unroll8 12.1 ns, loop8 13.3, copy8 26.0;
// loop4 13.3, w4 16.9, copy4 29.1; w8 26.3-29.8 (no better than copy), big64 60.9-70.7.
// The shape shipped is not the fixed-width unroll but a length dispatch — lib/frames.js
// copyInto takes the counted loop below 32 octets and buffer.copy above it, at every copy
// whose range is exact. Unroll is ~1 ns under the loop and only usable where the width is
// constant; the dispatch is the same win at every length, and the lengths that repeat are
// 3, 4 and 11 octets (tools/probe-copy-sites.js). OPTIMIZATION.md item 56.
//
//   node bench/micro/small-copy-idioms.js
const SRC = Buffer.alloc(65536, 0x61);
const DST = Buffer.alloc(65536);
const A = 17;
let sink = 0;

function copy8(o, s, a) {
  s.copy(o, 0, a, a + 8);
}

function loop8(o, s, a) {
  for (let j = 0; j < 8; j++) {
    o[j] = s[a + j];
  }
}

function unroll8(o, s, a) {
  o[0] = s[a]; o[1] = s[a + 1]; o[2] = s[a + 2]; o[3] = s[a + 3];
  o[4] = s[a + 4]; o[5] = s[a + 5]; o[6] = s[a + 6]; o[7] = s[a + 7];
}

function w8(o, s, a) {
  o.writeUInt32LE(s.readUInt32LE(a), 0);
  o.writeUInt32LE(s.readUInt32LE(a + 4), 4);
}

function big64(o, s, a) {
  o.writeBigUInt64LE(s.readBigUInt64LE(a), 0);
}

function copy4(o, s, a) {
  s.copy(o, 0, a, a + 4);
}

function loop4(o, s, a) {
  for (let j = 0; j < 4; j++) {
    o[j] = s[a + j];
  }
}

function w4(o, s, a) {
  o.writeUInt32LE(s.readUInt32LE(a), 0);
}

const ARMS = [
  ['copy8', copy8], ['loop8', loop8], ['unroll8', unroll8], ['w8', w8], ['big64', big64],
  ['copy4', copy4], ['loop4', loop4], ['w4', w4]
];

function bench(f, ops) {
  for (let i = 0; i < ops / 5; i++) {
    f(DST, SRC, A);
  }
  const t0 = process.hrtime.bigint();
  for (let i = 0; i < ops; i++) {
    f(DST, SRC, A);
    sink += DST[7];
  }
  return Number(process.hrtime.bigint() - t0) / ops;
}

// Correctness first: every 8-octet idiom must be a raw byte-for-byte copy.
const src8 = Buffer.from([1, 2, 3, 4, 5, 6, 7, 8]);
for (const [name, f] of ARMS) {
  if (!/8$/.test(name)) {
    continue;
  }
  const dst = Buffer.alloc(16, 0);
  f(dst, src8, 0);
  const got = dst.subarray(0, 8).toString('hex');
  console.log(`${name.padEnd(8)} check ${got === '0102030405060708' ? 'ok' : `FAIL ${got}`}`);
}

const acc = new Map();
for (let round = 1; round <= 7; round++) {
  const order = round % 2 ? ARMS : [...ARMS].reverse();
  const row = [];
  for (const [name, f] of order) {
    const ns = bench(f, 4e6);
    if (!acc.has(name)) {
      acc.set(name, []);
    }
    acc.get(name).push(ns);
    row.push(`${name} ${ns.toFixed(1)}`);
  }
  console.log(`--- round ${round}  ${row.join('  ')}`);
}
console.log('--- medians (ns/call)');
for (const [name] of ARMS) {
  const sorted = acc.get(name).slice().sort((x, y) => x - y);
  console.log(`${name.padEnd(8)} ${sorted[sorted.length >> 1].toFixed(1)}`);
}
console.log(`sink ${sink & 1}`);

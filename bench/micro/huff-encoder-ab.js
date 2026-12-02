// Encoder-granularity A/B for the techniques analogous to the eight-bit decode
// table (OPTIMIZATION.md item 66). Every arm takes the same (string, dst, off)
// call and writes byte-identical octets; correctness is checked before timing.
//
//   node bench/micro/huff-encoder-ab.js [rounds]
'use strict';

const { huffEncodeStr } = require('../../lib/hpack');
const { HUFF_BITS, HUFF_CODES } = require('../../lib/hpack-data');

const POW2 = new Float64Array(53);
const INV = new Float64Array(53);
for (let i = 0; i < 53; i++) {
  POW2[i] = 2 ** i;
  INV[i] = 2 ** -i;
}

// ---------- bit-length sum, the other per-character encoder loop ----------
function bitsOf(s) {
  let bits = 0;
  for (let i = 0; i < s.length; i++) {
    bits += HUFF_BITS[s.charCodeAt(i) & 0xff];
  }
  return bits;
}
const PAIRBITS = new Uint8Array(65536);
for (let hi = 0; hi < 256; hi++) {
  for (let lo = 0; lo < 256; lo++) {
    PAIRBITS[hi * 256 + lo] = HUFF_BITS[hi] + HUFF_BITS[lo];
  }
}
function bitsOfPair(s) {
  const len = s.length;
  let bits = 0;
  let i = 0;
  for (; i + 1 < len; i += 2) {
    bits += PAIRBITS[(s.charCodeAt(i) & 0xff) * 256 + (s.charCodeAt(i + 1) & 0xff)];
  }
  if (i < len) {
    bits += HUFF_BITS[s.charCodeAt(i) & 0xff];
  }
  return bits;
}

// ---------- reciprocal table instead of a per-byte double division ----------
function encInv(s, dst, off) {
  let acc = 0;
  let nbits = 0;
  for (let i = 0; i < s.length; i++) {
    const sym = s.charCodeAt(i) & 0xff;
    const bl = HUFF_BITS[sym];
    acc = acc * POW2[bl] + HUFF_CODES[sym];
    nbits += bl;
    while (nbits >= 8) {
      nbits -= 8;
      const byte = Math.floor(acc * INV[nbits]);
      dst[off++] = byte;
      acc -= byte * POW2[nbits];
    }
  }
  if (nbits > 0) {
    dst[off++] = acc * POW2[8 - nbits] + (POW2[8 - nbits] - 1);
  }
  return off;
}

// ---------- integer accumulator: shifts instead of floating division ----------
// acc holds `nbits` bits and never exceeds 31. A code too long to fit is split:
// append as many of its high bits as fit, flush whole bytes, append the rest.
function encInt(s, dst, off) {
  let acc = 0;
  let nbits = 0;
  for (let i = 0; i < s.length; i++) {
    const sym = s.charCodeAt(i) & 0xff;
    const bl = HUFF_BITS[sym];
    const code = HUFF_CODES[sym];
    const room = 31 - nbits;
    if (bl <= room) {
      acc = (acc << bl) | code;
      nbits += bl;
    } else {
      // Fill the accumulator to 31 bits with the code's prefix, flush whole
      // bytes, then append the suffix. Only the rare 19-30 bit codes take this
      // path; digits and letters are 5-8 bits and never split.
      acc = (acc << room) | (code >>> (bl - room));
      nbits = 31;
      while (nbits >= 8) {
        nbits -= 8;
        dst[off++] = (acc >>> nbits) & 0xff;
        acc &= (1 << nbits) - 1;
      }
      const rest = bl - room;
      acc = (acc << rest) | (code & (2 ** rest - 1));
      nbits += rest;
    }
    while (nbits >= 8) {
      nbits -= 8;
      dst[off++] = (acc >>> nbits) & 0xff;
      acc &= (1 << nbits) - 1;
    }
  }
  if (nbits > 0) {
    dst[off++] = (acc << (8 - nbits)) | (2 ** (8 - nbits) - 1);
  }
  return off;
}

const ARMS = [
  ['base', huffEncodeStr],
  ['inv', encInv],
  ['int', encInt]
];
const BIT_ARMS = [
  ['bits', bitsOf],
  ['bits-pair', bitsOfPair]
];

const SHAPES = [
  { label: 'x-req digits', text: '1234567' },
  { label: 'uuid hex', text: '0123456789abcdef0123456789abcdef' },
  { label: 'header line', text: 'content-type:application/json' },
  { label: 'rare chars', text: 'x-{zqwv}:~\\<>' + 'ZQXJVWKZQXJVWKZQXJVWKZQXJVWKZQXJVWK' },
  { label: 'long codes', text: String.fromCharCode(2, 10, 13, 127, 255, 220, 203)
    + '0123456789abcdef' }
];

const a = Buffer.allocUnsafe(4096);
const b = Buffer.allocUnsafe(4096);
for (const shape of SHAPES) {
  const expected = huffEncodeStr(shape.text, a, 0);
  shape.len = expected;
  shape.bytes = Buffer.from(a.subarray(0, expected));
  for (const [label, fn] of ARMS) {
    const n = fn(shape.text, b, 0);
    if (n !== expected || !b.subarray(0, n).equals(shape.bytes)) {
      throw new Error(`${shape.label}: ${label} disagrees (${n} vs ${expected})`);
    }
  }
  for (const [label, fn] of BIT_ARMS) {
    if (fn(shape.text) !== bitsOf(shape.text)) {
      throw new Error(`${shape.label}: ${label} disagrees`);
    }
  }
}

// differential fuzz over random printable strings
let seed = 12345;
function rnd() {
  seed = (seed * 1103515245 + 12345) >>> 0;
  return seed;
}
for (let t = 0; t < 20000; t++) {
  const len = 1 + (rnd() % 48);
  let s = '';
  for (let i = 0; i < len; i++) {
    s += String.fromCharCode(rnd() & 0xff);
  }
  const expected = huffEncodeStr(s, a, 0);
  const bytes = Buffer.from(a.subarray(0, expected));
  for (const [, fn] of ARMS) {
    const n = fn(s, b, 0);
    if (n !== expected || !b.subarray(0, n).equals(bytes)) {
      throw new Error(`fuzz disagrees on ${JSON.stringify(s)}`);
    }
  }
}

const ROUNDS = Number(process.argv[2] || 4);
const N = 200000;
function median(v) {
  const s = v.slice().sort((x, y) => x - y);
  return s[s.length >> 1];
}
function time(fn, shape, n) {
  let sink = 0;
  const t0 = Number(process.hrtime.bigint());
  for (let i = 0; i < n; i++) {
    sink += fn(shape.text, b, 0);
  }
  if (sink !== n * shape.len) {
    throw new Error('bad sink');
  }
  return (Number(process.hrtime.bigint()) - t0) / n;
}
function timeBits(fn, shape, n) {
  let sink = 0;
  const t0 = Number(process.hrtime.bigint());
  for (let i = 0; i < n; i++) {
    sink += fn(shape.text);
  }
  if (sink !== n * bitsOf(shape.text)) {
    throw new Error('bad bits sink');
  }
  return (Number(process.hrtime.bigint()) - t0) / n;
}

console.log(`rounds=${ROUNDS} iterations/sample=${N}; 20 000 fuzz strings, all arms byte-identical`);
for (const shape of SHAPES) {
  for (const [, fn] of ARMS) {
    time(fn, shape, 20000);
  }
  const samples = new Map(ARMS.map(([label]) => [label, []]));
  for (let r = 0; r < ROUNDS; r++) {
    for (const [label, fn] of ARMS) {
      samples.get(label).push(time(fn, shape, N));
    }
  }
  const parts = ARMS.map(([label]) => {
    const s = samples.get(label);
    return `${label}=${median(s).toFixed(1)}[${Math.min(...s).toFixed(1)},${Math.max(...s).toFixed(1)}]`;
  });
  console.log(`${shape.label.padEnd(13)} ${parts.join('  ')}`);
}
const bsamples = new Map(BIT_ARMS.map(([label]) => [label, []]));
for (const shape of SHAPES) {
  timeBits(bitsOf, shape, 20000);
  timeBits(bitsOfPair, shape, 20000);
}
for (let r = 0; r < ROUNDS; r++) {
  for (const shape of SHAPES) {
    for (const [label, fn] of BIT_ARMS) {
      bsamples.get(label).push(timeBits(fn, shape, N));
    }
  }
}
console.log('bits (all shapes together):'
  + BIT_ARMS.map(([label]) => {
    const s = bsamples.get(label);
    return ` ${label}=${median(s).toFixed(1)}[${Math.min(...s).toFixed(1)},${Math.max(...s).toFixed(1)}]`;
  }).join(''));

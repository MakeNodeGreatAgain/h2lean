// Differential check of lib/hpack.js's Huffman decoder against the trie walk
// it replaced, over random and crafted byte strings. The reference is kept
// here verbatim from the old decoder so it cannot drift with the library.
'use strict';

const { HUFF_BITS, HUFF_CODES } = require('../lib/hpack-data');
const { huffDecode, huffEncode } = require('../lib/hpack');

const EOS = 256;
const TR_LEAF = new Int32Array(1 + 257 * 30).fill(-1);
const TR_LEFT = new Int32Array(1 + 257 * 30);
const TR_RIGHT = new Int32Array(1 + 257 * 30);
{
  let nodes = 1;
  for (let s = 0; s <= EOS; s++) {
    let node = 0;
    for (let i = HUFF_BITS[s] - 1; i >= 0; i--) {
      if ((HUFF_CODES[s] >>> i) & 1) {
        if (TR_RIGHT[node] === 0) {
          TR_RIGHT[node] = nodes++;
        }
        node = TR_RIGHT[node];
      } else {
        if (TR_LEFT[node] === 0) {
          TR_LEFT[node] = nodes++;
        }
        node = TR_LEFT[node];
      }
    }
    TR_LEAF[node] = s;
  }
}

function reference(src, start, end, dst) {
  let node = 0;
  let out = 0;
  let tail = 0;
  for (let i = start; i < end; i++) {
    const byte = src[i];
    for (let k = 7; k >= 0; k--) {
      node = ((byte >>> k) & 1) ? TR_RIGHT[node] : TR_LEFT[node];
      const sym = TR_LEAF[node];
      if (sym !== -1) {
        if (sym === EOS) {
          return -1;
        }
        dst[out++] = sym;
        node = 0;
        tail = 0;
      } else {
        tail++;
      }
    }
  }
  if (tail > 7) {
    return -1;
  }
  if (tail > 0 && (src[end - 1] & ((1 << tail) - 1)) !== (1 << tail) - 1) {
    return -1;
  }
  return out;
}

module.exports = { reference };

if (require.main === module) {
  const dstA = Buffer.allocUnsafe(4096);
  const dstB = Buffer.allocUnsafe(4096);
  const N = Number(process.argv[2] || 200000);
  let checked = 0;
  let bad = 0;

  function check(src, start, end, label) {
    const a = huffDecode(src, start, end, dstA);
    const b = reference(src, start, end, dstB);
    checked++;
    if (a !== b || (a > 0 && !dstA.subarray(0, a).equals(dstB.subarray(0, a)))) {
      if (bad < 12) {
        console.error(`${label}: new=${a} old=${b} ${Buffer.from(src.subarray(start, end)).toString('hex')}`);
      }
      bad++;
    }
  }

  // Random octets: most are invalid, and the two decoders must reject together.
  const rand = Buffer.allocUnsafe(64);
  for (let r = 0; r < N; r++) {
    const len = r % 65;
    for (let i = 0; i < len; i++) {
      rand[i] = Math.floor(Math.random() * 256);
    }
    check(rand, 0, len, 'random');
  }

  // Well-formed encodings of random strings, including the long-code symbols.
  const plain = Buffer.allocUnsafe(128);
  const enc = Buffer.allocUnsafe(512);
  for (let r = 0; r < N; r++) {
    const len = r % 129;
    for (let i = 0; i < len; i++) {
      plain[i] = Math.floor(Math.random() * 256);
    }
    const e = huffEncode(plain, 0, len, enc, 0);
    check(enc, 0, e, 'encoded');
    // Every truncation of a valid encoding is either a valid shorter message
    // (when it lands on a code boundary) or a padding/EOS case.
    if (e > 1) {
      check(enc, 0, e - 1, 'truncated');
    }
  }

  // Every possible single-byte value, and EOS/padding tails.
  for (let b = 0; b < 256; b++) {
    rand[0] = b;
    check(rand, 0, 1, 'byte');
    for (let pad = 1; pad < 8; pad++) {
      rand[1] = 0xff & (0xff << (8 - pad));
      check(rand, 0, 2, 'pad');
    }
  }

  console.log(`${checked} cases, ${bad} mismatches`);
  if (bad !== 0) {
    process.exitCode = 1;
  }
}

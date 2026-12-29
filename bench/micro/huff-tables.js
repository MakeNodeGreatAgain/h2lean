// Shared Huffman tables and corpus for the Huffman ABBA benches. FAST/trie built exactly as
// lib/hpack.js builds them from lib/hpack-data (which is generated and exported).
// The shipped codec (lib/hpack.js) is the verify oracle.

'use strict';

const { HUFF_BITS, HUFF_CODES } = require('../../lib/hpack-data');
const real = require('../../lib/hpack');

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

const FAST = new Int32Array(256).fill(-1);
for (let s = 0; s < EOS; s++) {
  const bits = HUFF_BITS[s];
  if (bits === 0 || bits > 8) {
    continue;
  }
  const code = HUFF_CODES[s];
  const count = 1 << (8 - bits);
  for (let k = 0; k < count; k++) {
    FAST[(code << (8 - bits)) | k] = (s << 8) | bits;
  }
}

// Corpus: typical header values, a short status, rare long-code octets, long text.
const STRINGS = {
  hex32: '9f2c1d4e01ab23cd9f2c1d4e01ab23cd',
  ascii: 'text/plain; charset=utf-8',
  short: '200',
  digits7: '1234567',
  rare: '\x00\x01\x02\xff\xfe\x80\x00\x01\x02\xff\xfe\x80',
  long: 'the quick brown fox jumps over the lazy dog. '.repeat(12)
};

// Huffman-encoded octets of a corpus string, via the shipped string encoder.
function encode(s) {
  const buf = Buffer.allocUnsafe(s.length * 4 + 8);
  const end = real.huffEncodeStr(s, buf, 0);
  return buf.subarray(0, end);
}

const ENC = {};
for (const [k, s] of Object.entries(STRINGS)) {
  ENC[k] = encode(s);
}

// Deterministic fuzz corpus of random latin1 strings (lengths 0..64).
function fuzzStrings(count) {
  let seed = 12345;
  const rnd = () => (seed = (seed * 1103515245 + 12345) & 0x7fffffff) / 0x7fffffff;
  const out = [];
  for (let t = 0; t < count; t++) {
    const len = Math.floor(rnd() * 65);
    let s = '';
    for (let i = 0; i < len; i++) {
      s += String.fromCharCode(Math.floor(rnd() * 256));
    }
    out.push(s);
  }
  return out;
}

// Verify a decode variant against the shipped huffDecode: corpus roundtrips,
// 20000 fuzz strings (lengths 0..64), and corrupted padding tails.
function verifyDecode(fn, label) {
  const assert = require('node:assert/strict');
  const d1 = Buffer.allocUnsafe(4096);
  const d2 = Buffer.allocUnsafe(4096);
  const check = (enc, tag) => {
    const n0 = real.huffDecode(enc, 0, enc.length, d1);
    const n1 = fn(enc, 0, enc.length, d2);
    assert.equal(n1, n0, `${label} ${tag}: count`);
    if (n0 >= 0) {
      assert.deepEqual(d2.subarray(0, n1), d1.subarray(0, n0), `${label} ${tag}: bytes`);
    }
    return n0;
  };
  for (const [name, s] of Object.entries(STRINGS)) {
    const n0 = check(ENC[name], name);
    assert.equal(d1.subarray(0, n0).toString('latin1'), s, `${label} ${name}: roundtrip`);
  }
  let t = 0;
  for (const s of fuzzStrings(20000)) {
    const enc = encode(s);
    check(enc, `fuzz${t}`);
    if (enc.length > 0) {
      const bad = Buffer.from(enc);
      bad[bad.length - 1] ^= 1;
      check(bad, `fuzz${t}bad`);
    }
    t++;
  }
}

module.exports = { EOS, TR_LEAF, TR_LEFT, TR_RIGHT, FAST, STRINGS, ENC, encode, fuzzStrings, real, verifyDecode };

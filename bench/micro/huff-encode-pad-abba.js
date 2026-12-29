// lib/hpack.js huffEncodeStr() exponentiations. Two sites:
//  * split path (rare 19-30 bit codes): `code & (2 ** rest - 1)`
//  * padding tail (once per encoded string): `(2 ** (8 - nbits) - 1)`
// Arm B replaces both with typed-array mask loads (MASK30[rest], PAD8[nbits]).
// Arm A is the shipped exported huffEncodeStr itself; B is a verbatim copy with
// only those two expressions changed. Item 67 rejected per-octet inverse tables;
// this is the once-per-string tail, a different site.
//
//   node bench/micro/huff-encode-pad-abba.js --verify
//   node bench/micro/huff-encode-pad-abba.js --rounds=6

'use strict';

const assert = require('node:assert/strict');
const { entry } = require('./abba-harness');
const { HUFF_BITS, HUFF_CODES } = require('../../lib/hpack-data');
const { STRINGS, fuzzStrings, real } = require('./huff-tables');

// MASK30[k] = (1 << k) - 1; rest <= 6 in practice (nbits < 8, b <= 30), 31 for safety.
const MASK30 = new Int32Array(31);
for (let k = 0; k < 31; k++) {
  MASK30[k] = (1 << k) - 1;
}
// PAD8[k] = (1 << (8 - k)) - 1, k = nbits in 1..7 at the tail.
const PAD8 = new Int32Array(8);
for (let k = 1; k < 8; k++) {
  PAD8[k] = (1 << (8 - k)) - 1;
}

// Verbatim copy of lib/hpack.js huffEncodeStr with the two mask loads.
function encodePad(s, dst, off) {
  let acc = 0;
  let nbits = 0;
  for (let i = 0; i < s.length; i++) {
    const sym = s.charCodeAt(i) & 0xff;
    const b = HUFF_BITS[sym];
    const code = HUFF_CODES[sym];
    const room = 31 - nbits;
    if (b <= room) {
      acc = (acc << b) | code;
      nbits += b;
    } else {
      acc = (acc << room) | (code >>> (b - room));
      nbits = 31;
      while (nbits >= 8) {
        nbits -= 8;
        dst[off++] = (acc >>> nbits) & 0xff;
        acc &= (1 << nbits) - 1;
      }
      const rest = b - room;
      acc = (acc << rest) | (code & MASK30[rest]);
      nbits += rest;
    }
    while (nbits >= 8) {
      nbits -= 8;
      dst[off++] = (acc >>> nbits) & 0xff;
      acc &= (1 << nbits) - 1;
    }
  }
  if (nbits > 0) {
    dst[off++] = (acc << (8 - nbits)) | PAD8[nbits];
  }
  return off;
}

const DST = Buffer.allocUnsafe(8192);

const cases = {
  hex32: { N: 2000000 },
  ascii: { N: 2000000 },
  short: { N: 8000000 },
  digits7: { N: 4000000 },
  rare: { N: 1000000 },
  long: { N: 200000 },
  calibration: { N: 2000000, calibrate: true }
};

function build(arm, name) {
  const key = name === 'calibration' ? 'hex32' : name;
  const s = STRINGS[key];
  const fn = (arm === 'B' && name !== 'calibration') ? encodePad : real.huffEncodeStr;
  return { s, fn };
}

function verify() {
  const d1 = Buffer.allocUnsafe(8192);
  const d2 = Buffer.allocUnsafe(8192);
  const check = (s, tag) => {
    const n1 = real.huffEncodeStr(s, d1, 0);
    const n2 = encodePad(s, d2, 0);
    assert.equal(n2, n1, `${tag}: length`);
    assert.deepEqual(d2.subarray(0, n2), d1.subarray(0, n1), `${tag}: bytes`);
  };
  for (const [name, s] of Object.entries(STRINGS)) {
    check(s, name);
  }
  let t = 0;
  for (const s of fuzzStrings(20000)) {
    check(s, `fuzz${t++}`);
  }
  // every single octet, to hit every code length including the split path
  for (let c = 0; c < 256; c++) {
    check(String.fromCharCode(c), `octet${c}`);
  }
  console.log('verify: B byte-identical to shipped huffEncodeStr on corpus + 20000 fuzz + all 256 octets');
}

entry({
  script: __filename,
  cases,
  build,
  op: (st) => st.fn(st.s, DST, 0),
  verify,
  describe: 'A = shipped huffEncodeStr, B = typed mask loads at the split path and '
    + 'padding tail, calibration = identical code both arms.'
});

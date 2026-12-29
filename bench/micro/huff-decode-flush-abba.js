// lib/hpack.js huffDecode() FAST path: the shipped `while (shift >= 8) { shift -= 8; pos++; }`.
// Invariant: shift < 8 before the add, FAST code length <= 8, so shift < 16 after —
// the loop body runs at most once. Arm B replaces while with if (provably identical).
// The huffDecodePieces twin has the same bound (shift < 8, clen <= 8); a kept change
// applies to both, pinned by test/hpack.test.js.
//
//   node bench/micro/huff-decode-flush-abba.js --verify
//   node bench/micro/huff-decode-flush-abba.js --rounds=6

'use strict';

const { entry } = require('./abba-harness');
const { ENC, verifyDecode } = require('./huff-tables');
const { shipped, flushIf } = require('./huff-walks');

const DST = Buffer.allocUnsafe(4096);

const cases = {
  hex32: { N: 2000000 },
  ascii: { N: 2000000 },
  short: { N: 8000000 },
  rare: { N: 1000000 },
  long: { N: 200000 },
  calibration: { N: 2000000, calibrate: true }
};

function build(arm, name) {
  const key = name === 'calibration' ? 'hex32' : name;
  const enc = ENC[key];
  const fn = (arm === 'B' && name !== 'calibration') ? flushIf : shipped;
  return { enc, fn };
}

entry({
  script: __filename,
  cases,
  build,
  op: (s) => s.fn(s.enc, 0, s.enc.length, DST),
  verify: () => {
    verifyDecode(shipped, 'A');
    verifyDecode(flushIf, 'B');
    console.log('verify: A and B match the shipped huffDecode on corpus + 20000 fuzz cases (valid and corrupted)');
  },
  describe: 'A = shipped huffDecode walk, B = while->if on the FAST flush '
    + '(provably <=1 iteration), calibration = identical code both arms.'
});

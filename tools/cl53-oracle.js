// The content-length bound predicate vs a BigInt oracle. The library rule (in
// _requestProblem after NUM_RE): refuse a content-length whose value exceeds 2^53, because
// the promise is consumed as a JS number (stream._expLen = +promised) and past 2^53 a number
// no longer distinguishes unit steps. The predicate is digits-only input, in nghttp2's own
// order: a string shorter than 16 octets is below the bound with no arithmetic; the leading
// zeros parse_uint() accepts are skipped next; 17 significant digits are past the bound with
// no parse; exactly 16 go through a BigInt compare.
//
// The candidates checked on the same cases: the byte-compare form this replaced, and the
// raw-string variant from out/2pow53.js (no zero skip), to show what the skip changes.
// The timing block at the bottom prices the hybrid against the byte-compare form on the
// call shapes the validator sees.
'use strict';

// the hybrid now in lib/server/Http2ServerSession.js
function clPast53(value) {
  const len = value.length;
  if (len < 16) {
    return false;
  }
  let start = 0;
  while (value.charCodeAt(start) === 48) {
    start++;
  }
  const digits = len - start;
  if (digits !== 16) {
    return digits > 16;
  }
  return BigInt(value.slice(start)) > 9007199254740992n;
}

// the byte-compare form this replaced
const LIMIT_DIGITS = '9007199254740992'.split('').map((c) => c.charCodeAt(0) - 48);
function clPast53Bytes(value) {
  let start = 0;
  const len = value.length;
  while (value.charCodeAt(start) === 48) {
    start++;
  }
  const digits = len - start;
  if (digits !== 16) {
    return digits > 16;
  }
  if (value.charCodeAt(start) !== 57) {
    return false;
  }
  for (let i = 1; i < 16; i++) {
    const d = value.charCodeAt(start + i) - 48;
    if (d !== LIMIT_DIGITS[i]) {
      return d > LIMIT_DIGITS[i];
    }
  }
  return false;
}

// the raw-string variant: no leading-zero skip
function rawLengthPredicate(value) {
  if (value.length !== 16) {
    return value.length > 16;
  }
  if (value.charCodeAt(0) !== 57) {
    return false;
  }
  for (let i = 1; i < 16; i++) {
    const d = value.charCodeAt(i) - 48;
    if (d !== LIMIT_DIGITS[i]) {
      return d > LIMIT_DIGITS[i];
    }
  }
  return false;
}

const oracle = (value) => BigInt(value) > BigInt(2) ** 53n;

const crafted = [
  '0', '1', '00', '0000000000000000000000000000000000000000000001',
  '9007199254740991', '9007199254740992', '9007199254740993',
  '09007199254740992', '009007199254740992', '0009007199254740993',
  '99999999999999999999999', '9999999999999999', '99999999999999999',
  '8999999999999999', '9000000000000000', '90071992547409920000',
  '0'.repeat(64) + '9007199254740993', '0'.repeat(64),
  '00000000000000000000000000000000000000000000000000000000000000001',
  '0000000000000000', '00000000000000000001'
];

let bad = 0;
let badBytes = 0;
let badRaw = 0;
let checked = 0;
const check = (v) => {
  const want = oracle(v);
  checked++;
  if (clPast53(v) !== want) {
    bad++;
    if (bad <= 10) {
      console.log('MISMATCH   ' + JSON.stringify(v) + ' want refuse=' + want);
    }
  }
  if (clPast53Bytes(v) !== want) {
    badBytes++;
    if (badBytes <= 10) {
      console.log('BYTES mismatch ' + JSON.stringify(v) + ' want refuse=' + want);
    }
  }
  if (rawLengthPredicate(v) !== want) {
    badRaw++;
    if (badRaw <= 10) {
      console.log('RAW-variant mismatch ' + JSON.stringify(v) + ' want refuse=' + want +
        ' (value=' + BigInt(v) + ')');
    }
  }
};

for (const v of crafted) {
  check(v);
}

// every 15..18-digit string over a small alphabet neighbourhood of the boundary
for (let n = 9007199254740980n; n <= 9007199254741000n; n++) {
  check(n.toString());
}
// padded forms of the boundary neighbourhood
for (let pad = 1; pad <= 8; pad++) {
  for (let n = 9007199254740990n; n <= 9007199254740994n; n++) {
    check('0'.repeat(pad) + n.toString());
  }
}

// fuzz: random digit strings of length 1..40, biased toward leading zeros and 9s
let seed = 12345;
const rnd = () => {
  seed = (seed * 1103515245 + 12345) & 0x7fffffff;
  return seed / 0x7fffffff;
};
for (let i = 0; i < 200000; i++) {
  const len = 1 + Math.floor(rnd() * 40);
  let s = '';
  if (rnd() < 0.3) {
    const z = Math.floor(rnd() * len);
    s = '0'.repeat(z);
    for (let k = z; k < len; k++) {
      s += rnd() < 0.5 ? '9' : String(Math.floor(rnd() * 10));
    }
  } else {
    for (let k = 0; k < len; k++) {
      s += String(Math.floor(rnd() * 10));
    }
  }
  check(s);
}

console.log(`checked ${checked} values: hybrid mismatches ${bad}, ` +
  `byte-compare mismatches ${badBytes}, raw-variant mismatches ${badRaw}`);

// ---- timing, identical call shapes, 2M calls per arm, median of 3
const shapes = {
  'short (5 digits)': '12345',
  'padded 20': '00000000000000000001',
  'exactly 2^53': '9007199254740992',
  'past 2^53 (16)': '9007199254740993',
  'padded giant': '0'.repeat(4096) + '9007199254740993'
};
for (const [label, value] of Object.entries(shapes)) {
  const arms = [['hybrid', clPast53], ['bytes', clPast53Bytes]];
  const line = arms.map(([name, fn]) => {
    const rounds = [];
    for (let r = 0; r < 3; r++) {
      const iters = 2_000_000;
      let sink = 0;
      const t0 = process.hrtime.bigint();
      for (let i = 0; i < iters; i++) {
        sink += fn(value) ? 1 : 0;
      }
      const t1 = process.hrtime.bigint();
      if (sink === 12345) {
        console.log('');
      }
      rounds.push(Number(t1 - t0) / iters);
    }
    rounds.sort((a, b) => a - b);
    return name + ' ' + rounds[1].toFixed(2) + ' ns';
  });
  console.log(label.padEnd(20) + '  ' + line.join('  vs  '));
}

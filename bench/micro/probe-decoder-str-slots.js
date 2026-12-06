// Decoder.str() allocation probe: the real decoder over fresh, unique inbound
// blocks. The encoder's table is disabled, so every field line is a literal and
// str() runs once for its name and once for its value -- the shape that pays for
// the per-call { value, p } object. The block is different on every decode, so
// no session-level header shape cache is involved.
//   node bench/micro/probe-decoder-str-slots.js [base-hpack.js] [candidate-hpack.js]
// By default the baseline is the previous commit's hpack.js and the candidate is
// the working tree's. Both sources are copied under out/ with their hpack-data
// import re-pointed; no runtime file in lib/ is changed.
'use strict';

const fs = require('node:fs');
const path = require('node:path');
const { execFileSync } = require('node:child_process');

const [, , baseArg, candArg] = process.argv;
const dataPath = path.resolve('lib/hpack-data.js');
function load(src, name) {
  const code = src.replace("require('./hpack-data')", `require(${JSON.stringify(dataPath)})`);
  const target = path.resolve('out', `hpack-str-slots-${name}.js`);
  fs.writeFileSync(target, code);
  return require(target);
}
const baseSrc = baseArg === undefined
  ? execFileSync('git', ['show', 'HEAD~1:lib/hpack.js'], { encoding: 'utf8' })
  : fs.readFileSync(baseArg, 'utf8');
const base = load(baseSrc, 'base');
const cand = load(fs.readFileSync(candArg || 'lib/hpack.js', 'utf8'), 'cand');

const NAMES = [':method', ':path', ':scheme', ':authority', 'user-agent',
  'x-request-id', 'accept', 'cookie'];
const VALUES = ['GET', '/fresh/00000', 'https', 'example.org',
  'Mozilla/5.0 (compatible)', '0123456789abcdef', '*/*', 'session=00000'];
const NBLOCKS = 4096;
const ITERS = 200000;
const ROUNDS = 5;

const blocks = [];
for (let idx = 0; idx < NBLOCKS; idx++) {
  const enc = new base.Encoder(0, 0);
  const buf = Buffer.allocUnsafe(512);
  let off = 0;
  for (let i = 0; i < NAMES.length; i++) {
    const v = i === 1 ? `/fresh/${idx}`
      : i === 5 ? `${idx.toString(16).padStart(16, '0')}`
        : i === 7 ? `session=${idx}` : VALUES[i];
    off = enc.write(buf, off, NAMES[i], v, false);
  }
  blocks.push(buf.subarray(0, off));
}

const decBase = new base.Decoder(4096);
const decCand = new cand.Decoder(4096);
const outBase = [], outCand = [];
for (let idx = 0; idx < NBLOCKS; idx++) {
  const blk = blocks[idx];
  if (decBase.decode(blk, 0, blk.length, outBase) !==
      decCand.decode(blk, 0, blk.length, outCand) ||
      String(outBase) !== String(outCand)) {
    console.error('decoder outputs differ');
    process.exit(1);
  }
}

function arm(mod) {
  const dec = new mod.Decoder(4096);
  const sink = [];
  for (let i = 0; i < 10000; i++) {
    dec.decode(blocks[i % NBLOCKS], 0, blocks[i % NBLOCKS].length, sink);
  }
  const t0 = process.hrtime.bigint();
  for (let i = 0; i < ITERS; i++) {
    const blk = blocks[i % NBLOCKS];
    dec.decode(blk, 0, blk.length, sink);
  }
  if (sink.length !== NAMES.length * 2) {
    process.exit(1);
  }
  return Number(process.hrtime.bigint() - t0) / ITERS;
}

const a = [], b = [];
for (let r = 0; r < ROUNDS; r++) {
  const a1 = arm(base), b1 = arm(cand);
  const b2 = arm(cand), a2 = arm(base);
  a.push((a1 + a2) / 2);
  b.push((b1 + b2) / 2);
  console.log(`round ${r + 1}: base ${a[r].toFixed(1)}ns  cand ${b[r].toFixed(1)}ns`);
}
const mean = (xs) => xs.reduce((s, x) => s + x, 0) / xs.length;
const ma = mean(a), mb = mean(b);
console.log(`mean: base ${ma.toFixed(1)}ns/decode  cand ${mb.toFixed(1)}ns/decode` +
  ` -> ${((mb / ma - 1) * 100).toFixed(1)}% (${(ma - mb).toFixed(1)}ns, ` +
  `${((ma - mb) / NAMES.length).toFixed(2)}ns/field line)`);

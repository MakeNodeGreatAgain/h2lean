// Decode-granularity A/B for the short-code table in lib/hpack.js. Both arms
// take the same (src, start, end, dst) call, decode the same block and return
// the same byte count; one arm is the trie walk the table replaced.
'use strict';

const { huffDecode, huffEncode } = require('../../lib/hpack');
const { reference } = require('../../tools/probe-huff');

const ROUNDS = Number(process.argv[2] || 5);
const N = 20000;

const SHAPES = [
  {
    label: 'short-fields',
    text: 'accept:*/*user-agent:h2load/1.1content-type:application/jsonx-req:0123456789'
  },
  {
    label: 'mixed',
    text: ':method:GET:scheme:https:path:/api/v1/items/12345?sort=desc&limit=100'
      + 'authority:example.comcache-control:max-age=3600etag:W/"a1b2c3d4"'
  },
  {
    label: 'long-rare',
    text: 'x-zqwv:'
      + 'ZQXJVWKZQXJVWKZQXJVWKZQXJVWKZQXJVWKZQXJVWKZQXJVWKZQXJVWKZQXJVWK'
  }
];

function median(values) {
  const sorted = values.slice().sort((a, b) => a - b);
  return sorted[sorted.length >> 1];
}

function measure(fn, shape, target) {
  const { src } = shape;
  let sink = 0;
  const t0 = Number(process.hrtime.bigint());
  for (let i = 0; i < N; i++) {
    sink += fn(src, 0, src.length, target);
  }
  const ns = (Number(process.hrtime.bigint()) - t0) / N;
  if (sink !== N * shape.decoded) {
    throw new Error(`bad decode: ${sink}`);
  }
  return ns;
}

for (const shape of SHAPES) {
  const plain = Buffer.from(shape.text, 'latin1');
  const enc = Buffer.allocUnsafe(plain.length * 2 + 16);
  const size = huffEncode(plain, 0, plain.length, enc, 0);
  shape.src = enc.subarray(0, size);
  shape.decoded = huffDecode(shape.src, 0, size, Buffer.allocUnsafe(plain.length + 16));
  if (shape.decoded !== plain.length) {
    throw new Error('round trip failed');
  }
}

const dst = Buffer.allocUnsafe(1024);
console.log(`rounds=${ROUNDS} iterations/sample=${N}`);
for (const shape of SHAPES) {
  // Warm both arms before the first sample.
  measure(huffDecode, shape, dst);
  measure(reference, shape, dst);
  const fast = [];
  const old = [];
  for (let round = 0; round < ROUNDS; round++) {
    fast.push(measure(huffDecode, shape, dst));
    old.push(measure(reference, shape, dst));
    old.push(measure(reference, shape, dst));
    fast.push(measure(huffDecode, shape, dst));
  }
  const f = median(fast);
  const o = median(old);
  console.log(`${shape.label.padEnd(13)} table=${f.toFixed(1)} ns  trie=${o.toFixed(1)} ns`
    + `  ratio=${(f / o).toFixed(3)}  table[${fast.map((v) => v.toFixed(1)).join(',')}]`
    + `  trie[${old.map((v) => v.toFixed(1)).join(',')}]`);
}

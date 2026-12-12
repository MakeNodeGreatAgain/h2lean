// Probe for the decoder scratch's release-when-idle rule (OPTIMIZATION.md
// item 92): a literal that grew the scratch must not pin its size -- the buffer
// is rebuilt at the initial size one setImmediate later, so decoding the same
// large literal again after the check phase has to grow (and allocate) once
// more. Without the rule the second decode reuses the grown buffer and
// allocates nothing.
//
//   node bench/micro/scratch-probe.js [valueOctets]
//
// arrayBuffers counts Buffer allocations exactly, so the printed deltas are the
// allocations the two decodes made: the second delta being of the same order as
// the first is the release happening; ~0 would mean the grown size was kept.
'use strict';

const { Decoder, huffEncode, writeInt } = require('../../lib/hpack.js');

const N = Number(process.argv[2] || (1 << 20)); // one field value, octets
const value = Buffer.alloc(N, 0x61); // 'a' has a 5-bit Huffman code

// One literal field line, new name, never indexed off: 0x00 prefix, empty name,
// then the Huffman-coded value with the 0x80 flag and a 7-bit length prefix.
const enc = Buffer.alloc(N + 64);
const huff = Buffer.alloc(N + 16);
const huffLen = huffEncode(value, 0, N, huff, 0);
let off = 0;
enc[off++] = 0x00; // literal, new name, no index
enc[off++] = 0x00; // name: empty, not Huffman-coded
off = writeInt(enc, off, huffLen, 7, 0x80);
huff.copy(enc, off); off += huffLen;
const block = enc.subarray(0, off);

const dec = new Decoder(4096);
const out = new Array(256);

const before1 = process.memoryUsage().arrayBuffers;
const fields = dec.decode(block, 0, block.length, out);
const after1 = process.memoryUsage().arrayBuffers;

setImmediate(() => {
  const before2 = process.memoryUsage().arrayBuffers;
  dec.decode(block, 0, block.length, out);
  const after2 = process.memoryUsage().arrayBuffers;
  console.log(`value=${N}B huffman=${huffLen}B fields=${fields} ` +
    `alloc1=${after1 - before1} alloc2=${after2 - before2} ` +
    '(alloc2 of the order of alloc1 = the grown scratch was released)');
});

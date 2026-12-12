// Paired probe for the process-level decoder scratch: how much does one fresh
// Decoder allocate, and what do N fresh Decoders cost the process? The only
// difference between the trees is the scratch: one Buffer.allocUnsafe(4096) per
// Decoder before, one process-level buffer at require time after.
//
//   node out/scratch-shared-probe.js [N]   (run in each tree; the between-tree
//   difference of the arrayBuffers delta is the per-Decoder scratch)
//
// arrayBuffers counts Buffer allocations exactly; heapUsed does not (Buffer
// backing stores are external) and RSS blurs them through the 8 KiB pool slabs.
'use strict';

const { Decoder } = require('../../lib/hpack.js');

const N = Number(process.argv[2] || 20000);
const held = [];

const before = process.memoryUsage();
for (let i = 0; i < N; i++) {
  held.push(new Decoder(4096));
}
const after = process.memoryUsage();

const abDelta = after.arrayBuffers - before.arrayBuffers;
console.log(JSON.stringify({
  decoders: N,
  abDelta,
  abPerDecoder: abDelta / N,
  rssDelta: after.rss - before.rss
}));

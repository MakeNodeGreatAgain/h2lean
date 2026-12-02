// FNV-1a (the shape cache's hash, lib/server/Http2ServerSession.js hashBlock) against MurmurHash3 x86 32 and
// xxHash32, at the sizes a header block actually comes in: a whole block is a subarray that
// starts at the front of the session's header buffer (offset 0, aligned), a block that a
// socket read split travels as pieces and the range starts at an arbitrary offset inside the
// first view (unaligned). Murmur and xxHash read 4 octets at a time, so the alignment of
// that offset changes which path they take -- the aligned and the unaligned arm are both
// here, and the aligned arm is the only one where a Uint32Array view is even legal.
//
// The pieces shape is measured in the two forms a swap could take: incremental over the
// views (what lib/server/Http2ServerSession.js hashPieces does for FNV today, no allocation, murmur/xxh carry
// a <4 or <16 byte state across piece boundaries), and concat-then-hash (one buffer copy
// per request, then the plain block hash). The incumbent column is the true incremental
// FNV, mirroring lib/server/Http2ServerSession.js hashPieces -- not concat+FNV.
//
// Correctness context, read from lib/server/Http2ServerSession.js before trusting any winner: the shape cache
// key is the hash, but a hash collision cannot serve the wrong fields -- the hit branch
// byte-compares the block (hit.block.equals / pieceEquals) and a mismatch simply replaces
// the older entry. Any 32-bit hash is therefore equally correct; the question is only speed
// at these sizes.
'use strict';

// ---- the incumbent, copied line-for-line from lib/server/Http2ServerSession.js hashBlock
function fnv1a(buf) {
  let h = 0x811c9dc5;
  for (let i = 0; i < buf.length; i++) {
    h = Math.imul(h ^ buf[i], 0x01000193);
  }
  return h >>> 0;
}

// the incumbent over views, mirroring lib/server/Http2ServerSession.js hashPieces' inner loop
function fnvPieces(pieces) {
  let h = 0x811c9dc5;
  for (let i = 0; i < pieces.length; i++) {
    const p = pieces[i];
    for (let k = 0; k < p.length; k++) {
      h = Math.imul(h ^ p[k], 0x01000193);
    }
  }
  return h >>> 0;
}

// ---- MurmurHash3 x86 32, the reference algorithm. The aligned arm reads through a
// Uint32Array (little-endian native order, the same octets the byte loop composes).
function murmur3_32(buf) {
  let h1 = 0;
  const c1 = 0xcc9e2d51;
  const c2 = 0x1b873593;
  const len = buf.length;
  const nblocks = len >> 2;
  if ((buf.byteOffset & 3) === 0) {
    const view = new Uint32Array(buf.buffer, buf.byteOffset, nblocks);
    for (let i = 0; i < nblocks; i++) {
      let k = view[i];
      k = Math.imul(k, c1);
      k = (k << 15) | (k >>> 17);
      k = Math.imul(k, c2);
      h1 ^= k;
      h1 = (h1 << 13) | (h1 >>> 19);
      h1 = (Math.imul(h1, 5) + 0xe6546b64) | 0;
    }
  } else {
    for (let i = 0; i < nblocks; i++) {
      const offset = i << 2;
      let k = buf[offset] | (buf[offset + 1] << 8) | (buf[offset + 2] << 16) |
        (buf[offset + 3] << 24);
      k = Math.imul(k, c1);
      k = (k << 15) | (k >>> 17);
      k = Math.imul(k, c2);
      h1 ^= k;
      h1 = (h1 << 13) | (h1 >>> 19);
      h1 = (Math.imul(h1, 5) + 0xe6546b64) | 0;
    }
  }
  let k1 = 0;
  const tailOffset = nblocks << 2;
  const tail = len & 3;
  if (tail >= 3) {
    k1 ^= buf[tailOffset + 2] << 16;
  }
  if (tail >= 2) {
    k1 ^= buf[tailOffset + 1] << 8;
  }
  if (tail >= 1) {
    k1 ^= buf[tailOffset];
    k1 = Math.imul(k1, c1);
    k1 = (k1 << 15) | (k1 >>> 17);
    k1 = Math.imul(k1, c2);
    h1 ^= k1;
  }
  h1 ^= len;
  h1 ^= h1 >>> 16;
  h1 = Math.imul(h1, 0x85ebca6b);
  h1 ^= h1 >>> 13;
  h1 = Math.imul(h1, 0xc2b2ae35);
  h1 ^= h1 >>> 16;
  return h1 >>> 0;
}

// Murmur over the views, state carried across piece boundaries: up to three pending
// bytes accumulate the same tail word the block version's switch builds.
function murmur3Pieces(pieces) {
  let h1 = 0;
  let k1 = 0;
  let ntail = 0;
  let len = 0;
  const c1 = 0xcc9e2d51;
  const c2 = 0x1b873593;
  const round = () => {
    k1 = Math.imul(k1, c1);
    k1 = (k1 << 15) | (k1 >>> 17);
    k1 = Math.imul(k1, c2);
    h1 ^= k1;
    h1 = (h1 << 13) | (h1 >>> 19);
    h1 = (Math.imul(h1, 5) + 0xe6546b64) | 0;
    k1 = 0;
  };
  for (let i = 0; i < pieces.length; i++) {
    const p = pieces[i];
    len += p.length;
    let j = 0;
    if (ntail > 0) {
      while (ntail < 4 && j < p.length) {
        k1 |= p[j++] << (ntail << 3);
        ntail++;
      }
      if (ntail === 4) {
        round();
        ntail = 0;
      } else {
        continue;
      }
    }
    const nblocks = (p.length - j) >> 2;
    for (let b = 0; b < nblocks; b++) {
      const o = j + (b << 2);
      k1 = p[o] | (p[o + 1] << 8) | (p[o + 2] << 16) | (p[o + 3] << 24);
      round();
    }
    j += nblocks << 2;
    for (; j < p.length; j++) {
      k1 |= p[j] << (ntail << 3);
      ntail++;
    }
  }
  if (ntail > 0) {
    // the tail mix: no h1 rotation or multiply -- that is the full-block step only,
    // which is why this is not round()
    k1 = Math.imul(k1, c1);
    k1 = (k1 << 15) | (k1 >>> 17);
    k1 = Math.imul(k1, c2);
    h1 ^= k1;
  }
  h1 ^= len;
  h1 ^= h1 >>> 16;
  h1 = Math.imul(h1, 0x85ebca6b);
  h1 ^= h1 >>> 13;
  h1 = Math.imul(h1, 0xc2b2ae35);
  h1 ^= h1 >>> 16;
  return h1 >>> 0;
}

// ---- xxHash32, the reference algorithm over bytes (the u32 helper composes the same
// little-endian word the aligned variant would read through a view).
const P1 = 2654435761, P2 = 2246822519, P3 = 3266489917, P4 = 668265263, P5 = 374761393;
function rotl(x, n) {
  return (x << n) | (x >>> (32 - n));
}
function u32(buf, i) {
  return buf[i] | (buf[i + 1] << 8) | (buf[i + 2] << 16) | (buf[i + 3] << 24);
}
function xxh32(buf) {
  const len = buf.length;
  let h;
  if (len >= 16) {
    let a1 = (P1 + P2) | 0, a2 = P2 | 0, a3 = 0, a4 = (-P1) | 0;
    const n = len & ~15;
    for (let i = 0; i < n; i += 16) {
      a1 = Math.imul(rotl(a1 + Math.imul(u32(buf, i), P2), 13), P1);
      a2 = Math.imul(rotl(a2 + Math.imul(u32(buf, i + 4), P2), 13), P1);
      a3 = Math.imul(rotl(a3 + Math.imul(u32(buf, i + 8), P2), 13), P1);
      a4 = Math.imul(rotl(a4 + Math.imul(u32(buf, i + 12), P2), 13), P1);
    }
    h = (rotl(a1, 1) + rotl(a2, 7) + rotl(a3, 12) + rotl(a4, 18)) | 0;
  } else {
    h = P5 | 0;
  }
  h = (h + len) | 0;
  let off = len >= 16 ? len & ~15 : 0;
  while (off + 4 <= len) {
    h = (h + Math.imul(u32(buf, off), P3)) | 0;
    h = Math.imul(rotl(h, 17), P4);
    off += 4;
  }
  while (off < len) {
    h = (h + Math.imul(buf[off], P5)) | 0;
    h = Math.imul(rotl(h, 11), P1);
    off++;
  }
  h ^= h >>> 15;
  h = Math.imul(h, P2);
  h ^= h >>> 13;
  h = Math.imul(h, P3);
  h ^= h >>> 16;
  return h >>> 0;
}

// xxHash32 over the views. A 16-octet scratch carries the state across piece boundaries:
// bytes buffer into it until 16, then one stripe; pieces larger than the buffer's remainder
// run their stripes directly off the view. A module-level scratch, because the real swap
// would hold one per module, not allocate per hash.
const SCRATCH = Buffer.allocUnsafe(16);
function xxhPieces(pieces) {
  let v1 = 0, v2 = 0, v3 = 0, v4 = 0;
  let init = false;
  let nbuf = 0;
  let len = 0;
  const stripe = (src, at) => {
    v1 = Math.imul(rotl(v1 + Math.imul(u32(src, at), P2), 13), P1);
    v2 = Math.imul(rotl(v2 + Math.imul(u32(src, at + 4), P2), 13), P1);
    v3 = Math.imul(rotl(v3 + Math.imul(u32(src, at + 8), P2), 13), P1);
    v4 = Math.imul(rotl(v4 + Math.imul(u32(src, at + 12), P2), 13), P1);
  };
  for (let i = 0; i < pieces.length; i++) {
    const p = pieces[i];
    len += p.length;
    let j = 0;
    if (!init) {
      while (j < p.length && nbuf < 16) {
        SCRATCH[nbuf++] = p[j++];
      }
      if (nbuf === 16) {
        v1 = (P1 + P2) | 0; v2 = P2 | 0; v3 = 0; v4 = (-P1) | 0;
        init = true;
        stripe(SCRATCH, 0);
        nbuf = 0;
      }
      if (!init) {
        continue;
      }
    } else if (nbuf > 0) {
      const need = 16 - nbuf;
      const avail = p.length - j;
      const take = avail < need ? avail : need;
      p.copy(SCRATCH, nbuf, j, j + take);
      nbuf += take;
      j += take;
      if (nbuf === 16) {
        stripe(SCRATCH, 0);
        nbuf = 0;
      } else {
        continue;
      }
    }
    while (p.length - j >= 16) {
      stripe(p, j);
      j += 16;
    }
    while (j < p.length) {
      SCRATCH[nbuf++] = p[j++];
    }
  }
  let h = init ? (rotl(v1, 1) + rotl(v2, 7) + rotl(v3, 12) + rotl(v4, 18)) | 0 : P5 | 0;
  h = (h + len) | 0;
  let off = 0;
  while (nbuf - off >= 4) {
    h = (h + Math.imul(u32(SCRATCH, off), P3)) | 0;
    h = Math.imul(rotl(h, 17), P4);
    off += 4;
  }
  while (off < nbuf) {
    h = (h + Math.imul(SCRATCH[off], P5)) | 0;
    h = Math.imul(rotl(h, 11), P1);
    off++;
  }
  h ^= h >>> 15;
  h = Math.imul(h, P2);
  h ^= h >>> 13;
  h = Math.imul(h, P3);
  h ^= h >>> 16;
  return h >>> 0;
}

// ---- correctness before speed. The xxHash32 vectors are the published seed-0 values.
if (xxh32(Buffer.alloc(0)) !== 0x02cc5d05) {
  throw new Error('xxh32 empty-vector mismatch: ' + xxh32(Buffer.alloc(0)).toString(16));
}
if (xxh32(Buffer.from('a')) !== 0x550d7456) {
  throw new Error('xxh32 "a" mismatch: ' + xxh32(Buffer.from('a')).toString(16));
}
if (xxh32(Buffer.from('abc')) !== 0x32d153ff) {
  throw new Error('xxh32 "abc" mismatch: ' + xxh32(Buffer.from('abc')).toString(16));
}
if (murmur3_32(Buffer.alloc(0)) !== 0) {
  throw new Error('murmur3 empty-vector mismatch');
}
// the two murmur arms (view read and byte-compose) must agree for every size, and the
// incremental pieces variants must agree with the block hash over the same octets. The
// same octets at an unaligned offset live at position 3 of a second buffer, so the
// equality check is exact; the unaligned bench arm below times the same length with
// arbitrary octets, which is enough -- none of the three hashes has a data-dependent path.
const CHK = Buffer.alloc(300);
for (let i = 0; i < CHK.length; i++) {
  CHK[i] = (i * 37 + 11) & 0xff;
}
const CHK_SHIFTED = Buffer.alloc(CHK.length + 7);
CHK_SHIFTED.set(CHK, 3);
function piecesOfForCheck(total) {
  const out = [];
  let left = total;
  while (left > 0) {
    const take = Math.min(left, ((total * 7 + out.length * 13) % 17) + 1);
    out.push(CHK.subarray(total - left, total - left + take));
    left -= take;
  }
  return out;
}
for (let size = 0; size <= 300; size++) {
  const whole = CHK.subarray(0, size);
  const shifted = CHK_SHIFTED.subarray(3, 3 + size);
  if (murmur3_32(whole) !== murmur3_32(shifted)) {
    throw new Error('murmur arms disagree at size ' + size);
  }
  const pieces = piecesOfForCheck(size);
  const concat = Buffer.concat(pieces);
  if (murmur3Pieces(pieces) !== murmur3_32(concat)) {
    throw new Error('murmur3Pieces mismatch at size ' + size);
  }
  if (xxhPieces(pieces) !== xxh32(concat)) {
    throw new Error('xxhPieces mismatch at size ' + size);
  }
  if (fnvPieces(pieces) !== fnv1a(concat)) {
    throw new Error('fnvPieces mismatch at size ' + size);
  }
}

// ---- measurement

// the same octets hashed through two and three views, range starting mid-view: the
// hashPieces shape
function piecesOf(src, total, offsetInFirst) {
  const first = src.subarray(offsetInFirst, offsetInFirst + Math.min(total, 61));
  const rest = total - first.length;
  const second = src.subarray(1000, 1000 + Math.min(rest, 251));
  const third = src.subarray(5000, 5000 + rest - second.length);
  return [first, second, third].filter((p) => p.length > 0);
}

const SIZES = [32, 64, 128, 256, 512, 1024, 4096, 16384];
// the sizes the shape cache actually hashes: a repeated request shape arrives as
// HPACK indexed field lines and the whole compressed block measured 7 octets
// (out/probe-shape-sizes.js), the first request of the shape 43.
const SIZES_SMALL = [1, 4, 7, 8, 12, 16, 20, 24, 32];
const pool = Buffer.alloc(16384 * 4);
for (let i = 0; i < pool.length; i++) {
  pool[i] = (i * 31 + 7) & 0x7f;
}

// ~100 ms per measurement point, 3 rounds, median printed
function bench(label, fn, input, itersHint) {
  const rounds = [];
  for (let r = 0; r < 3; r++) {
    const iters = Math.max(1000, Math.floor(4_000_000 / Math.max(1, itersHint)));
    let sink = 0;
    const t0 = process.hrtime.bigint();
    for (let i = 0; i < iters; i++) {
      sink += fn() | 0;
    }
    const t1 = process.hrtime.bigint();
    if (sink === 12345678) {
      console.log('');
    }
    rounds.push(Number(t1 - t0) / iters);
  }
  rounds.sort((a, b) => a - b);
  return rounds[1];
}

function printTable(title, cols, rowFn) {
  console.log(title);
  console.log('  size   ' + cols.map((c) => c.padEnd(15)).join(''));
  for (const size of SIZES) {
    const row = rowFn(size).map((v) => v.toFixed(1).padStart(8) + '        ');
    console.log(String(size).padStart(6) + '  ' + row.join(''));
  }
}

// the pieces shape for the small sizes: a read boundary can split a tiny block
// anywhere, so the views are ~total/3 octets each, the first starting mid-view
function piecesOfSmall(src, total) {
  const per = Math.ceil(total / 3);
  const out = [];
  for (let off = 0; off < total; off += per) {
    out.push(src.subarray(7 + off, 7 + off + Math.min(per, total - off)));
  }
  return out;
}

function printTableAt(sizes, title, cols, rowFn) {
  console.log(title);
  console.log('  size   ' + cols.map((c) => c.padEnd(15)).join(''));
  for (const size of sizes) {
    const row = rowFn(size).map((v) => v.toFixed(1).padStart(8) + '        ');
    console.log(String(size).padStart(6) + '  ' + row.join(''));
  }
}

printTableAt(SIZES_SMALL,
  'SMALL whole block (contiguous, offset 0, the acting case) -- ns/hash',
  ['fnv1a', 'murmur3 aligned', 'xxh32'],
  (size) => {
    const input = pool.subarray(0, size);
    return [
      bench('fnv', () => fnv1a(input), size, 1),
      bench('mm', () => murmur3_32(input), size, 1),
      bench('xxh', () => xxh32(input), size, 1)
    ];
  });

printTableAt(SIZES_SMALL,
  'SMALL split block, ~total/3 per view starting mid-view -- ns/hash, incremental',
  ['fnv inc (lib)', 'murmur inc', 'xxh inc'],
  (size) => {
    const pieces = piecesOfSmall(pool, size);
    return [
      bench('fnv', () => fnvPieces(pieces), size, 1),
      bench('mm-inc', () => murmur3Pieces(pieces), size, 1),
      bench('xxh-inc', () => xxhPieces(pieces), size, 1)
    ];
  });

printTable('whole block (contiguous, offset 0) -- ns/hash, median of 3',
  ['fnv1a', 'murmur3 aligned', 'xxh32'],
  (size) => {
    const input = pool.subarray(0, size);
    return [
      bench('fnv', () => fnv1a(input), size, size),
      bench('mm', () => murmur3_32(input), size, size),
      bench('xxh', () => xxh32(input), size, size)
    ];
  });

printTable('whole block, offset 3 (worst-case unaligned) -- ns/hash',
  ['fnv1a', 'murmur3 bytes', 'xxh32'],
  (size) => {
    const input = pool.subarray(3, 3 + size);
    return [
      bench('fnv', () => fnv1a(input), size, size),
      bench('mm', () => murmur3_32(input), size, size),
      bench('xxh', () => xxh32(input), size, size)
    ];
  });

printTable(
  'split block: 2-3 views starting mid-view -- ns/hash. inc = over the views (no copy, ' +
  'what hashPieces does today), concat = one buffer copy then the block hash',
  ['fnv inc (lib)', 'murmur inc', 'xxh inc', 'murmur concat', 'xxh concat'],
  (size) => {
    const pieces = piecesOf(pool, size, 7);
    return [
      bench('fnv', () => fnvPieces(pieces), size, pieces[0].length),
      bench('mm-inc', () => murmur3Pieces(pieces), size, pieces[0].length),
      bench('xxh-inc', () => xxhPieces(pieces), size, pieces[0].length),
      bench('mm-cat', () => murmur3_32(Buffer.concat(pieces)), size, pieces[0].length),
      bench('xxh-cat', () => xxh32(Buffer.concat(pieces)), size, pieces[0].length)
    ];
  });

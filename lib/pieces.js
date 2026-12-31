// Octets of a frame that arrived in pieces.
//
// Split frame: assembled from the views it arrived in, not copied into a buffer
// of its own. DATA reaches the application as those views (node same shape --
// tools/probe-chunking.js); a split header block is decoded out of the views.
// Machinery: total length, octet/32-bit read, range cut, buffer compare.
//
// Views are of node's socket chunks; node never writes into a chunk again, so a
// view stays valid while held. The slab this replaced reused its bytes for the
// next split frame, moving bytes the application kept (AGENTS.md 5: issued buffers stay valid).
//
// Functions take the views and an offset into their concatenation. Offsets are
// into the frame *payload*; a caller that trimmed padding passes trimmed offsets.
'use strict';

const { copyInto } = require('./frames');

// How many octets the views hold together.
function piecesLength(pieces) {
  let n = 0;
  for (let i = 0; i < pieces.length; i++) {
    n += pieces[i].length;
  }
  return n;
}

// The octet at `off` in the concatenation of the views, or -1 past the end.
function pieceByteAt(pieces, off) {
  for (let i = 0; i < pieces.length; i++) {
    const p = pieces[i];
    if (off < p.length) {
      return p[off];
    }
    off -= p.length;
  }
  return -1;
}

// A 32-bit value at `off`, big endian -- the frame header's stream id, the
// SETTINGS entries' values, the flow-control increments.
function pieceU32At(pieces, off) {
  return ((pieceByteAt(pieces, off) * 0x1000000)
    + (pieceByteAt(pieces, off + 1) << 16)
    + (pieceByteAt(pieces, off + 2) << 8)
    + pieceByteAt(pieces, off + 3)) >>> 0;
}

// Views covering [from, to); partial views trimmed, so the result is the range and nothing else.
function pieceSlice(pieces, from, to) {
  const out = [];
  let off = 0;
  for (let i = 0; i < pieces.length; i++) {
    const p = pieces[i];
    const end = off + p.length;
    if (end > from && off < to) {
      const a = from > off ? from - off : 0;
      const b = to < end ? to - off : p.length;
      out.push(p.subarray(a, b));
    }
    off = end;
    if (off >= to) {
      break;
    }
  }
  return out;
}

// Octets of [from, to) copied into `dst` at `dstOff`: a frame's first octets
// spread over views -- pad length and HEADERS priority block, at most six octets.
function pieceCopyTo(dst, dstOff, pieces, from, to) {
  let off = 0;
  let written = 0;
  for (let i = 0; i < pieces.length && written < to - from; i++) {
    const p = pieces[i];
    const end = off + p.length;
    if (end > from && off < to) {
      const a = from > off ? from - off : 0;
      const b = to < end ? to - off : p.length;
      copyInto(dst, dstOff + written, p, a, b);
      written += b - a;
    }
    off = end;
  }
  return written;
}

// Fresh buffer of [from, to): the copy the application keeps and the shape cache
// stores. Views are not kept -- a view pins its socket chunk.
function pieceConcat(pieces, from, to) {
  const parts = pieceSlice(pieces, from, to);
  if (parts.length === 1) {
    // Pool copy instead of Buffer.from(view): #18 in OPTIMIZATION.md.
    const p = parts[0];
    const n = p.length;
    const out = Buffer.allocUnsafe(n);
    copyInto(out, 0, p, 0, n);
    return out;
  }
  return Buffer.concat(parts, to - from);
}

// Are the octets of [from, to) the same as the buffer's? The shape cache's
// answer to "was this exact block seen before".
function pieceEquals(buf, pieces, from, to) {
  if (buf.length !== to - from) {
    return false;
  }
  let off = 0;
  for (let i = 0; i < pieces.length; i++) {
    const p = pieces[i];
    const end = off + p.length;
    if (end > from && off < to) {
      const a = from > off ? from - off : 0;
      const b = to < end ? to - off : p.length;
      if (buf.compare(p, a, b, off - from + a, off - from + b) !== 0) {
        return false;
      }
    }
    off = end;
    if (off >= to) {
      break;
    }
  }
  return true;
}

module.exports = {
  piecesLength, pieceByteAt, pieceU32At, pieceSlice, pieceCopyTo, pieceConcat,
  pieceEquals
};

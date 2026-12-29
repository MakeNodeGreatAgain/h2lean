// huffDecode variants: the shipped decoder, the if-flush arm and the mask-table arm. `shipped` is lib/hpack.js huffDecode copied
// verbatim (the real one is the verify oracle); `flushIf` changes only the FAST
// flush while->if (provably <=1 iteration: shift<8, code len<=8); `maskTable`
// changes only the shifted-prefix mask to a typed-array load.

'use strict';

const { EOS, TR_LEAF, TR_LEFT, TR_RIGHT, FAST } = require('./huff-tables');

function shipped(src, start, end, dst) {
  let out = 0;
  let pos = start;
  let shift = 0;
  while (pos < end) {
    const avail = 8 - shift;
    const prefix = shift === 0 ? src[pos]
      : (((src[pos] & ((1 << avail) - 1)) << shift)
        | (pos + 1 < end ? src[pos + 1] >>> avail : 0));
    const entry = FAST[prefix];
    if (entry !== -1) {
      const len = entry & 15;
      if (len <= (end - pos) * 8 - shift) {
        dst[out++] = entry >>> 8;
        shift += len;
        while (shift >= 8) {
          shift -= 8;
          pos++;
        }
        continue;
      }
    }
    let node = 0;
    let p = pos;
    let s = shift;
    let pending = 0;
    let found = false;
    while (p < end) {
      node = ((src[p] >>> (7 - s)) & 1) ? TR_RIGHT[node] : TR_LEFT[node];
      const sym = TR_LEAF[node];
      if (sym !== -1) {
        if (sym === EOS) {
          return -1;
        }
        dst[out++] = sym;
        s++;
        if (s === 8) {
          s = 0; p++;
        }
        pos = p;
        shift = s;
        found = true;
        break;
      }
      pending++;
      s++;
      if (s === 8) {
        s = 0; p++;
      }
    }
    if (!found) {
      if (pending > 7 || (src[end - 1] & ((1 << pending) - 1)) !== (1 << pending) - 1) {
        return -1;
      }
      return out;
    }
  }
  const tail = shift === 0 ? 0 : 8 - shift;
  if (tail > 0 && (src[end - 1] & ((1 << tail) - 1)) !== (1 << tail) - 1) {
    return -1;
  }
  return out;
}

function flushIf(src, start, end, dst) {
  let out = 0;
  let pos = start;
  let shift = 0;
  while (pos < end) {
    const avail = 8 - shift;
    const prefix = shift === 0 ? src[pos]
      : (((src[pos] & ((1 << avail) - 1)) << shift)
        | (pos + 1 < end ? src[pos + 1] >>> avail : 0));
    const entry = FAST[prefix];
    if (entry !== -1) {
      const len = entry & 15;
      if (len <= (end - pos) * 8 - shift) {
        dst[out++] = entry >>> 8;
        shift += len;
        if (shift >= 8) {
          shift -= 8;
          pos++;
        }
        continue;
      }
    }
    let node = 0;
    let p = pos;
    let s = shift;
    let pending = 0;
    let found = false;
    while (p < end) {
      node = ((src[p] >>> (7 - s)) & 1) ? TR_RIGHT[node] : TR_LEFT[node];
      const sym = TR_LEAF[node];
      if (sym !== -1) {
        if (sym === EOS) {
          return -1;
        }
        dst[out++] = sym;
        s++;
        if (s === 8) {
          s = 0; p++;
        }
        pos = p;
        shift = s;
        found = true;
        break;
      }
      pending++;
      s++;
      if (s === 8) {
        s = 0; p++;
      }
    }
    if (!found) {
      if (pending > 7 || (src[end - 1] & ((1 << pending) - 1)) !== (1 << pending) - 1) {
        return -1;
      }
      return out;
    }
  }
  const tail = shift === 0 ? 0 : 8 - shift;
  if (tail > 0 && (src[end - 1] & ((1 << tail) - 1)) !== (1 << tail) - 1) {
    return -1;
  }
  return out;
}

// MASK8[avail] = (1 << avail) - 1, avail in 1..7 on the shifted branch.
const MASK8 = new Int32Array([0, 1, 3, 7, 15, 31, 63, 127, 255]);

function maskTable(src, start, end, dst) {
  let out = 0;
  let pos = start;
  let shift = 0;
  while (pos < end) {
    const avail = 8 - shift;
    const prefix = shift === 0 ? src[pos]
      : (((src[pos] & MASK8[avail]) << shift)
        | (pos + 1 < end ? src[pos + 1] >>> avail : 0));
    const entry = FAST[prefix];
    if (entry !== -1) {
      const len = entry & 15;
      if (len <= (end - pos) * 8 - shift) {
        dst[out++] = entry >>> 8;
        shift += len;
        while (shift >= 8) {
          shift -= 8;
          pos++;
        }
        continue;
      }
    }
    let node = 0;
    let p = pos;
    let s = shift;
    let pending = 0;
    let found = false;
    while (p < end) {
      node = ((src[p] >>> (7 - s)) & 1) ? TR_RIGHT[node] : TR_LEFT[node];
      const sym = TR_LEAF[node];
      if (sym !== -1) {
        if (sym === EOS) {
          return -1;
        }
        dst[out++] = sym;
        s++;
        if (s === 8) {
          s = 0; p++;
        }
        pos = p;
        shift = s;
        found = true;
        break;
      }
      pending++;
      s++;
      if (s === 8) {
        s = 0; p++;
      }
    }
    if (!found) {
      if (pending > 7 || (src[end - 1] & ((1 << pending) - 1)) !== (1 << pending) - 1) {
        return -1;
      }
      return out;
    }
  }
  const tail = shift === 0 ? 0 : 8 - shift;
  if (tail > 0 && (src[end - 1] & ((1 << tail) - 1)) !== (1 << tail) - 1) {
    return -1;
  }
  return out;
}

module.exports = { shipped, flushIf, maskTable };

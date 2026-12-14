'use strict';

// Preallocated field list filled through push: cursor write, no per-block
// allocation, no right-trim re-grow (items 38, 39 in OPTIMIZATION.md).
// Cost: array stays HOLEY_ELEMENTS, every read pays a hole check.
//
// push() doubles as the overflow detector: a write past capacity grows the store;
// one setImmediate later it is rebuilt at the preallocation, so one oversized
// block cannot pin the size for the process lifetime. Blocks in the same read
// batch reuse the grown store.
//
// Only items[0..count) is valid after a fill. Capacity is the caller's decision.
class FlatList {
  constructor(capacity) {
    this.capacity = capacity;
    this.items = new Array(capacity);
    this.count = 0;
    this._shrinkQueued = false;
  }

  // Decoder's write: append one item, count in lockstep with slot writes; growth
  // answered at the exact write, no per-block tail check.
  push(value) {
    if (this.count === this.items.length) {
      this.grown();
    }
    this.items[this.count++] = value;
  }

  // Cursor back to slot 0; store left alone, no right-trim re-grow (item 38).
  reset() {
    this.count = 0;
  }

  grown() {
    if (this._shrinkQueued) {
      return;
    }
    this._shrinkQueued = true;
    setImmediate(() => {
      this._shrinkQueued = false;
      if (this.items.length > this.capacity) {
        this.items = new Array(this.capacity);
      }
    });
  }
}

module.exports = FlatList;

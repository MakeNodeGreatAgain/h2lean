'use strict';
// The queue shape the pump schedules through: Array#push pairs into an array
// that is right-trimmed after every drain (`length = 0`, the current
// lib/fast-tick.js shape) against a cursor write into a preallocated store
// that is only reset (the lib/flat-list.js shape, item 38's lesson), with and
// without the FlatList method-call layer. The drain reads and calls every
// entry, so the HOLEY_ELEMENTS hole check FlatList's header warns about is
// paid on the read side too.
//
//   node bench/micro/tick-queue-shape.js
const FlatList = require('../../lib/flat-list');

const SIZES = [2, 16, 128];
const OPS = 4000000; // total schedules per variant per round
const ROUNDS = 2;

function makeFn() {
  return function (a) {
    sink = a;
  };
}
let sink = 0;

// A: current pump shape -- push pairs, trim after the drain
let aReady = [];
let aIdle = [];
function genA(n, fn, arg) {
  for (let i = 0; i < n; i++) {
    aReady.push(fn, arg);
  }
  const list = aReady;
  aReady = aIdle;
  aIdle = list;
  let s = 0;
  for (let i = 0; i < list.length; i += 2) {
    fn(list[i + 1]);
    s++;
  }
  list.length = 0;
  return s;
}

// B: cursor writes into a preallocated store, reset instead of trim
function genBStore(store, countRef, n, fn, arg) {
  let c = countRef.c;
  for (let i = 0; i < n; i++) {
    store[c++] = fn;
    store[c++] = arg;
  }
  countRef.c = c;
  let s = 0;
  for (let i = 0; i < c; i += 2) {
    fn(store[i + 1]);
    s++;
  }
  countRef.c = 0;
  return s;
}

// C: the FlatList class with a pair push -- the module-call layer on top of B
class PairList {
  constructor(capacity) {
    this.items = new Array(capacity);
    this.count = 0;
  }
  pushPair(fn, arg) {
    const c = this.count;
    this.items[c] = fn;
    this.items[c + 1] = arg;
    this.count = c + 2;
  }
  reset() {
    this.count = 0;
  }
} function genC(list, n, fn, arg) {
  for (let i = 0; i < n; i++) {
    list.pushPair(fn, arg);
  }
  const { items, count } = list;
  let s = 0;
  for (let i = 0; i < count; i += 2) {
    fn(items[i + 1]);
    s++;
  }
  list.reset();
  return s;
}

// D: FlatList as-is, two push() calls per pair -- the literal reuse of the
// existing class API
function genD(list, n, fn, arg) {
  for (let i = 0; i < n; i++) {
    list.push(fn);
    list.push(arg);
  }
  const { items } = list;
  let s = 0;
  for (let i = 0; i < list.count; i += 2) {
    fn(items[i + 1]);
    s++;
  }
  list.reset();
  return s;
}

function bench(name, gen, n) {
  const reps = Math.max(1, Math.round(OPS / n));
  for (let w = 0; w < 50000 / n; w++) {
    gen(n, makeFn(), null);
  }
  const t0 = process.hrtime.bigint();
  let total = 0;
  for (let r = 0; r < reps; r++) {
    total += gen(n, makeFn(), null);
  }
  const ns = Number(process.hrtime.bigint() - t0) / (reps * n);
  console.log(`${name.padEnd(40)} ${n.toString().padStart(4)}/gen  ${ns.toFixed(1)} ns/schedule  (sink ${total & 1})`);
}

(async () => {
  const bStore = new Array(4096);
  const bCount = { c: 0 };
  const cList = new PairList(4096);
  const dList = new FlatList(4096);
  for (let round = 0; round < ROUNDS; round++) {
    console.log(`--- round ${round + 1}`);
    for (const n of SIZES) {
      bench('A push pairs + length=0 trim (now)', genA, n);
      bench('B cursor store, reset (flat)', (n2, fn, arg) => genBStore(bStore, bCount, n2, fn, arg), n);
      bench('C PairList class (method/call)', (n2, fn, arg) => genC(cList, n2, fn, arg), n);
      bench('D FlatList, 2 push() per pair', (n2, fn, arg) => genD(dList, n2, fn, arg), n);
      console.log('');
    }
    await new Promise((resolve) => setImmediate(resolve));
  }
  console.log(`sink ${sink}`);
})();

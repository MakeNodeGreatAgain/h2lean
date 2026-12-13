'use strict';
// Prices the setImmediate question with the same shape as bench/micro/tick-cost.js:
//   - one real setImmediate entry, empty body (schedule + Immediate object + drain slot + call)
//   - the marginal cost of one more real entry when a check phase already has many
//   - the batched-pump shape: ONE real setImmediate draining a flat [fn, arg, ...] store
// All arms call the same f0 with the same arg, so call shape is identical.
//
//   node bench/micro/setimm-cost.js [rounds]
const N = Number(process.argv[3] || 200000);
const ROUNDS = Number(process.argv[2] || 2);

const obj = { x: 1, a: false, b: false, q: null };
function f0(s) {
  return s.x;
}
// The pool-release body (server/client _finishHeaders and flat-list grown()): a
// few field reads, one guard, one push. Prices the body that sits behind the entry.
const pool = [];
function release(s) {
  const c = pool.length;
  if (c < 8) {
    pool.push(s);
  }
  return c + s.x;
}

function now() {
  return process.hrtime.bigint();
}
function nsPer(total, n) {
  return Number(total) / n;
}
function emit(name, ns) {
  console.log(`${name.padEnd(46)} ${ns.toFixed(1)} ns`);
}

function sync(name, fn, arg, n) {
  for (let i = 0; i < 100000; i++) {
    fn(arg);
  }
  const t0 = now();
  let sink = 0;
  for (let i = 0; i < n; i++) {
    sink += fn(arg);
  }
  emit(name, nsPer(now() - t0, n));
  return sink & 1;
}

// n real setImmediate entries queued from inside a check phase; sentinel runs
// last in the same drain, so the window covers all n schedules + n drain steps.
function immediate(name, fn, arg, n) {
  return new Promise((resolve) => {
    setImmediate(() => {
      const t0 = now();
      for (let i = 0; i < n; i++) {
        setImmediate(fn, arg);
      }
      setImmediate(() => {
        emit(name, nsPer(now() - t0, n));
        resolve();
      });
    });
  });
}

// One real setImmediate, n pairs pre-written into a stride-2 store, drain loop
// calls (fn, arg) directly. Mirrors FastTick's pump minus the double buffer.
function batched(name, fn, arg, n) {
  return new Promise((resolve) => {
    setImmediate(() => {
      const store = new Array(n * 2);
      const t0 = now();
      for (let i = 0; i < n; i++) {
        store[i * 2] = fn; store[i * 2 + 1] = arg;
      }
      setImmediate(() => {
        let i = 0;
        while (i < n * 2) {
          store[i](store[i + 1]); i += 2;
        }
        emit(name, nsPer(now() - t0, n));
        resolve();
      });
    });
  });
}

// Busy-loop marginal: n iterations each doing a fixed slice of synchronous work
// (a stand-in for parsing a block), with one extra setImmediate per iteration in
// the "+" arm. The delta/n is the price of adding one entry to a busy loop.
function busy(plus, n, work) {
  return new Promise((resolve) => {
    setImmediate(() => {
      const t0 = now();
      let sink = 0;
      for (let i = 0; i < n; i++) {
        for (let k = 0; k < work; k++) {
          sink += f0(obj);
        }
        if (plus) {
          setImmediate(f0, obj);
        }
      }
      setImmediate(() => {
        emit(`busy work=${work} plus=${plus ? 1 : 0}`, nsPer(now() - t0, n));
        resolve(sink & 1);
      });
    });
  });
}

(async () => {
  for (let r = 0; r < ROUNDS; r++) {
    console.log(`--- round ${r} n=${N}`);
    sync('plain f0 (control)', f0, obj, 1000000);
    sync('plain release body (control)', release, obj, 1000000);
    // ABBA within the round: alternate the two scheduler arms.
    if (r % 2 === 0) {
      await immediate('real setImmediate x N, empty', f0, obj, N);
      await batched('batched pump x N, empty', f0, obj, N);
    } else {
      await batched('batched pump x N, empty', f0, obj, N);
      await immediate('real setImmediate x N, empty', f0, obj, N);
    }
    await immediate('real setImmediate x N, release body', release, obj, N);
    await batched('batched pump x N, release body', release, obj, N);
    // one entry isolated vs a full drain: the slope across sizes is the marginal
    for (const n of [1, 2, 10, 100, N]) {
      await immediate(`real setImmediate x ${n}`, f0, obj, n);
    }
    await busy(false, N / 2, 20);
    await busy(true, N / 2, 20);
  }
})();

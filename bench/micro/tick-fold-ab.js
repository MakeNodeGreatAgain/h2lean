#!/usr/bin/env node
'use strict';

// Micro A/B for folding the two deferred tick resets into resetWritableLength:
//   orig   -- the shipped tree with the two pre-fold tick entries restored in place
//             (a closure per empty-start write in Http2ServerStream.write and the
//             resetWriteBytesNT gate in compat.write), by anchored replacement below
//   fold   -- the shipped tree (what resetWritableLength does now)
//   delete -- fold plus _writeBytes accounting removed from compat.js entirely
//
// Each arm runs in a fresh child process, ABBA-interleaved over >=3 rounds, with
// a control call bracketing every subject block to cancel host drift. A "turn" is
// a synchronous burst of N independent fresh stream/response operations followed
// by the nextTick drain that carries the deferred resets: the exact granularity
// where the removed tick entries act. Both cases use the same session stub and
// the same call shapes in all three arms (real Http2ServerStream.write and real
// Http2ServerResponse.write; only session.sendData/sendHeadersAt are stubbed, so
// no socket, HPACK encoding or GC-of-connections work enters the measurement).
//
//   GC=1 node bench/micro/tick-fold-ab.js

const fs = require('node:fs');
const path = require('node:path');
const { spawnSync } = require('node:child_process');

const REPO = path.resolve(__dirname, '..', '..');
const ARMS = ['orig', 'fold', 'delete'];
const ROUNDS = +(process.env.ROUNDS || 4);
const BLOCKS = +(process.env.BLOCKS || 16);
const EMPTY_ITERS = +(process.env.EMPTY_ITERS || 4000);
const BURST_ITERS = +(process.env.BURST_ITERS || 2000);
const BURST_WRITES = 4;

// ------------------------------------------------------------- tree generation

function copyTree(dst) {
  for (const entry of ['index.js', 'package.json', 'lib']) {
    fs.cpSync(path.join(REPO, entry), path.join(dst, entry), { recursive: true });
  }
}

function makeTrees() {
  const base = fs.mkdtempSync(path.join(__dirname, '.fold-ab-'));
  const roots = {};
  for (const arm of ARMS) {
    roots[arm] = path.join(base, arm);
    fs.mkdirSync(roots[arm]);
    copyTree(roots[arm]);
  }
  // orig = fold with the two pre-fold tick entries restored by anchored replacement,
  // so the bench does not depend on git history. A stale anchor throws instead of
  // silently measuring the wrong arm.
  const streamPath = path.join(roots.orig, 'lib/server/Http2ServerStream.js');
  let h = fs.readFileSync(streamPath, 'utf8');
  const FOLD_BRANCH = `    if (wasUnstarted && buf.length === 0) {
      this._emptyStart = true;
    } else if (buf.length !== 0 && !this._emptyStart) {
`;
  const ORIG_BRANCH = `    if (wasUnstarted && buf.length === 0) {
      this._emptyStart = true;
      this._tick(() => {
        this._emptyStart = false;
      });
    } else if (buf.length !== 0 && !this._emptyStart) {
`;
  const FOLD_RESET = `function resetWritableLength(stream) {
  stream._emptyStart = false;
  if (stream._response !== undefined) {
    stream._response._writeBytes = 0;
  }
  const ws = stream._writableState;
`;
  const ORIG_RESET = `function resetWritableLength(stream) {
  const ws = stream._writableState;
`;
  if (!h.includes(FOLD_BRANCH) || !h.includes(FOLD_RESET)) {
    throw new Error('orig arm anchors missing in Http2ServerStream.js');
  }
  h = h.replace(FOLD_BRANCH, ORIG_BRANCH).replace(FOLD_RESET, ORIG_RESET);
  fs.writeFileSync(streamPath, h);
  const compatPath = path.join(roots.orig, 'lib/server/compat.js');
  let c = fs.readFileSync(compatPath, 'utf8');
  const FOLD_EMIT = `function emitFinishNT(target) {
`;
  const ORIG_EMIT = `function resetWriteBytesNT(target) {
  target._writeBytes = 0;
}

function emitFinishNT(target) {
`;
  const FOLD_ACCUM = `    if (size > 0) {
      this._writeBytes += size;
    }
`;
  const ORIG_ACCUM = `    if (size > 0) {
      if (this._writeBytes === 0) {
        this._tick(resetWriteBytesNT, this);
      }
      this._writeBytes += size;
    }
`;
  const FOLD_COMMENT = `    // Bytes accepted by write() this turn. node's Writable counts them in writableLength
    // until its write callback; h2lean writes straight to the socket but answers the callback
    // next tick, so the same window exists. The reset rides the stream's coalesced afterWrite
    // pass (resetWritableLength), not a tick of its own. Nothing reads it -- the accounting
    // exists only so res._writeBytes matches the turn window the old node-shaped code kept.
`;
  const ORIG_COMMENT = `    // Bytes accepted by write() in the current turn. node's Writable counts them in writableLength
    // until its write callback runs; h2lean's stream writes straight to the socket but answers
    // the callback on the next tick, so the same window exists. One deferred reset per burst,
    // not a closure per write (OPTIMIZATION.md item 43's shim cost is kept off this path).
`;
  if (!c.includes(FOLD_EMIT) || !c.includes(FOLD_ACCUM) || !c.includes(FOLD_COMMENT)) {
    throw new Error('orig arm anchors missing in compat.js');
  }
  c = c.replace(FOLD_EMIT, ORIG_EMIT)
    .replace(FOLD_ACCUM, ORIG_ACCUM)
    .replace(FOLD_COMMENT, ORIG_COMMENT);
  fs.writeFileSync(compatPath, c);
  // delete = fold minus the compat _writeBytes accounting (init, accumulate, comment)
  const delCompatPath = path.join(roots.delete, 'lib/server/compat.js');
  let d = fs.readFileSync(delCompatPath, 'utf8');
  const init = FOLD_COMMENT + '    this._writeBytes = 0;\n';
  const accum = FOLD_ACCUM;
  if (!d.includes(init) || !d.includes(accum)) {
    throw new Error('delete arm anchors missing in compat.js');
  }
  d = d.replace(init, '').replace(accum, '');
  fs.writeFileSync(delCompatPath, d);
  return { base, roots };
}

// ----------------------------------------------------------------------- child

function child(root) {
  const { Http2ServerStream } = require(path.join(root, 'lib/server/Http2ServerStream.js'));
  const { Http2ServerResponse } = require(path.join(root, 'lib/server/compat.js'));
  const { Encoder } = require(path.join(root, 'lib/hpack.js'));

  // Real nextTick queue (the session's _tick route in default mode): the sentinel
  // queued after the synchronous burst runs once every tick scheduled in that
  // burst has drained, including any reset pass.
  let sid = 1;
  const session = {
    _tick: (fn, arg) => process.nextTick(fn, arg),
    _immediate: () => {},
    _encoder: new Encoder(),
    _blocks: new Map(),
    _strictSingle: false,
    _lazySentHeaders: false,
    _ephemeralBuffers: null,
    _padding: 0,
    _settingsAcked: true,
    localSettings: { initialWindowSize: 65535 },
    remoteSettings: { initialWindowSize: 65535 },
    sendHeadersAt: () => false,
    sendData: () => true
  };

  // Control: a plain method on a synthetic receiver, identical in all arms.
  const ctrl = { n: 0 };
  Object.defineProperty(ctrl, 'tick', {
    value: function () {
      this.n++;
    },
    writable: true,
    configurable: true
  });

  const emptyOp = () => {
    const s = new Http2ServerStream(session, sid++);
    s.write('');
  };

  const burstOp = () => {
    const s = new Http2ServerStream(session, sid++);
    const res = new Http2ServerResponse(s);
    for (let j = 0; j < BURST_WRITES; j++) {
      res.write('hello');
    }
  };

  const controlOp = () => ctrl.tick();

  // bracketed block: control before, subject, control after; returns ns/op
  // measured from before burst to the sentinel that follows all deferred ticks.
  function block(op, iters) {
    return new Promise((resolve) => {
      const c0 = (() => {
        const t = process.hrtime.bigint();
        for (let i = 0; i < iters; i++) {
          controlOp();
        }
        return Number(process.hrtime.bigint() - t) / iters;
      })();
      const t0 = process.hrtime.bigint();
      for (let i = 0; i < iters; i++) {
        op();
      }
      process.nextTick(() => {
        const ns = Number(process.hrtime.bigint() - t0) / iters;
        const c1 = (() => {
          const t = process.hrtime.bigint();
          for (let i = 0; i < iters; i++) {
            controlOp();
          }
          return Number(process.hrtime.bigint() - t) / iters;
        })();
        resolve({ ns, ctrl: (c0 + c1) / 2 });
      });
    });
  }

  (async () => {
    // warmup on a small burst so V8 tiers up both cases identically
    await block(emptyOp, EMPTY_ITERS / 8);
    await block(burstOp, BURST_ITERS / 8);
    const out = { empty: [], burst: [], ctrlEmpty: [], ctrlBurst: [] };
    for (let b = 0; b < BLOCKS; b++) {
      const e = await block(emptyOp, EMPTY_ITERS);
      const r = await block(burstOp, BURST_ITERS);
      out.empty.push(e.ns);
      out.burst.push(r.ns);
      out.ctrlEmpty.push(e.ctrl);
      out.ctrlBurst.push(r.ctrl);
    }
    process.stdout.write(JSON.stringify(out));
  })().catch((e) => {
    process.stderr.write(String(e && e.stack || e));
    process.exitCode = 1;
  });
}

// ---------------------------------------------------------------------- parent

function robust(values) {
  const sorted = values.slice().sort((a, b) => a - b);
  const median = sorted[Math.floor(sorted.length / 2)];
  const dev = values.map((v) => Math.abs(v - median)).sort((a, b) => a - b);
  const mad = dev[Math.floor(dev.length / 2)];
  const limit = 4 * (mad > 1e-12 ? mad : 1e-12);
  const kept = values.filter((v) => Math.abs(v - median) <= limit);
  return { median, kept: kept.length, min: Math.min(...kept), max: Math.max(...kept) };
}

function runChild(root) {
  const res = spawnSync(process.execPath, [__filename, '--child', root], {
    encoding: 'utf8', env: process.env, maxBuffer: 1 << 24
  });
  if (res.status !== 0) {
    throw new Error('child failed (' + root + '): ' + res.stderr + res.stdout);
  }
  return JSON.parse(res.stdout);
}

function parent() {
  const { base, roots } = makeTrees();
  const collected = { orig: { empty: [], burst: [], ctrlEmpty: [], ctrlBurst: [] },
    fold: { empty: [], burst: [], ctrlEmpty: [], ctrlBurst: [] },
    delete: { empty: [], burst: [], ctrlEmpty: [], ctrlBurst: [] } };
  try {
    for (let r = 0; r < ROUNDS; r++) {
      const first = r % 2 === 0 ? 'orig' : 'fold';
      const second = first === 'orig' ? 'fold' : 'orig';
      // ABBA for the orig/fold pair, with delete interleaved symmetrically
      for (const arm of [first, second, 'delete', second, first, 'delete']) {
        const out = runChild(roots[arm]);
        for (const key of Object.keys(collected[arm])) {
          collected[arm][key].push(robust(out[key]).median);
        }
      }
    }
  } finally {
    fs.rmSync(base, { recursive: true, force: true });
  }

  console.log('ns/op: turn = burst of independent ops + nextTick drain of their resets');
  console.log('empty-start: ' + EMPTY_ITERS + ' fresh stream.write(\'\') per block, ' +
              BLOCKS + ' blocks/child, ' + ROUNDS + ' ABBA rounds');
  console.log('compat burst: ' + BURST_ITERS + ' fresh res with ' + BURST_WRITES +
              ' res.write(\'hello\') per burst, same blocks/rounds');
  console.log('');
  for (const key of ['empty', 'burst']) {
    console.log('case ' + key + ':');
    for (const arm of ARMS) {
      const s = robust(collected[arm][key]);
      const c = robust(collected[arm]['ctrl' + (key === 'empty' ? 'Empty' : 'Burst')]);
      console.log('  ' + arm.padEnd(7) + ' median ' + s.median.toFixed(1).padStart(7) +
                  ' ns/op  spread [' + s.min.toFixed(1) + ', ' + s.max.toFixed(1) + ']' +
                  '  (' + s.kept + '/' + collected[arm][key].length +
                  ' rounds)  ctrl ' + c.median.toFixed(3) + ' ns  ratio ' +
                  (s.median / c.median).toFixed(3));
    }
  }
}

if (process.argv[2] === '--child') {
  child(process.argv[3]);
} else {
  parent();
}

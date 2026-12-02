#!/usr/bin/env node
'use strict';

// Robust benchmark for the two ways to expose the shared stream surface:
//
//   extends -- the members are written in the body of Http2Stream, so a method
//              on a subclass instance is two hops away (the tree in the repo);
//   flat    -- the same members are held in a SHARED literal and descriptor-copied
//              onto each subclass prototype by installShared, one hop away.
//
// Why this harness is shaped the way it is:
//
//  * Each arm runs in a fresh child process, so V8 inline caches and optimisation
//    tiers of one variant cannot contaminate the other.
//  * Every measurement is bracketed by a control arm measured before and after
//    it. The ratio cancels CPU-frequency steps and load spikes that happen
//    inside a block; ABBA order cancels drift between child processes.
//  * A second arm ("own") is a method installed directly on the instance by the
//    harness itself, i.e. at exactly the same depth in both variants. If that
//    arm differs between variants, the harness is measuring noise and the
//    subject result must be discarded.
//  * Per-block ratios are reduced with a median and MAD outlier rejection, not
//    a mean, so one scheduler spike does not move the answer.
//
// The flat tree is generated from the current (extends) tree at run time, so
// the two arms differ only in the three files that actually change. Pass two
// existing roots to skip generation and run the same harness on any host:
//
//   node bench/micro/flat-vs-extends.js
//   node bench/micro/flat-vs-extends.js /path/to/extends /path/to/flat
//   BLOCKS=40 ITERS=30000000 ROUNDS=3 node bench/micro/flat-vs-extends.js
//
// Nothing is written into the repository; the generated tree lives in os.tmpdir.

const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { spawnSync } = require('node:child_process');

const REPO = path.resolve(__dirname, '../..');

// ---------------------------------------------------------------- generation

// Move every top-level member of the Http2Stream class body into a SHARED
// literal, add installShared and call it on the base and both subclasses. The
// function bodies are not touched, only a trailing comma per member.
function toFlat(root) {
  const baseFile = path.join(root, 'lib/Http2Stream.js');
  let s = fs.readFileSync(baseFile, 'utf8');

  const head = 'class Http2Stream extends Stream {';
  const start = s.indexOf(head);
  if (start < 0) {
    throw new Error('Http2Stream class not found in ' + baseFile);
  }
  let depth = 1, end = -1;
  for (let i = start + head.length; i < s.length; i++) {
    const ch = s[i];
    if (ch === '{' || ch === '(' || ch === '[') {
      depth++;
    } else if (ch === '}' || ch === ')' || ch === ']') {
      depth--;
      if (depth === 0) {
        end = i;
        break;
      }
    }
  }
  if (end < 0) {
    throw new Error('unbalanced Http2Stream class');
  }

  const body = s.slice(start + head.length, end);
  let out = '', d = 1;
  for (let k = 0; k < body.length; k++) {
    const ch = body[k];
    out += ch;
    if (ch === '{' || ch === '(' || ch === '[') {
      d++;
    } else if (ch === '}' || ch === ')' || ch === ']') {
      d--;
      if (d === 1 && ch === '}') {
        out += ',';
      }
    }
  }

  const flat =
    'const SHARED = {\n' + out + '\n};\n\n' +
    '// One source for the shared surface, installed directly on each subclass prototype:\n' +
    '// a descriptor copy keeps the getters as accessors and keeps method lookup flat.\n' +
    'function installShared(proto) {\n' +
    '  for (const key of Reflect.ownKeys(SHARED)) {\n' +
    '    Object.defineProperty(proto, key, Object.getOwnPropertyDescriptor(SHARED, key));\n' +
    '  }\n' +
    '  return proto;\n' +
    '}\n\n' +
    'class Http2Stream extends Stream {}\n\n' +
    'installShared(Http2Stream.prototype);\n';
  s = s.slice(0, start) + flat + s.slice(end + 1);
  s = s.replace('module.exports = { Http2Stream,', 'module.exports = { Http2Stream, installShared,');
  fs.writeFileSync(baseFile, s);

  const anchor = '// node wraps the whole method in util.deprecate';
  for (const [file, cls] of [
    ['lib/server/Http2ServerStream.js', 'Http2ServerStream'],
    ['lib/client/Http2ClientStream.js', 'Http2ClientStream']
  ]) {
    const f = path.join(root, file);
    let t = fs.readFileSync(f, 'utf8');
    if (!t.includes(anchor)) {
      throw new Error('deprecate anchor missing in ' + file);
    }
    t = t.replace(anchor, 'installShared(' + cls + '.prototype);\n\n' + anchor);
    t = t.replace('const { Http2Stream,', 'const { Http2Stream, installShared,');
    fs.writeFileSync(f, t);
  }
}

function makeTree() {
  const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'flat-vs-extends-'));
  for (const entry of ['index.js', 'package.json', 'lib']) {
    fs.cpSync(path.join(REPO, entry), path.join(tmp, entry), { recursive: true });
  }
  toFlat(tmp);
  // Guard: in the generated flat tree cork must be an own property of the
  // subclass prototype, and installShared must be exported.
  const Base = require(path.join(tmp, 'lib/Http2Stream.js'));
  const Sub = require(path.join(tmp, 'lib/server/Http2ServerStream.js')).Http2ServerStream;
  if (!Object.prototype.hasOwnProperty.call(Sub.prototype, 'cork') ||
      typeof Base.installShared !== 'function' ||
      Object.getOwnPropertyNames(Base.Http2Stream.prototype).length < 20) {
    throw new Error('generated flat tree failed its shape check');
  }
  return tmp;
}

// ------------------------------------------------------------------- child

function child(root) {
  const blocks = +(process.env.BLOCKS || 20);
  const iters = +(process.env.ITERS || 20000000);

  const Stream = require(path.join(root, 'lib/server/Http2ServerStream.js')).Http2ServerStream;
  const session = {
    _tick: (fn) => fn(),
    localSettings: { initialWindowSize: 65535 },
    remoteSettings: { initialWindowSize: 65535 }
  };
  const stream = new Stream(session, 1);
  stream._corked = 0;

  // Synthetic, identical in both variants: a plain class method called at the
  // same depth in both, used as the drift meter.
  class Control {
    constructor() {
      this.n = 0;
    }
    tick() {
      this.n++;
    }
  }
  const control = new Control();

  // Own-property method installed by the harness: same depth in both variants.
  // A difference here means the harness, not the variants, is moving.
  const own = { n: 0 };
  Object.defineProperty(own, 'tick', {
    value: function () {
      this.n++;
    }, writable: true, configurable: true
  });

  // Dedicated loops on purpose: a shared measure(fn) would give V8 one
  // polymorphic call site for four different functions, adding ~3 ns of
  // indirection that buries the signal being measured (~0.03 ns).
  function measureControl() {
    for (let i = 0; i < iters / 20; i++) {
      control.tick();
    }
    const before = control.n;
    const t0 = process.hrtime.bigint();
    for (let i = 0; i < iters; i++) {
      control.tick();
    }
    const t1 = process.hrtime.bigint();
    if (control.n !== before + iters) {
      throw new Error('control sink eliminated');
    }
    return Number(t1 - t0) / iters;
  }
  function measureOwn() {
    for (let i = 0; i < iters / 20; i++) {
      own.tick();
    }
    const before = own.n;
    const t0 = process.hrtime.bigint();
    for (let i = 0; i < iters; i++) {
      own.tick();
    }
    const t1 = process.hrtime.bigint();
    if (own.n !== before + iters) {
      throw new Error('own sink eliminated');
    }
    return Number(t1 - t0) / iters;
  }
  function measureSubject() {
    for (let i = 0; i < iters / 20; i++) {
      stream.cork();
    }
    const before = stream._corked;
    const t0 = process.hrtime.bigint();
    for (let i = 0; i < iters; i++) {
      stream.cork();
    }
    const t1 = process.hrtime.bigint();
    if (stream._corked !== before + iters) {
      throw new Error('subject sink eliminated');
    }
    return Number(t1 - t0) / iters;
  }

  const ratios = { own: [], subject: [] };
  const controls = [];
  for (let b = 0; b < blocks; b++) {
    const c1 = measureControl();
    const o1 = measureOwn();
    const s1 = measureSubject();
    const s2 = measureSubject();
    const o2 = measureOwn();
    const c2 = measureControl();
    const c = (c1 + c2) / 2;
    controls.push(c);
    ratios.own.push(((o1 + o2) / 2) / c);
    ratios.subject.push(((s1 + s2) / 2) / c);
  }
  process.stdout.write(JSON.stringify({ blocks, iters, ratios, controls }));
}

// ------------------------------------------------------------------ parent

function robust(values) {
  const sorted = values.slice().sort((a, b) => a - b);
  const median = sorted[Math.floor(sorted.length / 2)];
  const dev = values.map((v) => Math.abs(v - median)).sort((a, b) => a - b);
  const mad = dev[Math.floor(dev.length / 2)];
  const limit = 4 * (mad > 1e-12 ? mad : 1e-12);
  const kept = values.filter((v) => Math.abs(v - median) <= limit);
  return { median, kept: kept.length, min: Math.min(...kept), max: Math.max(...kept) };
}

function parent(extendsRoot, flatRoot) {
  const generated = !extendsRoot || !flatRoot;
  if (generated) {
    extendsRoot = REPO;
    flatRoot = makeTree();
  }
  const rounds = +(process.env.ROUNDS || 2);
  const collected = { flat: [], extends: [] };
  const controls = { flat: [], extends: [] };

  try {
    for (let r = 0; r < rounds; r++) {
      // ABBA, starting arm alternates between rounds.
      const first = r % 2 === 0 ? 'extends' : 'flat';
      const second = first === 'extends' ? 'flat' : 'extends';
      const order = [first, second, second, first];
      for (const label of order) {
        const root = label === 'flat' ? flatRoot : extendsRoot;
        const res = spawnSync(process.execPath, [__filename, '--child', root], {
          encoding: 'utf8', env: process.env, maxBuffer: 1 << 24
        });
        if (res.status !== 0) {
          throw new Error(label + ' child failed: ' + res.stderr);
        }
        const out = JSON.parse(res.stdout);
        const subj = robust(out.ratios.subject);
        const own = robust(out.ratios.own);
        collected[label].push(subj.median);
        controls[label].push(robust(out.controls).median);
        console.log('round ' + (r + 1) + ' ' + label.padEnd(7) +
                    ' subject/ctrl=' + subj.median.toFixed(4) +
                    ' own/ctrl=' + own.median.toFixed(4) +
                    ' ctrl=' + robust(out.controls).median.toFixed(3) + 'ns' +
                    ' kept=' + subj.kept + '/' + out.blocks);
      }
    }
  } finally {
    if (generated) {
      fs.rmSync(flatRoot, { recursive: true, force: true });
    }
  }

  const flat = robust(collected.flat), ext = robust(collected.extends);
  const ownFlat = robust(controls.flat), ownExt = robust(controls.extends);
  console.log('');
  console.log('subject/ctrl  flat=' + flat.median.toFixed(4) +
              '  extends=' + ext.median.toFixed(4) +
              '  extends/flat=' + (ext.median / flat.median).toFixed(4));
  console.log('spread        flat=[' + flat.min.toFixed(4) + ',' + flat.max.toFixed(4) + ']' +
              '  extends=[' + ext.min.toFixed(4) + ',' + ext.max.toFixed(4) + ']');
  console.log('control ns    flat=' + ownFlat.median.toFixed(3) +
              '  extends=' + ownExt.median.toFixed(3) +
              '  ratio=' + (ownExt.median / ownFlat.median).toFixed(4));
  const noise = Math.abs(ownExt.median / ownFlat.median - 1);
  if (noise > 0.02) {
    console.log('WARNING: the control arm moved by ' + (noise * 100).toFixed(1) +
                '% -- rerun on a quieter host before trusting the subject result.');
  }
}

if (process.argv[2] === '--child') {
  child(process.argv[3]);
} else {
  parent(process.argv[2], process.argv[3]);
}

// Measures the source-level Duplex trim techniques by compiling patched
// copies of `internal/streams/{writable,readable}` from process.binding('natives') and
// swapping their state classes onto the live internal modules between arms.
//
//   MODE=construct N=200000 node --expose-internals --no-warnings bench/micro/duplex-option1.js
//   MODE=attach N=50000 ...
//   MODE=deliver CHUNKS=8 CSZ=2048 N=20000 ...
//   MODE=end N=50000 ...
//
// Quadrants (interleaved in one process, ABBA):
//   base    - stock v26.15.0 Duplex, options-object constructor (node Http2Stream shape).
//   opt1    - Option 1a lazy WritableState.onwrite closure, 1b constructor not storing
//             kBufferedValue, 1c lazy ReadableState.pipes array; options path unchanged.
//   opt2    - Option 2 no-options constructor path: flags applied after super(), no options
//             object and no options branches in either state constructor.
//   opt1+2  - both changes.
//
// This is a node-core experiment: h2lean ships zero runtime deps and cannot patch node's
// stream core, so these edits are not available to the library itself. The measurement
// bounds what the Option 1/2 class of edits can recover out of the ~1.4 us Duplex cost.
'use strict';

const { primordials } = require('node:internal/test/binding');
const natives = process.binding('natives');

function load(name, patch) {
  const src = patch(natives[name].replace(/^\/\/# sourceURL=.*$/m, ''));
  const mod = { exports: {} };
  const req = (id) => {
    if (id === 'events') {
      return require('node:events');
    }
    if (id === 'buffer') {
      return require('node:buffer');
    }
    if (id.startsWith('internal/') || id === 'string_decoder' || id === 'util') {
      return require('node:' + id);
    }
    if (id.startsWith('node:')) {
      return require(id);
    }
    throw new Error('unmapped require ' + id + ' in ' + name);
  };
  new Function('primordials', 'require', 'module', 'exports', '__filename', '__dirname', src)(
    primordials, req, mod, mod.exports, name, ''
  );
  return mod.exports;
}

const wmod = require('node:internal/streams/writable');
const rmod = require('node:internal/streams/readable');
const origW = wmod.Writable.WritableState;
const origR = rmod.Readable.ReadableState;

const W = load('internal/streams/writable', (s) => {
  const out = s
    .replace('  this.onwrite = (er) => onwrite(stream, er);\n', '')
    .replace(/state\.onwrite/g, '(state.onwrite ??= (er) => onwrite(stream, er))')
    .replace('  resetBuffer(this);\n',
      '  this.bufferedIndex = 0;\n  this[kState] |= kAllBuffers | kAllNoop;\n  this[kState] &= ~kBuffered;\n');
  if (out === s) {
    throw new Error('writable patch failed');
  }
  return out;
});
const R = load('internal/streams/readable', (s) => {
  let out = s.replace('  this.pipes = [];\n', '');
  if (out === s) {
    throw new Error('readable patch failed');
  }
  out += '\nprimordials.ObjectDefineProperty(ReadableState.prototype, "pipes", { configurable: true, enumerable: true, get() { const pipes = []; primordials.ObjectDefineProperty(this, "pipes", { value: pipes, writable: true, enumerable: true, configurable: true }); return pipes; }, set(v) { primordials.ObjectDefineProperty(this, "pipes", { value: v, writable: true, enumerable: true, configurable: true }); } });\n';
  return out;
});

function useStates(patched) {
  wmod.Writable.WritableState = patched ? W.WritableState : origW;
  rmod.Readable.ReadableState = patched ? R.ReadableState : origR;
}

const { Duplex } = require('node:stream');
const CHUNKS = Number(process.env.CHUNKS || 8);
const CSZ = Number(process.env.CSZ || 2048);
const MODE = process.env.MODE || 'deliver';
const N = Number(process.env.N || 20000);
const ROUNDS = Number(process.env.ROUNDS || 5);
const body = Buffer.alloc(CSZ, 0x61);
let sink = 0;

class OptsStream extends Duplex {
  constructor() {
    super({ allowHalfOpen: true, decodeStrings: false, autoDestroy: false });
  }
  _read() {}
  _write(c, e, cb) {
    sink += c.length; cb();
  }
  _final(cb) {
    cb();
  }
}
class NoOptsStream extends Duplex {
  constructor() {
    super();
    this._readableState.autoDestroy = false;
    this._writableState.autoDestroy = false;
    this._writableState.decodeStrings = false;
  }
  _read() {}
  _write(c, e, cb) {
    sink += c.length; cb();
  }
  _final(cb) {
    cb();
  }
}

function feed(s) {
  for (let k = 0; k < CHUNKS; k++) {
    s.push(body);
  }
  s.push(null);
}

function bodyFor(Cls, n) {
  for (let i = 0; i < n; i++) {
    const s = new Cls();
    if (MODE === 'construct') {
      if (s === null) {
        sink++;
      } continue;
    }
    s.on('data', (c) => {
      sink += c.length;
    });
    s.on('end', () => {
      sink += 1;
    });
    if (MODE === 'end') {
      s.end(); s.push(null);
    } else if (MODE === 'deliver') {
      feed(s);
    }
  }
}

const ARMS = [
  ['base', OptsStream, false],
  ['opt1', OptsStream, true],
  ['opt2', NoOptsStream, false],
  ['opt1+2', NoOptsStream, true]
];

function drain() {
  return new Promise((res) => setImmediate(res));
}
async function measure(Cls, patched) {
  useStates(patched);
  for (let i = 0; i < 3; i++) {
    bodyFor(Cls, 3000); await drain();
  }
  const c0 = process.cpuUsage();
  bodyFor(Cls, N);
  await drain(); await drain();
  const cpu = process.cpuUsage(c0);
  return (cpu.user + cpu.system) / N;
}
function median(a) {
  const s = [...a].sort((x, y) => x - y);
  const m = s.length >> 1;
  return s.length % 2 ? s[m] : (s[m - 1] + s[m]) / 2;
}

(async () => {
  const samples = Object.fromEntries(ARMS.map(([name]) => [name, []]));
  for (let r = 0; r < ROUNDS; r++) {
    for (const [name, Cls, patched] of (r % 2 === 0 ? ARMS : [...ARMS].reverse())) {
      samples[name].push(await measure(Cls, patched));
    }
  }
  const med = Object.fromEntries(ARMS.map(([name]) => [name, median(samples[name])]));
  console.log(`MODE=${MODE} chunks=${CHUNKS}x${CSZ}B N=${N} rounds=${ROUNDS} sink=${sink}`);
  for (const [name] of ARMS) {
    const s = samples[name];
    const delta = name === 'base' ? '' : `  (${(med[name] - med.base >= 0 ? '+' : '')}${(med[name] - med.base).toFixed(4)} vs base)`;
    console.log(`  ${name.padEnd(8)} ${med[name].toFixed(4)} us/op  [${s.map((v) => v.toFixed(4)).join(' ')}]${delta}`);
  }
})();

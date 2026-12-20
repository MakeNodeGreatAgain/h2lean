// Measures upstream-readable patches by compiling patched
// copies of `internal/streams/readable` from process.binding('natives').
//
//   MODE=deliver CHUNKS=8 CSZ=2048 N=20000 ROUNDS=7 \
//     node --expose-internals --no-warnings bench/micro/readable-upstream-patches.js
//
// Arms (interleaved ABBA in one process):
//   base        - stock Readable.
//   skipMrm     - 4.1: skip maybeReadMore() after the direct addChunk emit branch in
//                 flowing mode (removes the read(0)/read-ahead tick).
//   bufFirst    - 4.5: test `chunk instanceof Buffer` before `typeof chunk === 'string'`
//                 in readableAddChunkPushByteMode.
//   both        - both patches.
'use strict';

const { primordials } = require('node:internal/test/binding');
const natives = process.binding('natives');

function loadReadable(patch) {
  const src = patch(natives['internal/streams/readable'].replace(/^\/\/# sourceURL=.*$/m, ''));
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
    throw new Error('unmapped require ' + id);
  };
  new Function('primordials', 'require', 'module', 'exports', '__filename', '__dirname', src)(
    primordials, req, mod, mod.exports, 'internal/streams/readable', ''
  );
  return mod.exports.Readable;
}

const Stock = require('node:stream').Readable;
const patched = (name, patch) => loadReadable(patch);

const SkipMrmBase = patched('skip', (s) => {
  const out = s.replace(
    '    if ((state[kState] & kNeedReadable) !== 0)\n' +
    '      emitReadable(stream);\n' +
    '  }\n' +
    '  maybeReadMore(stream, state);\n' +
    '}',
    '    if ((state[kState] & kNeedReadable) !== 0)\n' +
    '      emitReadable(stream);\n' +
    '    maybeReadMore(stream, state);\n' +
    '  }\n' +
    '}'
  );
  if (out === s) {
    throw new Error('skipMrm patch missed');
  }
  return out;
});

const BufferFirstBase = patched('buf', (s) => {
  const before =
    '  if (typeof chunk === \'string\') {\n' +
    '    encoding ||= state.defaultEncoding;\n' +
    '    if (state.encoding !== encoding) {\n' +
    '      chunk = Buffer.from(chunk, encoding);\n' +
    '      encoding = \'\';\n' +
    '    }\n' +
    '  } else if (chunk instanceof Buffer) {\n' +
    '    encoding = \'\';\n' +
    '  } else if (Stream._isArrayBufferView(chunk)) {';
  const after =
    '  if (chunk instanceof Buffer) {\n' +
    '    encoding = \'\';\n' +
    '  } else if (typeof chunk === \'string\') {\n' +
    '    encoding ||= state.defaultEncoding;\n' +
    '    if (state.encoding !== encoding) {\n' +
    '      chunk = Buffer.from(chunk, encoding);\n' +
    '      encoding = \'\';\n' +
    '    }\n' +
    '  } else if (Stream._isArrayBufferView(chunk)) {';
  const out = s.replace(before, after);
  if (out === s) {
    throw new Error('bufFirst patch missed');
  }
  return out;
});

const BothBase = patched('both', (s) => {
  let out = s.replace(
    '    if ((state[kState] & kNeedReadable) !== 0)\n' +
    '      emitReadable(stream);\n' +
    '  }\n' +
    '  maybeReadMore(stream, state);\n' +
    '}',
    '    if ((state[kState] & kNeedReadable) !== 0)\n' +
    '      emitReadable(stream);\n' +
    '    maybeReadMore(stream, state);\n' +
    '  }\n' +
    '}'
  );
  out = out.replace(
    '  if (typeof chunk === \'string\') {\n' +
    '    encoding ||= state.defaultEncoding;\n' +
    '    if (state.encoding !== encoding) {\n' +
    '      chunk = Buffer.from(chunk, encoding);\n' +
    '      encoding = \'\';\n' +
    '    }\n' +
    '  } else if (chunk instanceof Buffer) {\n' +
    '    encoding = \'\';\n' +
    '  } else if (Stream._isArrayBufferView(chunk)) {',
    '  if (chunk instanceof Buffer) {\n' +
    '    encoding = \'\';\n' +
    '  } else if (typeof chunk === \'string\') {\n' +
    '    encoding ||= state.defaultEncoding;\n' +
    '    if (state.encoding !== encoding) {\n' +
    '      chunk = Buffer.from(chunk, encoding);\n' +
    '      encoding = \'\';\n' +
    '    }\n' +
    '  } else if (Stream._isArrayBufferView(chunk)) {'
  );
  return out;
});

// 4.4: lazy ReadableState.buffer and pipes. The constructor stores neither array; a
// prototype accessor materializes it as an own data property on first access.
function lazyArrays(s, lazyBuffer, lazyPipes) {
  let out = s;
  if (lazyBuffer) {
    const next = out.replace('  this.buffer = [];\n', '');
    if (next === out) {
      throw new Error('lazyBuffer patch missed');
    }
    out = next;
  }
  if (lazyPipes) {
    const next = out.replace('  this.pipes = [];\n', '');
    if (next === out) {
      throw new Error('lazyPipes patch missed');
    }
    out = next;
  }
  let tail = '\n';
  for (const key of ['buffer', 'pipes']) {
    if ((key === 'buffer' && !lazyBuffer) || (key === 'pipes' && !lazyPipes)) {
      continue;
    }
    tail +=
      `primordials.ObjectDefineProperty(ReadableState.prototype, "${key}", { configurable: true, enumerable: true, ` +
      `get() { const v = []; primordials.ObjectDefineProperty(this, "${key}", { value: v, writable: true, enumerable: true, configurable: true }); return v; }, ` +
      `set(v) { primordials.ObjectDefineProperty(this, "${key}", { value: v, writable: true, enumerable: true, configurable: true }); } });\n`;
  }
  return out + tail;
}

const LazyBufBase = patched('lazyBuf', (s) => lazyArrays(s, true, false));
const LazyBothBase = patched('lazyBoth', (s) => lazyArrays(s, true, true));

const CHUNKS = Number(process.env.CHUNKS || 8);
const CSZ = Number(process.env.CSZ || 2048);
const N = Number(process.env.N || 20000);
const MODE = process.env.MODE || 'deliver';
const ROUNDS = Number(process.env.ROUNDS || 7);
const KICK = process.env.KICK === '1';
const body = Buffer.alloc(CSZ, 0x61);
let sink = 0;

function makeClass(Base) {
  return class R extends Base {
    _read() {}
  };
}
const Classes = {
  base: makeClass(Stock),
  lazyBuf: makeClass(LazyBufBase),
  lazyBoth: makeClass(LazyBothBase),
  skipMrm: makeClass(SkipMrmBase),
  bufFirst: makeClass(BufferFirstBase),
  both: makeClass(BothBase)
};

function feed(s) {
  for (let k = 0; k < CHUNKS; k++) {
    s.push(body);
  }
  s.push(null);
}

function run(Cls, n) {
  for (let i = 0; i < n; i++) {
    const s = new Cls();
    if (KICK) {
      s.read();
    }
    if (MODE === 'attach') {
      s.on('data', () => {}); continue;
    }
    s.on('data', (c) => {
      sink += c.length;
    });
    s.on('end', () => {
      sink += 1;
    });
    if (MODE === 'end') {
      s.push(null);
    } else {
      feed(s);
    }
  }
}
function drain() {
  return new Promise((res) => setImmediate(res));
}
async function measure(Cls) {
  for (let i = 0; i < 3; i++) {
    run(Cls, 3000); await drain();
  }
  const c0 = process.cpuUsage();
  run(Cls, N);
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
  const names = Object.keys(Classes);
  const samples = Object.fromEntries(names.map((name) => [name, []]));
  for (let r = 0; r < ROUNDS; r++) {
    const order = r % 2 === 0 ? names : [...names].reverse();
    for (const name of order) {
      samples[name].push(await measure(Classes[name]));
    }
  }
  const med = Object.fromEntries(names.map((name) => [name, median(samples[name])]));
  console.log(`MODE=${MODE} KICK=${KICK} chunks=${CHUNKS}x${CSZ}B N=${N} rounds=${ROUNDS} sink=${sink}`);
  for (const name of names) {
    const delta = name === 'base' ? '' : `  (${(med[name] - med.base >= 0 ? '+' : '')}${(med[name] - med.base).toFixed(4)} vs base)`;
    console.log(`  ${name.padEnd(10)} ${med[name].toFixed(4)} us/op  [${samples[name].map((v) => v.toFixed(4)).join(' ')}]${delta}`);
  }
})();

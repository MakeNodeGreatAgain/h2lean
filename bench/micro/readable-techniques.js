//   MODE=endpath  N=50000 ROUNDS=7  - §2.4 own end path and §4.3 end->close fusion
//   MODE=producer N=20000 ROUNDS=7  - §2.6 producer discipline
//   MODE=mixed    N=20000 ROUNDS=7  - contract side of §2.1/§2.3: mixed 'readable'+'data'
//
//   taskset -c 0-7 node bench/micro/readable-techniques.js
//
// Same harness conventions as readable-vs-duplex.js: fresh object per request, ABBA
// interleaved rounds, process.cpuUsage() (user+system) per request, drained to
// setImmediate so deferred ticks land inside the window.
'use strict';

const { EventEmitter } = require('node:events');
const { Readable } = require('node:stream');
const fastTick = require('../../lib/fast-tick');

const MODE = process.env.MODE || 'endpath';
const CHUNKS = Number(process.env.CHUNKS || 8);
const CSZ = Number(process.env.CSZ || 2048);
const N = Number(process.env.N || 20000);
const ROUNDS = Number(process.env.ROUNDS || 7);

const body = Buffer.alloc(CSZ, 0x61);
let sink = 0;

class RStream extends Readable {
  _read() {}
}

class OwnEndStream extends Readable {
  constructor() {
    super();
    this._tick = process.nextTick;
  }

  _read() {}

  // §2.4: when the consumer is flowing and the buffer is empty, one tick emits 'end'
  // and 'close' directly instead of push(null)'s onEofChunk -> endReadable -> destroy
  // chain. Probe-only ceiling: no error/timeout branches, no autoDestroy bookkeeping.
  _endFast() {
    if (this.readableFlowing && this.listenerCount('data') > 0) {
      this._tick(finishFast, this);
    } else {
      this.push(null);
    }
  }
}

class FastTickEndStream extends OwnEndStream {
  constructor() {
    super();
    this._tick = fastTick.schedule;
  }
}

function finishFast(stream) {
  sink += 1;
  stream.emit('end');
  stream.emit('close');
}

function feedPush(s) {
  for (let k = 0; k < CHUNKS; k++) {
    s.push(body);
  }
  s.push(null);
}

function drain() {
  return new Promise((res) => setImmediate(res));
}

function median(a) {
  const s = [...a].sort((x, y) => x - y);
  const m = s.length >> 1;
  return s.length % 2 ? s[m] : (s[m - 1] + s[m]) / 2;
}

const ARMS = {};

ARMS.endpath = [
  ['ee', (n) => {
    for (let i = 0; i < n; i++) {
      const s = new EventEmitter();
      s.on('data', () => {});
      s.on('end', () => {
        sink += 1;
      });
      s.emit('end');
    }
  }],
  ['readable-native', (n) => {
    for (let i = 0; i < n; i++) {
      const s = new RStream();
      s.on('data', () => {});
      s.on('end', () => {
        sink += 1;
      });
      s.push(null);
    }
  }],
  ['ownend-nextTick', (n) => {
    for (let i = 0; i < n; i++) {
      const s = new OwnEndStream();
      s.on('data', () => {});
      s.on('end', () => {
        sink += 1;
      });
      s._endFast();
    }
  }],
  ['ownend-fasttick', (n) => {
    for (let i = 0; i < n; i++) {
      const s = new FastTickEndStream();
      s.on('data', () => {});
      s.on('end', () => {
        sink += 1;
      });
      s._endFast();
    }
  }]
];

ARMS.producer = [
  ['listener-first', (n) => {
    for (let i = 0; i < n; i++) {
      const s = new RStream();
      s.on('data', (c) => {
        sink += c.length;
      });
      s.on('end', () => {
        sink += 1;
      });
      feedPush(s);
    }
  }],
  ['push-first', (n) => {
    for (let i = 0; i < n; i++) {
      const s = new RStream();
      for (let k = 0; k < CHUNKS; k++) {
        s.push(body);
      }
      s.push(null);
      s.on('data', (c) => {
        sink += c.length;
      });
      s.on('end', () => {
        sink += 1;
      });
    }
  }],
  ['listener-first-kick', (n) => {
    for (let i = 0; i < n; i++) {
      const s = new RStream();
      s.read();
      s.on('data', (c) => {
        sink += c.length;
      });
      s.on('end', () => {
        sink += 1;
      });
      feedPush(s);
    }
  }],
  ['push-first-kick', (n) => {
    for (let i = 0; i < n; i++) {
      const s = new RStream();
      s.read();
      for (let k = 0; k < CHUNKS; k++) {
        s.push(body);
      }
      s.push(null);
      s.on('data', (c) => {
        sink += c.length;
      });
      s.on('end', () => {
        sink += 1;
      });
    }
  }],
  ['coalesced-push', (n) => {
    const all = Buffer.alloc(CSZ * CHUNKS, 0x61);
    for (let i = 0; i < n; i++) {
      const s = new RStream();
      s.on('data', (c) => {
        sink += c.length;
      });
      s.on('end', () => {
        sink += 1;
      });
      s.push(all);
      s.push(null);
    }
  }],
  ['coalesced-copy', (n) => {
    const parts = [];
    for (let k = 0; k < CHUNKS; k++) {
      parts.push(body);
    }
    for (let i = 0; i < n; i++) {
      const all = Buffer.concat(parts, CSZ * CHUNKS);
      const s = new RStream();
      s.on('data', (c) => {
        sink += c.length;
      });
      s.on('end', () => {
        sink += 1;
      });
      s.push(all);
      s.push(null);
    }
  }],
  ['setEncoding-utf8', (n) => {
    for (let i = 0; i < n; i++) {
      const s = new RStream();
      s.setEncoding('utf8');
      s.on('data', (c) => {
        sink += c.length;
      });
      s.on('end', () => {
        sink += 1;
      });
      feedPush(s);
    }
  }],
  ['with-close-listener', (n) => {
    for (let i = 0; i < n; i++) {
      const s = new RStream();
      s.on('data', (c) => {
        sink += c.length;
      });
      s.on('end', () => {
        sink += 1;
      });
      s.on('close', () => {
        sink += 0;
      });
      feedPush(s);
    }
  }]
];

ARMS.mixed = [
  ['readable-only', (n) => {
    for (let i = 0; i < n; i++) {
      const s = new RStream();
      s.on('data', (c) => {
        sink += c.length;
      });
      s.on('end', () => {
        sink += 1;
      });
      feedPush(s);
    }
  }],
  ['readable-drain', (n) => {
    for (let i = 0; i < n; i++) {
      const s = new RStream();
      s.on('readable', () => {
        let c;
        while ((c = s.read()) !== null) {
          sink += c.length;
        }
      });
      s.on('end', () => {
        sink += 1;
      });
      feedPush(s);
    }
  }],
  ['mixed-both', (n) => {
    for (let i = 0; i < n; i++) {
      const s = new RStream();
      s.on('readable', () => {
        let c;
        while ((c = s.read()) !== null) {
          sink += c.length;
        }
      });
      s.on('data', (c) => {
        sink += c.length;
      });
      s.on('end', () => {
        sink += 1;
      });
      feedPush(s);
    }
  }]
];

async function measure(fn) {
  for (let i = 0; i < 3; i++) {
    fn(3000);
    await drain();
  }
  const c0 = process.cpuUsage();
  fn(N);
  await drain();
  await drain();
  const cpu = process.cpuUsage(c0);
  return (cpu.user + cpu.system) / N;
}

(async () => {
  const arms = ARMS[MODE];
  if (!arms) {
    throw new Error(`unknown MODE=${MODE}; have ${Object.keys(ARMS).join(', ')}`);
  }
  const samples = Object.fromEntries(arms.map(([name]) => [name, []]));
  for (let r = 0; r < ROUNDS; r++) {
    const order = r % 2 === 0 ? arms : [...arms].reverse();
    for (const [name, fn] of order) {
      samples[name].push(await measure(fn));
    }
  }
  console.log(`MODE=${MODE} chunks=${CHUNKS}x${CSZ}B N=${N} rounds=${ROUNDS} sink=${sink}`);
  for (const [name] of arms) {
    const s = samples[name];
    console.log(`  ${name.padEnd(24)} ${median(s).toFixed(4)} us/op  [${s.map((v) => v.toFixed(4)).join(' ')}]`);
  }
})();

'use strict';
// Paired client-side request() cost: node:http2 vs h2lean, one node:http2 server
// shared by both arms, identical call shape in both. CPU is read inside the
// client process; cpuPerReq is the verdict metric, not the wall-clock time.
//
//   GC=1 node bench/micro/client-request-cost.js --rounds=3 --duration=5
//   node bench/micro/client-request-cost.js --isolate
const { spawn, spawnSync } = require('node:child_process');
const net = require('node:net');
const path = require('node:path');

const ROOT = path.join(__dirname, '..', '..');
const argv = process.argv.slice(2);
const opt = Object.fromEntries(argv.map((a) => /^--([^=]+)=(.*)$/.exec(a))
  .filter(Boolean).map((m) => [m[1], m[2]]));

function median(xs) {
  const s = xs.slice().sort((a, b) => a - b);
  const m = s.length >> 1;
  return s.length % 2 ? s[m] : (s[m - 1] + s[m]) / 2;
}
const fmt = (x, d = 3) => Number.isFinite(x) ? x.toFixed(d) : '?';

function freshHeaders() {
  // Unfrozen, ten fields: the shape the request() pseudo passes scan.
  return {
    ':method': 'GET', ':path': '/', ':scheme': 'http', ':authority': 'localhost',
    'x-one': 'a', 'x-two': 'b', 'x-three': 'c', 'x-four': 'd', 'x-five': 'e', 'x-six': 'f'
  };
}

function freePort() {
  return new Promise((resolve) => {
    const s = net.createServer();
    s.listen(0, '127.0.0.1', () => {
      const p = s.address().port;
      s.close(() => resolve(p));
    });
  });
}

function arm() {
  const impl = opt.arm === 'node' ? require('node:http2') : require(ROOT + '/index.js');
  const shape = opt.shape;
  const client = impl.connect(`http://127.0.0.1:${opt.port}`);
  client.on('error', (e) => {
    console.error(e);
    process.exit(1);
  });
  let gcMs = 0;
  if (process.env.GC === '1') {
    const { PerformanceObserver } = require('node:perf_hooks');
    new PerformanceObserver((list) => {
      for (const e of list.getEntries()) {
        gcMs += e.duration;
      }
    }).observe({ entryTypes: ['gc'] });
  }
  const duration = Number(opt.duration) * 1000;
  const CONC = 64;
  let done = 0;
  let stop = false;
  const send = () => {
    // GET defaults to endStream; a body needs the same explicit override on both arms.
    const r = shape === 'body'
      ? client.request(freshHeaders(), { endStream: false })
      : client.request(freshHeaders());
    r.on('response', () => r.resume());
    r.on('end', () => {
      done++;
      if (!stop) {
        send();
      }
    });
    r.on('error', (e) => {
      console.error(e);
      process.exit(1);
    });
    if (shape === 'body') {
      r.end('hello');
    } else {
      r.end();
    }
  };
  client.on('connect', () => {
    const cpu0 = process.cpuUsage();
    for (let i = 0; i < CONC; i++) {
      send();
    }
    setTimeout(() => {
      stop = true;
    }, duration);
    setTimeout(() => {
      const cpu = process.cpuUsage(cpu0);
      const cpuMs = (cpu.user + cpu.system) / 1000;
      console.log('RESULT ' + JSON.stringify({
        arm: opt.arm, shape, n: done, cpuPerReq: cpuMs * 1000 / done,
        cpu: cpuMs, gc: gcMs
      }));
      client.close();
      process.exit(0);
    }, duration + 300);
  });
}

// Component probe: the passes request() walks over the flat [key,value,never]
// list, timed on the ten-field list built above. Names match the inventory.
function isolate() {
  const list = [];
  for (const [k, v] of Object.entries(freshHeaders())) {
    list.push(k, v, false);
  }
  const N = 500000;
  function time(label, fn) {
    for (let i = 0; i < N / 10; i++) {
      fn();
    }
    const t0 = process.hrtime.bigint();
    for (let i = 0; i < N; i++) {
      fn();
    }
    const ns = Number(process.hrtime.bigint() - t0) / N;
    console.log(`${ns.toFixed(1).padStart(7)} ns  ${label}`);
    return ns;
  }
  const sink = (v) => {
    globalThis.sink = v;
  };
  time('method scan', () => {
    for (let i = 0; i < list.length; i += 3) {
      if (list[i] === ':method') {
        sink(list[i + 1]);
        break;
      }
    }
  });
  time('protocol scan (CONNECT only)', () => {
    for (let i = 0; i < list.length; i += 3) {
      if (list[i] === ':protocol') {
        sink(true);
        break;
      }
    }
  });
  time('plain CONNECT scan (CONNECT only)', () => {
    let a = false, s = false, p = false;
    for (let i = 0; i < list.length; i += 3) {
      const k = list[i];
      if (k === ':authority') {
        a = true;
      } else if (k === ':scheme') {
        s = true;
      } else if (k === ':path') {
        p = true;
      }
    }
    sink(a || s || p);
  });
  time('three list.includes (values included)', () => {
    sink(list.includes(':authority') || list.includes(':scheme') || list.includes(':path'));
  });
  time('origin scan', () => {
    let scheme, authority;
    for (let i = 0; i < list.length; i += 3) {
      const k = list[i];
      if (k === ':scheme') {
        if (scheme === undefined) {
          scheme = list[i + 1];
        }
      } else if (k === ':authority') {
        authority = list[i + 1];
        break;
      } else if (k === 'host' && authority === undefined) {
        authority = list[i + 1];
      }
    }
    sink(scheme + authority);
  });
  time('combined single pass', () => {
    let method, hasProtocol = false, hasAuthority = false, hasScheme = false, hasPath = false;
    let scheme, authority, pseudoAuthority = false;
    for (let i = 0; i < list.length; i += 3) {
      const k = list[i];
      if (k === ':method') {
        if (method === undefined) {
          method = list[i + 1];
        }
      } else if (k === ':protocol') {
        hasProtocol = true;
      } else if (k === ':authority') {
        hasAuthority = true;
        if (!pseudoAuthority) {
          authority = list[i + 1];
          pseudoAuthority = true;
        }
      } else if (k === ':scheme') {
        hasScheme = true;
        if (scheme === undefined) {
          scheme = list[i + 1];
        }
      } else if (k === ':path') {
        hasPath = true;
      } else if (k === 'host' && !pseudoAuthority) {
        authority = list[i + 1];
      }
    }
    sink(method + hasProtocol + hasAuthority + hasScheme + hasPath + scheme + authority);
  });
}

async function driver() {
  const rounds = Number(opt.rounds || 3);
  const duration = Number(opt.duration || 5);
  const port = await freePort();
  const server = spawn(process.execPath, ['-e', `
    const http2 = require('node:http2');
    const s = http2.createServer((req, res) => {
      req.resume();
      res.writeHead(200, { 'content-type': 'text/plain' });
      res.end('x');
    });
    s.listen(${port}, '127.0.0.1', () => console.log('READY'));
  `], { stdio: ['ignore', 'pipe', 'inherit'] });
  await new Promise((resolve) => server.stdout.once('data', resolve));
  const samples = {};
  try {
    for (const shape of ['get', 'body']) {
      samples[shape] = { node: [], h2lean: [] };
      for (let r = 0; r < rounds; r++) {
        const order = r % 2 === 0
          ? ['node', 'h2lean', 'h2lean', 'node']
          : ['h2lean', 'node', 'node', 'h2lean'];
        for (const a of order) {
          const res = spawnSync(process.execPath, [
            __filename, `--arm=${a}`, `--shape=${shape}`,
            `--duration=${duration}`, `--port=${port}`
          ], { encoding: 'utf8' });
          const line = (res.stdout || '').split('\n').reverse().find((l) => l.startsWith('RESULT '));
          if (!line) {
            console.log(`NO RESULT arm=${a} shape=${shape} exit=${res.status} ${(res.stderr || '').slice(0, 200)}`);
            return;
          }
          const j = JSON.parse(line.slice('RESULT '.length));
          samples[shape][a].push(j.cpuPerReq);
          console.log(`  ${shape} r${r + 1}/${rounds} arm=${a} n=${j.n} cpuPerReq=${fmt(j.cpuPerReq)}us gc=${fmt(j.gc, 0)}ms`);
        }
      }
    }
  } finally {
    server.kill();
  }
  console.log('\nshape   node us/req   h2lean us/req   ratio (node/h2lean)   spread node/h2lean   verdict');
  for (const shape of ['get', 'body']) {
    const s = samples[shape];
    const nm = median(s.node), hm = median(s.h2lean);
    const ns = (Math.max(...s.node) - Math.min(...s.node)) / Math.min(...s.node) * 100;
    const hs = (Math.max(...s.h2lean) - Math.min(...s.h2lean)) / Math.min(...s.h2lean) * 100;
    const ratio = nm / hm;
    const floor = Math.max(ns, hs);
    const verdict = ratio > 1 + floor / 100 ? 'h2lean faster (outside spread)'
      : ratio < 1 - floor / 100 ? 'node faster (outside spread)' : 'INSIDE NOISE';
    console.log(`${shape.padEnd(7)} ${fmt(nm).padStart(11)} ${fmt(hm).padStart(15)}`
      + ` ${fmt(ratio).padStart(19)}x ${fmt(ns, 1).padStart(8)}%/${fmt(hs, 1)}%`.padEnd(26)
      + `  ${verdict}`);
  }
}

if (opt.arm) {
  arm();
} else if (argv.includes('--isolate')) {
  isolate();
} else {
  driver();
}

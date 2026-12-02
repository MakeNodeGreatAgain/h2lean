'use strict';
// Client-side paired-arm driver: fresh headers object per request (the shape that
// makes the outbound block cache miss on every request). CPU is read inside the
// client process; the node:http2 server lives in its own child process.
//
//   GC=1 node bench/micro/client-fresh-cpu.js /path/to/tree 6000
// Pair two trees with an ABBA shell loop and compare each arm to its own spread.
const { spawn } = require('node:child_process');
const root = process.argv[2];
const DURATION = Number(process.argv[3] || 6000);
const CONC = 64;
const h2lean = require(root + '/index.js');
let gcMs = 0;
if (process.env.GC === '1') {
  const { PerformanceObserver } = require('node:perf_hooks');
  new PerformanceObserver((list) => {
    for (const e of list.getEntries()) {
      gcMs += e.duration;
    }
  }).observe({ entryTypes: ['gc'] });
}
const net = require('node:net');

const probe = net.createServer();
probe.listen(0, '127.0.0.1', () => {
  const port = probe.address().port;
  probe.close(() => {
    const child = spawn(process.execPath, ['-e', `
      const http2 = require('node:http2');
      const s = http2.createServer((req, res) => {
        req.resume();
        res.writeHead(200, { 'content-type': 'text/plain' });
        res.end('x');
      });
      s.listen(${port}, '127.0.0.1', () => console.log('ready'));
    `], { stdio: ['ignore', 'pipe', 'inherit'] });
    let out = '';
    child.stdout.on('data', (d) => {
      out += d;
    });
    const wait = (ms) => new Promise((r) => setTimeout(r, ms));
    (async () => {
      for (let i = 0; i < 100 && !/ready/.test(out); i++) {
        await wait(50);
      }
      const client = h2lean.connect('http://127.0.0.1:' + port);
      client.on('error', (e) => {
        console.error(e); process.exit(1);
      });
      let done = 0; let stop = false;
      const cpu0 = process.cpuUsage();
      const send = () => {
        const r = client.request({
          ':method': 'GET', ':path': '/', ':scheme': 'http',
          ':authority': 'localhost', 'x-test': 'value'
        });
        r.on('response', () => r.resume());
        r.on('end', () => {
          done++; if (!stop) {
            send();
          }
        });
        r.on('error', (e) => {
          console.error(e); process.exit(1);
        });
        r.end();
      };
      client.on('connect', () => {
        for (let i = 0; i < CONC; i++) {
          send();
        }
        setTimeout(() => {
          stop = true;
        }, DURATION);
      });
      await wait(DURATION + 500);
      const cpu = process.cpuUsage(cpu0);
      const cpuMs = (cpu.user + cpu.system) / 1000;
      console.log(`RESULT ${root} completed=${done} cpuPerReq=${(cpuMs * 1000 / done).toFixed(3)}us cpu=${cpuMs.toFixed(0)}ms gc=${gcMs.toFixed(0)}ms`);
      client.close();
      child.kill();
      process.exit(0);
    })();
  });
});

'use strict';
// Live probe of compat res.writeHead() headers-argument edge cases against a
// live node:http2 server (v26.15.0) or the same server stack on h2lean.
// Usage: node tools/probe-writehead-null.js <node:http2|h2lean>

const http2 = require('node:http2');
const lib = process.argv[2] === 'h2lean' ? require('../index') : require('node:http2');

const cases = [
  ['res.writeHead(200, null)', (res) => res.writeHead(200, null)],
  ['res.writeHead(200, undefined)', (res) => res.writeHead(200, undefined)],
  ['res.writeHead(200, 42)', (res) => res.writeHead(200, 42)],
  ['res.writeHead(200, \'custom\', null)', (res) => res.writeHead(200, 'custom', null)],
  ['res.writeHead(200)', (res) => res.writeHead(200)]
];

process.on('warning', () => {});

async function run() {
  const results = new Array(cases.length);
  const srv = lib.createServer((req, res) => {
    const i = Number(req.url.slice(1));
    let thrown = false;
    let code = '';
    let message = '';
    let ctor = '';
    try {
      cases[i][1](res);
    } catch (err) {
      thrown = true;
      code = err && err.code || '';
      message = err && err.message || '';
      ctor = err && err.constructor && err.constructor.name || '';
    }
    results[i] = { thrown, code, message, ctor };
    res.end('ok');
  });
  srv.on('error', () => {});
  await new Promise((resolve) => srv.listen(0, '127.0.0.1', resolve));
  const port = srv.address().port;
  const client = http2.connect(`http://127.0.0.1:${port}`);
  client.on('error', () => {});

  for (let i = 0; i < cases.length; i++) {
    await new Promise((resolve, reject) => {
      const req = client.request({ ':path': `/${i}`, ':method': 'GET' });
      req.on('error', reject);
      req.on('response', (headers) => {
        const names = Object.keys(headers).filter((k) => !k.startsWith(':')).sort();
        results[i].names = names;
        results[i].count = names.length;
      });
      req.setEncoding('utf8');
      req.resume();
      req.on('end', resolve);
      req.end();
    });
  }

  for (let i = 0; i < cases.length; i++) {
    const r = results[i];
    console.log([
      cases[i][0],
      r.thrown ? 'yes' : 'no',
      r.code || '-',
      r.ctor || '-',
      `"${r.message}"`,
      `${r.count} [${r.names.join(',')}]`
    ].join(' | '));
  }
  client.destroy();
  srv.close();
}

run().catch((err) => {
  console.error(err);
  process.exitCode = 1;
});

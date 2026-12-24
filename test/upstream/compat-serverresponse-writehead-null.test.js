// Differential test of compat `res.writeHead()` with a null headers argument.
//
// Scenario source: `tools/probe-writehead-null.js` against a live
// node:http2 v26.15.0 server. node's compat guard is
// `} else if (typeof headers === 'object') {` with no null exemption
// (internal/http2/compat.js:787-788, read off the v26.15.0 binary):
// ObjectKeys(null) throws `TypeError: Cannot convert undefined or null to object`
// with no `code`, while `undefined`, a number and an omitted argument fall through.
//
// Per arm, four requests on one client: the caught `writeHead(200, null)` error
// records `<is TypeError>:<message>:<code>`, the other three record `no-throw`;
// the client records `:status`, the response header names minus `date` (all four
// yield just `:status`), the body 'ok', 'end' and 'close'. The throwing handler
// catches and still ends the response, as in the probe. Each arm has a bounded
// watchdog, destroys its client and awaits `closeServer(srv)` in a finally block.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, connect, closeServer } = require('../diff-harness');

function withTimeout(promise, label) {
  let timer;
  const guard = new Promise((_, reject) => {
    timer = setTimeout(() => reject(new Error(`timeout: ${label}`)), 6000);
  });
  return Promise.race([promise, guard]).finally(() => clearTimeout(timer));
}

const CASES = new Map([
  ['null', (res) => res.writeHead(200, null)],
  ['undefined', (res) => res.writeHead(200, undefined)],
  ['42', (res) => res.writeHead(200, 42)],
  ['omitted', (res) => res.writeHead(200)]
]);

async function writeHeadNullArm(lib) {
  const lines = [];
  const push = (line) => lines.push(line);
  let client;
  const srv = lib.createServer((req, res) => {
    const name = req.url.slice(1);
    res.on('error', (err) => push(`res-error:${err.code}`));
    req.on('error', (err) => push(`req-error:${err.code}`));
    res.on('finish', () => push('res-finish'));
    try {
      CASES.get(name)(res);
      push(`${name}:no-throw`);
    } catch (err) {
      push(`${name}:${err instanceof TypeError}:${err && err.message}:${err && err.code}`);
    }
    res.end('ok');
  });
  srv.on('error', () => {});
  try {
    const port = await listen(srv);
    client = connect(port);
    for (const name of CASES.keys()) {
      await withTimeout(new Promise((resolve, reject) => {
        const req = client.request({ ':path': `/${name}`, ':method': 'GET' });
        req.on('error', reject);
        req.on('response', (headers) => {
          push(`cli-${name}-status:${headers[':status']}`);
          const names = Object.keys(headers).filter((k) => k !== 'date').sort();
          push(`cli-${name}-headers:${names.join(',')}`);
        });
        req.setEncoding('latin1');
        req.on('data', (chunk) => push(`cli-${name}-data:${chunk}`));
        req.on('end', () => push(`cli-${name}-end`));
        req.on('close', () => {
          push(`cli-${name}-close`);
          resolve();
        });
        req.end();
        req.resume();
      }), `writehead-null ${name}`);
    }
    return lines.sort();
  } finally {
    if (client) {
      client.destroy();
    }
    await closeServer(srv);
  }
}

const NODE = [
  '42:no-throw',
  'cli-42-close', 'cli-42-data:ok', 'cli-42-end', 'cli-42-headers::status',
  'cli-42-status:200',
  'cli-null-close', 'cli-null-data:ok', 'cli-null-end', 'cli-null-headers::status',
  'cli-null-status:200',
  'cli-omitted-close', 'cli-omitted-data:ok', 'cli-omitted-end',
  'cli-omitted-headers::status', 'cli-omitted-status:200',
  'cli-undefined-close', 'cli-undefined-data:ok', 'cli-undefined-end',
  'cli-undefined-headers::status', 'cli-undefined-status:200',
  'null:true:Cannot convert undefined or null to object:undefined',
  'omitted:no-throw',
  'res-finish', 'res-finish', 'res-finish', 'res-finish',
  'undefined:no-throw'
];

test('upstream compat-serverresponse-writehead-null: null headers throws', async () => {
  const native = await writeHeadNullArm(http2);
  const ours = await writeHeadNullArm(h2lean);
  assert.deepStrictEqual(native, NODE);
  assert.deepStrictEqual(ours, native);
});

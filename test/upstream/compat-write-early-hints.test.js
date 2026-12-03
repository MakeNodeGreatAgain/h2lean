// Port of node's `test/parallel/test-http2-compat-write-early-hints.js` at nodejs/node
// SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a (CONTRIBUTING.md §1: the upstream file is a
// scenario source, node's measured value is the expectation).
//
// Upstream scenario: three compat handlers send early hints before the full response -- a
// string Link, an array of two Links, and an empty array. The client checks one 103 block
// with the exact Link value for the first two cases and no 103 for the empty array; every
// case ends with status 200 and the body "response content".
//
// Adaptations: each of the three blocks becomes one parameterised arm; `common.mustCall`/
// `mustNotCall` and the body assertions become transcript lines. The client records the
// 103 status and Link, the final status, the latin1 body, end and close, and the handler
// records the return value of writeEarlyHints().
//
// Node values pinned off the running v26.12.1 binary (scratch probe with the same handler and
// client script on both stacks): string and array return true with one 103 whose Link is the
// string, or the array joined with ", "; the empty array returns false with no 103; all
// three deliver 200 and "response content". h2lean matched every case.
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

function closed(req) {
  return new Promise((resolve) => req.once('close', resolve));
}

async function earlyHintsArm(lib, hints) {
  const lines = [];
  const push = (line) => lines.push(line);
  const srv = lib.createServer((req, res) => {
    push('handler');
    res.on('error', (err) => push(`res-error:${err.code}`));
    try {
      push('sync:' + res.writeEarlyHints(hints));
    } catch (err) {
      push(`throw:${err.code}|${err.name}|${err.message}`);
    }
    res.end('response content');
  });
  srv.on('error', () => {});
  let client;
  try {
    const port = await listen(srv);
    client = connect(port);
    const req = client.request();
    req.on('error', (err) => push(`cli-error:${err.code}`));
    req.on('headers', (headers) => push(`cli-info:${headers[':status']}:${JSON.stringify(headers.link)}`));
    req.on('response', (headers) => push(`cli-status:${headers[':status']}`));
    req.setEncoding('latin1');
    let body = '';
    req.on('data', (chunk) => {
      body += chunk;
    });
    req.on('end', () => push('cli-end'));
    req.on('close', () => {
      push('cli-body:' + body);
      push('cli-close');
    });
    req.end();
    await withTimeout(closed(req), 'early hints');
    return [...lines].sort();
  } finally {
    if (client) {
      client.destroy();
    }
    await closeServer(srv);
  }
}

const cases = [
  ['string link', { link: '</styles.css>; rel=preload; as=style' }, [
    'cli-body:response content',
    'cli-close',
    'cli-end',
    'cli-info:103:"</styles.css>; rel=preload; as=style"',
    'cli-status:200',
    'handler',
    'sync:true'
  ]],
  ['array of links', {
    link: [
      '</styles.css>; rel=preload; as=style',
      '</scripts.js>; rel=preload; as=script'
    ]
  }, [
    'cli-body:response content',
    'cli-close',
    'cli-end',
    'cli-info:103:"</styles.css>; rel=preload; as=style, </scripts.js>; rel=preload; as=script"',
    'cli-status:200',
    'handler',
    'sync:true'
  ]],
  ['empty array', { link: [] }, [
    'cli-body:response content',
    'cli-close',
    'cli-end',
    'cli-status:200',
    'handler',
    'sync:false'
  ]]
];

for (const [name, hints, NODE] of cases) {
  test(`upstream compat-write-early-hints: ${name}`, async () => {
    const native = await earlyHintsArm(http2, hints);
    const ours = await earlyHintsArm(h2lean, hints);
    assert.deepStrictEqual(native, NODE);
    assert.deepStrictEqual(ours, native);
  });
}

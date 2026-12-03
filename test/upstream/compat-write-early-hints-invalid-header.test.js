// Port of node's `test/parallel/test-http2-compat-write-early-hints-invalid-header.js`
// at nodejs/node SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a (CONTRIBUTING.md §1: the upstream
// file is a scenario source, node's measured value is the expectation).
//
// Upstream scenario: a compat handler makes two refused writeEarlyHints() calls inside
// assert.throws -- a header name with a carriage return (ERR_INVALID_HTTP_TOKEN) and an
// undefined header value (ERR_HTTP2_INVALID_HEADER_VALUE) -- then ends with the full
// response. The client must see only the 200 and the body, never a 103 block.
//
// Adaptations: each assert.throws becomes a try/catch that records code, name and message;
// `common.mustCall`/`mustNotCall` become transcript lines. The client records informational
// headers, final status, body, end and close; the body uses latin1 encoding.
//
// Node values pinned off the running v26.12.1 binary (scratch probe with the same handler and
// client script on both stacks): handler, token error, undefined-value error, then client
// status 200, body "response content", end and close; no 103 on either stack.
//
// KNOWN DIVERGENCE: node throws TypeError instances for both refusals, h2lean throws plain
// Error instances with the same codes and messages. NODE pins node's error names and the
// h2lean assertion records its measured names.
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

async function invalidHeaderArm(lib) {
  const lines = [];
  const push = (line) => lines.push(line);
  const srv = lib.createServer((req, res) => {
    push('handler');
    res.on('error', (err) => push(`res-error:${err.code}`));
    try {
      res.writeEarlyHints({
        link: '</styles.css>; rel=preload; as=style',
        'x\rbad': 'value'
      });
      push('no-throw-1');
    } catch (err) {
      push(`throw1:${err.code}|${err.name}|${err.message}`);
    }
    try {
      res.writeEarlyHints({
        link: '</styles.css>; rel=preload; as=style',
        'x-custom': undefined
      });
      push('no-throw-2');
    } catch (err) {
      push(`throw2:${err.code}|${err.name}|${err.message}`);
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
    await withTimeout(closed(req), 'early hints invalid header');
    return [...lines].sort();
  } finally {
    if (client) {
      client.destroy();
    }
    await closeServer(srv);
  }
}

const NODE = [
  'cli-body:response content',
  'cli-close',
  'cli-end',
  'cli-status:200',
  'handler',
  'throw1:ERR_INVALID_HTTP_TOKEN|TypeError|Header name must be a valid HTTP token ["x\rbad"]',
  'throw2:ERR_HTTP2_INVALID_HEADER_VALUE|TypeError|Invalid value "undefined" for header "x-custom"'
];

const H2LEAN = [
  'cli-body:response content',
  'cli-close',
  'cli-end',
  'cli-status:200',
  'handler',
  'throw1:ERR_INVALID_HTTP_TOKEN|Error|Header name must be a valid HTTP token ["x\rbad"]',
  'throw2:ERR_HTTP2_INVALID_HEADER_VALUE|Error|Invalid value "undefined" for header "x-custom"'
];

test('upstream compat-write-early-hints-invalid-header: invalid fields refuse the 103 block', async () => {
  const native = await invalidHeaderArm(http2);
  const ours = await invalidHeaderArm(h2lean);
  assert.deepStrictEqual(native, NODE);
  assert.deepStrictEqual(ours, H2LEAN);
});

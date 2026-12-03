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
// Measured on 22.23.5, 24.22.3 and 26.12.1 in the same session: node 22's compat
// writeEarlyHints copies the extra fields into additionalHeaders without an assertValidHeader
// call, so an undefined value is accepted and the 103 reaches the client (the 'no-throw-2' and
// 'cli-info' lines below). From 24 the compat layer validates each field and routes the block
// through writeInformation, refusing both fields. The node arm follows that measured 22->24
// boundary; h2lean keeps the v26 transcript on every major. Three runs per binary produced
// identical transcripts, so the node 22 verdict is pinned rather than skipped.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, connect, closeServer } = require('../diff-harness');
const { NODE_MAJOR } = require('../node-version');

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

// node 22.23.5: the undefined value is not refused and the 103 block reaches the client.
const NODE_BEFORE_24 = [
  'cli-body:response content',
  'cli-close',
  'cli-end',
  'cli-info:103:"</styles.css>; rel=preload; as=style"',
  'cli-status:200',
  'handler',
  'no-throw-2',
  'throw1:ERR_INVALID_HTTP_TOKEN|TypeError|Header name must be a valid HTTP token ["x\rbad"]'
];
const NODE_EXPECTED = NODE_MAJOR >= 24 ? NODE : NODE_BEFORE_24;

test('upstream compat-write-early-hints-invalid-header: invalid fields refuse the 103 block', async () => {
  const native = await invalidHeaderArm(http2);
  const ours = await invalidHeaderArm(h2lean);
  assert.deepStrictEqual(native, NODE_EXPECTED,
    'read off the running binary; node 22 accepts the undefined value and sends the 103');
  assert.deepStrictEqual(ours, NODE, 'h2lean follows v26.12.1 on every major');
  if (NODE_MAJOR >= 24) {
    assert.deepStrictEqual(ours, native);
  } else {
    assert.notDeepStrictEqual(ours, native,
      'node 22 sends the 103 and accepts the undefined value; h2lean keeps the v26 verdict');
  }
});

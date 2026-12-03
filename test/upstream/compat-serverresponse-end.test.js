// Port of node's `test/parallel/test-http2-compat-serverresponse-end.js` at nodejs/node
// SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a (CONTRIBUTING.md §1: the upstream file is a
// scenario source, node's measured value is the expectation).
//
// Upstream scenario: ten blocks pin the compat `res.end()` surface — (1) chunk/encoding/
// callback with repeated calls, (2) returning the response itself, (3) an omitted encoding
// for a non-ASCII string, (4) omitting chunk and encoding, (5) a HEAD request answered by
// writeHead() plus end('data') with the finished flags, (6) end() releasing a deferred
// request 'end', (7) end() called from the stream's 'close' event, (8) a HEAD answer after a
// short timer, (9) 'finish' versus a repeated end() callback, and (10) a HEAD answer with
// just .end('data').
//
// Adaptations: `common.mustCall`/`mustNotCall` and every `assert` become recorded transcript
// lines; `common.hasCrypto` is irrelevant for these h2c scenarios and `platformTimeout(10)`
// becomes a plain 10 ms timer; the client records the status, the HEAD end-of-stream flag,
// the foo header and the body, and each arm waits a bounded window before destroying its
// client and server in a finally block. No generated `date` header is part of these
// transcripts.
//
// Node values pinned off the running v26.12.1 binary (scratch probe with the same handlers
// and client scripts on both stacks): every block ends with a client 'end' and a server
// 'finish' with writableEnded true. Case 1's five end() callbacks all fire; cases 2 and 4
// have no DATA and report flag 5; cases 5 to 10 are HEAD answers with flag 5 (the foo
// header is visible in cases 5, 7, 8 and 9); case 6's deferred request 'end' fires; case 7's
// stream 'close' fires before the response finishes; case 8's 10 ms timer fires. The exact
// pinned transcript for each block is in the NODE object below.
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

function requestHeaders(port, method) {
  return {
    ':path': '/',
    ':method': method,
    ':scheme': 'http',
    ':authority': `127.0.0.1:${port}`
  };
}

async function endArm(lib, which) {
  const lines = [];
  const push = (line) => lines.push(line);
  const cb = (label) => (err) => push(`end-cb:${label}:${err ? err.code : 'ok'}`);
  const srv = lib.createServer((req, res) => {
    push('handler');
    req.on('error', (err) => push(`req-error:${err.code}`));
    res.on('error', (err) => push(`res-error:${err.code}`));
    res.on('finish', () => push(`res-finish:${res.writableEnded}`));
    switch (which) {
      case 1:
        res.end('end', 'utf8', cb('chunk'));
        res.end(cb('again'));
        process.nextTick(() => res.end(cb('tick')));
        res.on('finish', () => res.end(cb('on-finish')));
        res.end(cb('last'));
        break;
      case 2:
        push(`end-return-1:${res.end() === res}`);
        push(`end-return-2:${res.end() === res}`);
        break;
      case 3:
        res.end('test\uD83D\uDE00', cb('unicode'));
        break;
      case 4:
        res.end(cb('empty'));
        break;
      case 5:
        push(`finished-before:${res.finished}`);
        push(`writableEnded-before:${res.writableEnded}`);
        res.writeHead(http2.constants.HTTP_STATUS_OK, { foo: 'bar' });
        push(`finished-after-head:${res.finished}`);
        res.end('data', cb('head-data'));
        push(`finished-after-end:${res.finished}`);
        push(`writableEnded-after-end:${res.writableEnded}`);
        break;
      case 6:
        req.on('end', () => push('req-end'));
        res.end();
        break;
      case 7:
        res.writeHead(http2.constants.HTTP_STATUS_OK, { foo: 'bar' });
        res.stream.on('close', () => {
          push('stream-close');
          res.end(cb('in-stream-close'));
        });
        break;
      case 8:
        setTimeout(() => {
          push('timeout');
          res.writeHead(http2.constants.HTTP_STATUS_OK, { foo: 'bar' });
          res.end('data', cb('after-timeout'));
        }, 10);
        break;
      case 9: {
        let finished = false;
        res.writeHead(http2.constants.HTTP_STATUS_OK, { foo: 'bar' });
        res.on('finish', () => {
          finished = false;
        });
        res.end('data', () => {
          push(`end-cb-finished:${finished}`);
          res.end('data', cb('repeat'));
        });
        break;
      }
      case 10:
        res.end('data', cb('head-only'));
        res.end(cb('head-only-repeat'));
        break;
    }
  });
  srv.on('error', () => {});
  let client;
  try {
    const port = await listen(srv);
    client = connect(port);
    const req = client.request(requestHeaders(port, which >= 5 ? 'HEAD' : 'GET'));
    req.on('error', (err) => push(`cli-error:${err.code}`));
    req.on('response', (headers, flags) => {
      push(`cli-response:${headers[':status']}:${flags}:${headers.foo || '-'}`);
    });
    req.setEncoding('latin1');
    req.on('data', (chunk) => push(`cli-data:${chunk}`));
    req.on('end', () => push('cli-end'));
    req.end();
    req.resume();
    await withTimeout(new Promise((resolve) => setTimeout(resolve, 300)), `compat end case ${which}`);
    return [...lines].sort();
  } finally {
    if (client) {
      client.destroy();
    }
    await closeServer(srv);
  }
}

// Every repeated end() callback is invoked once; GET responses with a body carry the
// non-END_STREAM header flag 4, while empty and HEAD responses carry flag 5. The latin1
// reading of case 3's emoji is the utf8 byte sequence as individual latin1 characters.
const NODE = {
  1: [
    'cli-data:end', 'cli-end', 'cli-response:200:4:-', 'end-cb:again:ok',
    'end-cb:chunk:ok', 'end-cb:last:ok', 'end-cb:on-finish:ok', 'end-cb:tick:ok',
    'handler', 'res-finish:true'
  ],
  2: [
    'cli-end', 'cli-response:200:5:-', 'end-return-1:true', 'end-return-2:true',
    'handler', 'res-finish:true'
  ],
  3: [
    'cli-data:test\u00f0\u009f\u0098\u0080', 'cli-end', 'cli-response:200:4:-',
    'end-cb:unicode:ok', 'handler', 'res-finish:true'
  ],
  4: ['cli-end', 'cli-response:200:5:-', 'end-cb:empty:ok', 'handler', 'res-finish:true'],
  5: [
    'cli-end', 'cli-response:200:5:bar', 'end-cb:head-data:ok',
    'finished-after-end:true', 'finished-after-head:false', 'finished-before:false',
    'handler', 'res-finish:true', 'writableEnded-after-end:true',
    'writableEnded-before:false'
  ],
  6: ['cli-end', 'cli-response:200:5:-', 'handler', 'req-end', 'res-finish:true'],
  7: [
    'cli-end', 'cli-response:200:5:bar', 'end-cb:in-stream-close:ok', 'handler',
    'res-finish:true', 'stream-close'
  ],
  8: [
    'cli-end', 'cli-response:200:5:bar', 'end-cb:after-timeout:ok', 'handler',
    'res-finish:true', 'timeout'
  ],
  9: [
    'cli-end', 'cli-response:200:5:bar', 'end-cb-finished:false',
    'end-cb:repeat:ok', 'handler', 'res-finish:true'
  ],
  10: [
    'cli-end', 'cli-response:200:5:-', 'end-cb:head-only-repeat:ok',
    'end-cb:head-only:ok', 'handler', 'res-finish:true'
  ]
};

for (const which of Object.keys(NODE)) {
  test(`upstream compat-serverresponse-end case ${which}`, async () => {
    const native = await endArm(http2, Number(which));
    const ours = await endArm(h2lean, Number(which));
    assert.deepStrictEqual(native, NODE[which]);
    assert.deepStrictEqual(ours, native);
  });
}

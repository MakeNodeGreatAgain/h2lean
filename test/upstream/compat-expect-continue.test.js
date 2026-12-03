// Port of node's `test/parallel/test-http2-compat-expect-continue.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a (CONTRIBUTING.md §1: the upstream file is a
// scenario source, node's measured value is the expectation).
//
// Upstream scenario, two blocks: (1) a normal 'request' handler answers a POST carrying
// expect: 100-continue with a body, and the client must see 'continue' before 'response',
// both before it ends the request; (2) the same flow with an empty res.end() and a request
// that only sets :path, so the default method is GET. In both blocks the client reads the
// response body to completion.
//
// Adaptations: the two blocks are two arms of one function; common.mustCall() counters and
// the in-listener asserts become recorded lines; the client's 100 is recorded under both
// 'continue' and 'information'; bodies are JSON-quoted so an empty body is visible as '""'.
// Each arm is bounded by a watchdog, with server and client torn down in one place.
//
// Node values pinned (read off the running v26.12.1 binary, scratch probe
// out/probe-compat-expect-continue.js, 2/2 runs per block): no 'checkContinue' listener is
// needed -- the server sends a 100 by itself. The client sees exactly one 'continue' and no
// 'information' event; :status is 200 with continue=true; the request handler sees POST in
// block 1 and GET in block 2; the response-sent flag is true with a body and false when
// res.end() has no body; 'end' carries the body and reports both continue=true and
// response=true. h2lean matched every line of both blocks in the same probe.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

const BODY = 'other stuff!\n';

const EXPECTED = {
  body: [
    'cli-close',
    'continue 1',
    `end ${JSON.stringify(BODY)} continue=true response=true`,
    'request POST',
    'response 200 continue=true sent=true'
  ],
  empty: [
    'cli-close',
    'continue 1',
    'end "" continue=true response=true',
    'request GET',
    'response 200 continue=true sent=false'
  ]
};

function expectContinueArm(lib, variant) {
  return new Promise((resolve) => {
    const lines = [];
    let client;
    let done = false;
    let sentResponse = false;
    const finish = () => {
      if (done) {
        return;
      }
      done = true;
      clearTimeout(guard);
      if (client) {
        client.destroy();
      }
      closeServer(srv).then(() => resolve(lines.sort()));
    };
    const guard = setTimeout(() => {
      lines.push('HANG');
      finish();
    }, 5000);
    const srv = lib.createServer();
    srv.on('request', (req, res) => {
      lines.push(`request ${req.method}`);
      if (variant === 'body') {
        res.end(BODY);
        sentResponse = true;
      } else {
        res.end();
      }
    });
    srv.on('error', () => {});
    listen(srv).then((port) => {
      client = lib.connect(`http://127.0.0.1:${port}`);
      client.on('error', () => {});
      client.on('close', () => lines.push('cli-close'));
      const headers = variant === 'body'
        ? {
          ':method': 'POST', ':path': '/', ':scheme': 'http', ':authority': 'localhost',
          expect: '100-continue'
        }
        : {
          ':path': '/', ':scheme': 'http', ':authority': 'localhost',
          expect: '100-continue'
        };
      const req = client.request(headers);
      let gotContinue = false;
      let gotResponse = false;
      req.on('continue', () => {
        gotContinue = true;
        lines.push('continue 1');
      });
      req.on('information', (h) => lines.push(`information ${h[':status']}`));
      req.on('response', (h) => {
        gotResponse = true;
        lines.push(`response ${h[':status']} continue=${gotContinue} sent=${sentResponse}`);
        req.end();
      });
      req.on('error', () => {});
      req.setEncoding('utf8');
      let body = '';
      req.on('data', (chunk) => {
        body += chunk;
      });
      req.on('end', () => {
        lines.push(`end ${JSON.stringify(body)}` +
          ` continue=${gotContinue} response=${gotResponse}`);
        finish();
      });
    }).catch((err) => {
      lines.push(`listen-error ${err.code || err.message}`);
      finish();
    });
  });
}

test('upstream compat-expect-continue: a normal handler answers with a body', async () => {
  const native = await expectContinueArm(http2, 'body');
  const ours = await expectContinueArm(h2lean, 'body');
  assert.deepStrictEqual(native, EXPECTED.body);
  assert.deepStrictEqual(ours, native);
});

test('upstream compat-expect-continue: an empty end() still sends 100 and 200', async () => {
  const native = await expectContinueArm(http2, 'empty');
  const ours = await expectContinueArm(h2lean, 'empty');
  assert.deepStrictEqual(native, EXPECTED.empty);
  assert.deepStrictEqual(ours, native);
});

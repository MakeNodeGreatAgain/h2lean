// Port of node's `test/parallel/test-http2-compat-expect-continue-check.js` at nodejs/node
// SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a (CONTRIBUTING.md §1: the upstream file is a
// scenario source, node's measured value is the expectation).
//
// Upstream scenario: with no 'request' listener, a POST carrying expect: 100-continue
// reaches the server's 'checkContinue' handler. It writes 100 and a 200 with a body, then
// checks that a second writeContinue() returns false immediately and on a later turn after
// 'finish'. The client must see 'continue' before 'response', send the rest of the request
// only on 'response' and read the body.
//
// Adaptations: common.mustCall()/mustNotCall() counters become recorded lines, the absence
// of a 'request' event is asserted as an absent line, return values are recorded as strings,
// and the client's 100 is recorded under both 'continue' and 'information' so the port does
// not depend on which name a version uses. The arm is bounded by a watchdog and cleans up
// in one place.
//
// Node values pinned (read off the running v26.12.1 binary, scratch probe
// out/probe-compat-expect-continue-check.js, 3/3 runs): the handler sees POST with
// expect=100-continue; writeContinue() returns true then false, and false again after
// 'finish'; 'finish' reports headersSent=true; the client sees exactly one 'continue',
// no 'information' event, :status 200 with continue=true, and the body 'other stuff!\n'.
// h2lean matched every line in the same probe.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

const BODY = 'other stuff!\n';
const POST = {
  ':method': 'POST', ':path': '/', ':scheme': 'http', ':authority': 'localhost',
  expect: '100-continue'
};

const EXPECTED = [
  'checkContinue POST 100-continue',
  'cli-close',
  'continue 1',
  `end ${JSON.stringify(BODY)}`,
  'finish sent=true',
  'response 200 continue=true',
  'writeContinue-1 true',
  'writeContinue-2 false',
  'writeContinue-after-finish false'
];

function checkContinueArm(lib) {
  return new Promise((resolve) => {
    const lines = [];
    let client;
    let done = false;
    let settleTimer;
    const finish = () => {
      if (done) {
        return;
      }
      done = true;
      clearTimeout(guard);
      clearTimeout(settleTimer);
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
    srv.on('request', () => lines.push('request-event 1'));
    srv.on('checkContinue', (req, res) => {
      lines.push(`checkContinue ${req.method} ${req.headers.expect}`);
      lines.push(`writeContinue-1 ${res.writeContinue()}`);
      res.writeHead(200, {});
      res.end(BODY);
      lines.push(`writeContinue-2 ${res.writeContinue()}`);
      res.on('finish', () => {
        lines.push(`finish sent=${res.headersSent}`);
        process.nextTick(() => {
          lines.push(`writeContinue-after-finish ${res.writeContinue()}`);
          settleTimer = setTimeout(finish, 50);
        });
      });
    });
    srv.on('error', () => {});
    listen(srv).then((port) => {
      client = lib.connect(`http://127.0.0.1:${port}`);
      client.on('error', () => {});
      client.on('close', () => lines.push('cli-close'));
      const req = client.request(POST);
      let gotContinue = false;
      req.on('continue', () => {
        gotContinue = true;
        lines.push('continue 1');
      });
      req.on('information', (headers) => lines.push(`information ${headers[':status']}`));
      req.on('response', (headers) => {
        lines.push(`response ${headers[':status']} continue=${gotContinue}`);
        req.end();
      });
      req.on('error', () => {});
      req.setEncoding('utf8');
      let body = '';
      req.on('data', (chunk) => {
        body += chunk;
      });
      req.on('end', () => lines.push(`end ${JSON.stringify(body)}`));
    }).catch((err) => {
      lines.push(`listen-error ${err.code || err.message}`);
      finish();
    });
  });
}

test('upstream compat-expect-continue-check: a custom checkContinue handler', async () => {
  const native = await checkContinueArm(http2);
  const ours = await checkContinueArm(h2lean);
  assert.deepStrictEqual(native, EXPECTED);
  assert.deepStrictEqual(ours, native);
});

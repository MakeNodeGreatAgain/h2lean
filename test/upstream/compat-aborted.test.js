// Port of node's `test/parallel/test-http2-compat-aborted.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a (CONTRIBUTING.md §1: the upstream file is a
// scenario source, node's measured value is the expectation).
//
// Upstream scenario: a compat (req, res) handler checks that a fresh request reports
// aborted=false/complete=false, writes 'hello', and closes the server. The client destroys
// its session on the first data chunk. The request's 'aborted' listener then checks it fires
// on the same object with aborted=true/complete=true.
//
// Adaptations: common.mustCall() counters and the in-listener asserts become recorded lines;
// the request is given explicit pseudo-headers (h2lean's client.request() uses the same
// defaults as node); the server-side teardown is allowed a short turn to land before the
// transcript is taken, and the whole arm is bounded by a watchdog. Every transcript line is
// an application-visible fact (event name plus the two flags), never internal state.
//
// Node values pinned (read off the running v26.12.1 binary, scratch probe
// out/probe-compat-aborted.js): both flags start false; the 'aborted' event is emitted on
// the very request object handed to the handler with both flags true; 'end' and 'close'
// then report complete=true; the client sees the 'hello' chunk and both its request and its
// session close; the response reports 'finish' and 'close'. All of these were identical on
// h2lean in the same probe.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

const POST = {
  ':method': 'POST', ':path': '/', ':scheme': 'http', ':authority': 'localhost'
};

const EXPECTED = [
  'cli-close',
  'cli-req-close',
  'data hello',
  'handler aborted=false complete=false',
  'req-aborted thisIsReq=true aborted=true complete=true',
  'req-close aborted=true complete=true',
  'req-end aborted=true complete=true',
  'res-close',
  'res-finish'
];

function abortedArm(lib) {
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
    const srv = lib.createServer((req, res) => {
      lines.push(`handler aborted=${req.aborted} complete=${req.complete}`);
      req.on('aborted', function () {
        lines.push(`req-aborted thisIsReq=${this === req}` +
          ` aborted=${req.aborted} complete=${req.complete}`);
        // The client's close and the server's teardown are separate turns; give the rest of
        // the teardown one short turn before taking the transcript.
        settleTimer = setTimeout(finish, 100);
      });
      req.on('end', () => lines.push(`req-end aborted=${req.aborted} complete=${req.complete}`));
      req.on('close', () => lines.push(`req-close aborted=${req.aborted} complete=${req.complete}`));
      res.on('finish', () => lines.push('res-finish'));
      res.on('close', () => lines.push('res-close'));
      res.write('hello');
      srv.close();
    });
    srv.on('error', () => {});
    listen(srv).then((port) => {
      client = lib.connect(`http://127.0.0.1:${port}`);
      client.on('error', () => {});
      client.on('close', () => lines.push('cli-close'));
      client.on('connect', () => {
        const req = client.request(POST);
        req.on('data', (chunk) => {
          lines.push(`data ${chunk.toString()}`);
          client.destroy();
        });
        req.on('error', () => {});
        req.on('close', () => lines.push('cli-req-close'));
      });
    }).catch((err) => {
      lines.push(`listen-error ${err.code || err.message}`);
      finish();
    });
  });
}

test('upstream compat-aborted: the flags on an interrupted compat request', async () => {
  const native = await abortedArm(http2);
  const ours = await abortedArm(h2lean);
  assert.deepStrictEqual(native, EXPECTED);
  assert.deepStrictEqual(ours, native);
});

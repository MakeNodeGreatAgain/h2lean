// Port of node's `test/parallel/test-http2-compat-errors.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a (CONTRIBUTING.md §1: the upstream file is a
// scenario source, node's measured value is the expectation).
//
// Upstream scenario: a compat handler listens on the underlying stream, on req and on res
// for 'error' and 'aborted', writes 'hello', destroys the stream with a known Error and
// closes the server. The client destroys its session on the first chunk. Upstream asserts
// that the same Error reaches res.stream and req, that req reports 'aborted', and that res
// reports neither error nor aborted.
//
// Adaptations: common.mustCall()/mustNotCall() counters and the identity asserts become
// recorded lines (`same=true` means the listener got the exact object the handler made);
// an absent line is the assertion for a mustNotCall listener. The teardown is given one
// short turn before the transcript is taken, and the arm has a watchdog and a single
// cleanup path.
//
// Node values pinned (read off the running v26.12.1 binary in three probe runs):
// 'aborted' fires on req with complete=true; the known Error reaches res.stream with the
// same identity; res emits neither 'error' nor 'aborted'; req emits 'end' and exactly one
// 'close' but NO 'error'; the client sees 'hello' and both of its closes.
//
// The gap is closed: h2lean's stream 'error' handler is now blank, exactly like
// node's `onStreamError` (internal/http2/compat.js, read out of the running
// binary), and `onRequestClose` emits one 'close' with the queued EOF reaching
// the reader. Both arms are pinned to the node transcript below.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

const POST = {
  ':method': 'POST', ':path': '/', ':scheme': 'http', ':authority': 'localhost'
};

const COMMON = [
  'cli-close',
  'cli-req-close',
  'data hello',
  'handler',
  'req-aborted complete=true',
  'res-close',
  'res-stream-error Error kaboom same=true code=undefined'
];

// The exact node transcript, sorted; both arms must produce it.
const EXPECTED = [...COMMON, 'req-close', 'req-end'].sort();

function errorsArm(lib) {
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
    let expected = null;
    const srv = lib.createServer((req, res) => {
      lines.push('handler');
      res.stream.on('error', (err) => {
        lines.push(`res-stream-error ${err.name} ${err.message}` +
          ` same=${err === expected} code=${err.code}`);
      });
      req.on('error', (err) => {
        lines.push(`req-error ${err.name} ${err.message}` +
          ` same=${err === expected} code=${err.code}`);
      });
      req.on('aborted', () => lines.push(`req-aborted complete=${req.complete}`));
      req.on('end', () => lines.push('req-end'));
      req.on('close', () => lines.push('req-close'));
      res.on('error', () => lines.push('res-error'));
      res.on('aborted', () => lines.push('res-aborted'));
      res.on('close', () => lines.push('res-close'));
      res.write('hello');
      expected = new Error('kaboom');
      res.stream.destroy(expected);
      settleTimer = setTimeout(finish, 100);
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

test('upstream compat-errors: where a stream error surfaces on req and res', async () => {
  const native = await errorsArm(http2);
  const ours = await errorsArm(h2lean);
  assert.deepStrictEqual(native, EXPECTED);
  assert.deepStrictEqual(ours, EXPECTED);
});

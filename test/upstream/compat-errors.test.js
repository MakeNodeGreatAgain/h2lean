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
// Node values pinned (read off the running v26.12.1 binary, scratch probes
// out/probe-compat-errors.js and out/probe-compat-errors-order.js, 3/3 runs each):
// 'aborted' fires on req with complete=true; the known Error reaches res.stream with the
// same identity; res emits neither 'error' nor 'aborted'; req emits 'end' and exactly one
// 'close' but NO 'error'; the client sees 'hello' and both of its closes.
//
// KNOWN DIVERGENCE (three effects of one mechanism): h2lean also delivers the Error to
// req ('req-error' line), emits req 'close' twice and never emits req 'end'. node's
// internal/http2/compat.js `onStreamError` is deliberately empty ("errors in compatibility
// mode are not forwarded to the request and response objects", read out of the running
// binary) and `onStreamCloseRequest` pushes the EOF, resumes an unread request and emits
// one 'close'. h2lean subscribes `onRequestError` directly on the stream, which calls
// req.destroy(error) (lib/server/compat.js:290-295, :433): the destroy forwards the error
// and emits a 'close', prevents the queued EOF from reaching the application, and the
// stream's later 'close' emits a second one through onRequestClose (:315-338, :378).
// Reported for DIVERGENCES.md; the test pins both sides rather than loosening the compare.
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

// KNOWN DIVERGENCE: the three effects listed in the header comment. Every other line is
// shared with COMMON; the two sorted line sets below are the exact measured transcripts.
const NODE = [...COMMON, 'req-close', 'req-end'].sort();
const H2LEAN = [
  ...COMMON, 'req-close', 'req-close',
  'req-error Error kaboom same=true code=undefined'
].sort();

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
  assert.deepStrictEqual(native, NODE);
  assert.deepStrictEqual(ours, H2LEAN);
});

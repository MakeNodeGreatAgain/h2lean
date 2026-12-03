// Port of node's `test/parallel/test-http2-compat-client-upload-reject.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a (CONTRIBUTING.md §1: the upstream file is a
// scenario source, node's measured value is the expectation).
//
// Upstream scenario: a compat server answers 400 on the next turn without reading the
// upload; the client pipes a large file into the request, resumes the response and ends
// only when both sessions have closed. The facts are that the whole upload can be sent
// against a refusal, the client still sees :status 400 and 'end', and both sides close.
//
// Adaptations: the missing person-large.jpg fixture is replaced by 32 generated 16 KiB
// chunks piped through a Readable -- the same streamed-upload shape, without a binary in
// this repository. common.mustCall() counters become recorded lines, the response headers
// are reduced to :status, and the arm is bounded by a watchdog with teardown in one place.
//
// Node values pinned (read off the running v26.12.1 binary, scratch probes
// out/probe-compat-upload-reject.js and out/probe-compat-upload-reject-pipe.js): the server
// handler is called once with POST /upload, the client receives :status 400 and 'end', and
// the client session and the server both close; no stream or session 'error' is emitted at
// any upload size measured (64 KiB, 256 KiB, 1 MiB and the piped 512 KiB shape). h2lean
// matched every line in the same probes.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const { Readable } = require('node:stream');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

const POST = {
  ':method': 'POST', ':path': '/upload', ':scheme': 'http', ':authority': 'localhost'
};
const CHUNKS = Array.from({ length: 32 }, () => Buffer.alloc(16 * 1024, 0x61));

const EXPECTED = [
  'cli-close',
  'end response=400',
  'handler POST /upload',
  'response 400',
  'srv-close'
];

function uploadRejectArm(lib) {
  return new Promise((resolve) => {
    const lines = [];
    let client;
    let done = false;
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
    const srv = lib.createServer((req, res) => {
      lines.push(`handler ${req.method} ${req.url}`);
      req.on('error', (err) => lines.push(`req-error ${err.code || err.message}`));
      req.on('aborted', () => lines.push('req-aborted'));
      setImmediate(() => {
        res.writeHead(400);
        res.end();
      });
    });
    srv.on('error', (err) => lines.push(`srv-error ${err.code || err.message}`));
    srv.on('close', () => lines.push('srv-close'));
    listen(srv).then((port) => {
      client = lib.connect(`http://127.0.0.1:${port}`);
      client.on('error', (err) => lines.push(`cli-error ${err.code || err.message}`));
      client.on('close', () => lines.push('cli-close'));
      const req = client.request(POST);
      let status = null;
      req.on('response', (headers) => {
        status = headers[':status'];
        lines.push(`response ${status}`);
      });
      req.on('error', (err) => lines.push(`cli-req-error ${err.code || err.message}`));
      req.resume();
      req.on('end', () => {
        lines.push(`end response=${status}`);
        finish();
      });
      Readable.from(CHUNKS).pipe(req);
    }).catch((err) => {
      lines.push(`listen-error ${err.code || err.message}`);
      finish();
    });
  });
}

test('upstream compat-client-upload-reject: a large upload against a 400', async () => {
  const native = await uploadRejectArm(http2);
  const ours = await uploadRejectArm(h2lean);
  assert.deepStrictEqual(native, EXPECTED);
  assert.deepStrictEqual(ours, native);
});

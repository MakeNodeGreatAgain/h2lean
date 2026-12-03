// Port of node's `test/parallel/test-http2-compat-serverresponse-close-head.js` at
// nodejs/node SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a (CONTRIBUTING.md §1: the
// upstream file is a scenario source, node's measured value is the expectation).
//
// Upstream scenario, three HEAD blocks: (a) the client cancels the stream before the
// server answers, so the response must report 'close' and not 'finish', and ending the
// already-closed response must still call back; (b) the connection is lost before the
// answer, with the same close-without-finish rule; (c) a headers-only response whose stream
// closes before `res.end()` must not report 'finish'/'close' until `res.end()` has run.
//
// Adaptations: `common.mustCall`/`mustNotCall` become recorded transcript lines (including
// `writableEnded` at each event and the `end()` callback outcome); `common.hasCrypto` is
// irrelevant for these h2c scenarios; each arm waits a fixed bounded window instead of
// leaning on an event that may never fire, and destroys its client and server in a finally
// block. No generated `date` header is part of these transcripts.
//
// Node values pinned off the running v26.12.1 binary (scratch probe with the same three
// handlers and client scripts on both stacks): in (a) and (b) the node response emits
// neither 'finish' nor 'close' at all, and `end()` is therefore never called; in (c) both
// events fire with the flag 'ended = true' and the end callback reports 'ok'. h2lean now
// gates its compat finish/close on the same headRequest flags, so both arms are pinned
// to these transcripts.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, connect, closeServer } = require('../diff-harness');

// (a) client cancel, (b) client lost, (c) headers-only response.
async function closeHeadArm(lib, which) {
  const lines = [];
  const push = (line) => lines.push(line);
  let client;
  let held;
  const srv = lib.createServer((req, res) => {
    res.on('finish', () => push(`res-finish:${res.writableEnded}`));
    res.on('error', (err) => push(`res-error:${err.code}`));
    res.on('close', () => {
      push(`res-close:${res.writableEnded}`);
      res.end((err) => push(`end-callback:${err ? err.code : 'ok'}`));
    });
    req.on('error', (err) => push(`req-error:${err.code}`));
    if (which === 'cancel') {
      held.close(http2.constants.NGHTTP2_CANCEL);
    } else if (which === 'lost') {
      client.destroy();
    } else {
      let ended = false;
      res.on('finish', () => push(`finish-ended:${ended}`));
      res.on('close', () => push(`close-ended:${ended}`));
      req.stream.on('close', () => {
        push('stream-close');
        setImmediate(() => {
          ended = true;
          res.end();
        });
      });
      res.writeHead(200);
    }
  });
  srv.on('error', () => {});
  let timer;
  const guard = new Promise((_, reject) => {
    timer = setTimeout(() => reject(new Error(`timeout: close-head ${which}`)), 6000);
  });
  try {
    const port = await listen(srv);
    client = connect(port);
    if (which === 'lost') {
      const req = client.request({ ':method': 'HEAD' });
      req.on('error', () => {});
      req.on('close', () => push('cli-close'));
    } else {
      held = client.request({ ':method': 'HEAD' });
      held.on('error', () => {});
      if (which === 'cancel') {
        held.on('close', () => {
          push('cli-close');
          client.close();
        });
      } else {
        held.on('response', (headers) => push(`cli-status:${headers[':status']}`));
        held.resume();
        held.on('close', () => {
          push('cli-close');
          client.close();
        });
      }
    }
    await Promise.race([new Promise((resolve) => setTimeout(resolve, 200)), guard]);
    return lines.sort();
  } finally {
    clearTimeout(timer);
    if (client) {
      client.destroy();
    }
    await closeServer(srv);
  }
}

const EARLY = ['cli-close'];
const HEADERS = [
  'cli-close', 'cli-status:200', 'close-ended:true', 'end-callback:ok',
  'finish-ended:true', 'res-close:true', 'res-finish:true', 'stream-close'
];
test('upstream close-head: client cancels before the response is sent', async () => {
  const native = await closeHeadArm(http2, 'cancel');
  const ours = await closeHeadArm(h2lean, 'cancel');
  assert.deepStrictEqual(native, EARLY);
  assert.deepStrictEqual(ours, EARLY);
});

test('upstream close-head: connection lost before the response is sent', async () => {
  const native = await closeHeadArm(http2, 'lost');
  const ours = await closeHeadArm(h2lean, 'lost');
  assert.deepStrictEqual(native, EARLY);
  assert.deepStrictEqual(ours, EARLY);
});

test('upstream close-head: headers-only response ends after the stream closes', async () => {
  const native = await closeHeadArm(http2, 'headers');
  const ours = await closeHeadArm(h2lean, 'headers');
  assert.deepStrictEqual(native, HEADERS);
  assert.deepStrictEqual(ours, HEADERS);
});

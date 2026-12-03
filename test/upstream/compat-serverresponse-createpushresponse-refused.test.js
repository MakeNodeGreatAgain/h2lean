// Port of node's `test/parallel/test-http2-compat-serverresponse-createpushresponse-refused.js`
// at nodejs/node SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a (CONTRIBUTING.md §1: the
// upstream file is a scenario source, node's measured value is the expectation).
//
// Upstream scenario: a compat server creates a push with `createPushResponse()` and ends it
// with a body; the client opens with `initialWindowSize: 0`, resets the promised stream
// with NGHTTP2_REFUSED_STREAM, then reopens the window so the main response can finish.
// The check is that the server never crashes on an unhandled pushed-stream 'error', and that
// the main request still closes with NGHTTP2_NO_ERROR.
//
// Adaptations: `common.mustCall`/`mustSucceed`/`expectsError` become recorded events, error
// codes and bodies; the client is the node client for both arms so only the server differs;
// every arm is bounded by a watchdog and destroys its client, sessions and server in a
// finally block. No generated `date` header is part of this transcript.
//
// Node values pinned off the running v26.12.1 binary (scratch probe with the same handler
// and client script on both stacks): the push callback succeeds, `end()` does not throw,
// the pushed compat response finishes and closes, the pushed raw stream reports
// ERR_HTTP2_STREAM_ERROR and closes, the client sees the same error code on the refused
// stream, the main body is 'hello', and the main request closes with rstCode 0.
//
// Two measured facts decide how this port is written. First, on v26.12.1 a refused push
// emits ERR_HTTP2_STREAM_ERROR on the *raw* pushed stream; without an error listener there,
// both node and h2lean abort the process with an unhandled 'error'. The sink is therefore
// part of the scenario and the emitted error is recorded, rather than relying on a bare
// handler surviving. Second, the reset here arrives after the callback has answered the
// push, so this file does not exercise the standing refused-push divergence of
// DIVERGENCES.md entry 12 (node throwing ERR_HTTP2_INVALID_STREAM from respond() when the
// refusal is known first); no implementation change is implied by either fact.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

function withTimeout(promise, label) {
  let timer;
  const guard = new Promise((_, reject) => {
    timer = setTimeout(() => reject(new Error(`timeout: ${label}`)), 6000);
  });
  return Promise.race([promise, guard]).finally(() => clearTimeout(timer));
}

async function refusedPushArm(lib) {
  const lines = [];
  const push = (line) => lines.push(line);
  let finish;
  const done = new Promise((resolve) => {
    finish = resolve;
  });
  const srv = lib.createServer((req, res) => {
    push('handler');
    res.createPushResponse({ ':path': '/style.css' }, (err, pushRes) => {
      push(`push-callback:${err ? `${err.name}/${err.code}` : 'ok'}`);
      if (!pushRes) {
        finish();
        return;
      }
      // node's compat response does not attach an error listener to the pushed stream,
      // so the sink here is what keeps the server alive after the peer's reset.
      pushRes.stream.on('error', (e) => push(`push-stream-error:${e.code}`));
      pushRes.stream.on('close', () => push('push-stream-close'));
      pushRes.on('error', (e) => push(`push-error:${e.code}`));
      pushRes.on('close', () => push('push-close'));
      pushRes.on('finish', () => push('push-finish'));
      pushRes.setHeader('content-type', 'text/css');
      let threw = 'none';
      try {
        pushRes.end('body { color: red }');
      } catch (e) {
        threw = `${e.name}/${e.code}`;
      }
      push(`push-end-threw:${threw}`);
    });
    res.on('close', () => push('res-close'));
    res.on('error', (e) => push(`res-error:${e.code}`));
    req.on('error', (e) => push(`req-error:${e.code}`));
    res.end('hello');
  });
  srv.on('error', () => {});
  srv.on('session', (session) => session.on('error', () => {}));
  let client;
  try {
    const port = await listen(srv);
    client = http2.connect(`http://127.0.0.1:${port}`, {
      settings: { initialWindowSize: 0 }
    });
    client.on('error', () => {});
    client.on('stream', (pushed, headers) => {
      push(`cli-stream:${headers[':path']}`);
      pushed.on('error', (e) => push(`cli-push-error:${e.code}`));
      pushed.on('close', () => push('cli-push-close'));
      pushed.resume();
      pushed.close(http2.constants.NGHTTP2_REFUSED_STREAM);
      client.settings({ initialWindowSize: 65535 });
    });
    const req = client.request({ ':path': '/' });
    let body = '';
    req.on('error', () => {});
    req.resume();
    req.setEncoding('latin1');
    req.on('data', (chunk) => {
      body += chunk;
    });
    req.on('close', () => {
      push(`req-close:rst=${req.rstCode}`);
      push(`body:${body}`);
      setTimeout(finish, 200);
    });
    await withTimeout(done, 'refused compat push');
    await new Promise((resolve) => setTimeout(resolve, 80));
    return lines.sort();
  } finally {
    if (client) {
      client.destroy();
    }
    await closeServer(srv);
  }
}

const NODE = [
  'body:hello', 'cli-push-close', 'cli-push-error:ERR_HTTP2_STREAM_ERROR',
  'cli-stream:/style.css', 'handler', 'push-callback:ok', 'push-close',
  'push-end-threw:none', 'push-finish', 'push-stream-close',
  'push-stream-error:ERR_HTTP2_STREAM_ERROR', 'req-close:rst=0', 'res-close'
];

test('upstream compat createPushResponse: a refused push does not disturb the main response', async () => {
  const native = await refusedPushArm(http2);
  const ours = await refusedPushArm(h2lean);
  assert.deepStrictEqual(native, NODE);
  assert.deepStrictEqual(ours, native);
});

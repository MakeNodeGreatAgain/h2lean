// Port of node's `test/parallel/test-http2-compat-serverresponse-createpushresponse.js`
// at nodejs/node SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a (CONTRIBUTING.md §1: the
// upstream file is a scenario source, node's measured value is the expectation).
//
// Upstream scenario: a compat server writes a main response, checks that `createPushResponse()`
// rejects a missing callback and rejects a call made after the main stream closed, then pushes a
// second response. The client verifies the promised stream's pseudo-headers, the push event, the
// pushed body and the main body.
//
// Adaptations: `common.mustCall`/`mustSucceed`/`assert.throws` become recorded lines; the dynamic
// port is not part of the transcript (authority is compared to the bound address); the generated
// `date` header is reduced to a presence flag; every arm is bounded by a watchdog and destroys
// its client and server in a finally block.
//
// Node values pinned off the running v26.12.1 binary (scratch probe with the same handler and
// client script on both stacks): both bodies arrive intact, the pushed stream reports its
// pseudo-headers and a 200 push event with a date, the main stream id is odd and the pushed one
// even, a missing callback throws TypeError/ERR_INVALID_ARG_TYPE, and a push created after the
// main stream closed fails with ERR_HTTP2_INVALID_STREAM.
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

const PUSH_BODY = 'This is a server-initiated response';
const MAIN_BODY = 'This is a client-initiated response';

async function pushArm(lib) {
  const lines = [];
  const push = (line) => lines.push(line);
  let finish;
  const done = new Promise((resolve) => {
    finish = resolve;
  });
  let remaining = 2;
  const maybeFinish = () => {
    if (--remaining === 0) {
      finish();
    }
  };
  const srv = lib.createServer((req, res) => {
    push('handler');
    push(`main-stream-id-odd:${res.stream.id % 2 === 1}`);
    res.write(MAIN_BODY);
    let invalid = 'none';
    try {
      res.createPushResponse({ ':path': '/pushed', ':method': 'GET' }, undefined);
    } catch (e) {
      invalid = `${e.name}/${e.code}`;
    }
    push(`push-invalid-callback:${invalid}`);

    res.stream.on('error', (e) => push(`main-stream-error:${e.code}`));
    req.on('error', (e) => push(`req-error:${e.code}`));
    res.on('error', (e) => push(`res-error:${e.code}`));

    res.stream.on('close', () => {
      res.createPushResponse({ ':path': '/pushed', ':method': 'GET' }, (err, pushRes) => {
        push(`push-after-close:${err ? err.code : `ok:${!!pushRes}`}`);
        if (pushRes) {
          pushRes.stream.on('error', () => {});
        }
      });
    });

    res.createPushResponse({ ':path': '/pushed', ':method': 'GET' }, (err, pushRes) => {
      if (err || !pushRes) {
        push(`push-callback:${err ? err.code : 'no-response'}`);
        return;
      }
      push('push-callback:ok');
      push(`push-stream-id-even:${pushRes.stream.id % 2 === 0}`);
      pushRes.on('error', (e) => push(`push-res-error:${e.code}`));
      pushRes.stream.on('error', (e) => push(`push-stream-error:${e.code}`));
      pushRes.end(PUSH_BODY);
      res.end();
    });
  });
  srv.on('error', () => {});
  srv.on('session', (session) => session.on('error', () => {}));
  let client;
  try {
    const port = await listen(srv);
    client = connect(port);
    client.on('stream', (pushed, headers) => {
      push(`cli-stream:${headers[':path']}:${headers[':method']}:${headers[':scheme']}:${headers[':authority'] === `127.0.0.1:${port}`}`);
      pushed.on('push', (h) => push(`cli-push-event:${h[':status']}:${!!h.date}`));
      pushed.setEncoding('latin1');
      let body = '';
      pushed.on('data', (chunk) => {
        body += chunk;
      });
      pushed.on('error', (e) => push(`cli-push-error:${e.code}`));
      pushed.on('close', () => push('cli-push-close'));
      pushed.on('end', () => {
        push(`cli-push-body:${body}`);
        maybeFinish();
      });
    });
    const req = client.request({ ':path': '/', ':method': 'GET' });
    req.on('error', () => {});
    req.on('response', (h) => push(`cli-response:${h[':status']}:${!!h.date}`));
    req.setEncoding('latin1');
    let body = '';
    req.on('data', (chunk) => {
      body += chunk;
    });
    req.on('close', () => push('cli-close'));
    req.on('end', () => {
      push(`cli-body:${body}`);
      maybeFinish();
    });
    req.end();
    await withTimeout(done, 'compat createPushResponse');
    await new Promise((resolve) => setTimeout(resolve, 100));
    return lines.sort();
  } finally {
    if (client) {
      client.destroy();
    }
    await closeServer(srv);
  }
}

const NODE = [
  'cli-body:This is a client-initiated response', 'cli-close',
  'cli-push-body:This is a server-initiated response', 'cli-push-close',
  'cli-push-event:200:true', 'cli-response:200:true',
  'cli-stream:/pushed:GET:http:true', 'handler', 'main-stream-id-odd:true',
  'push-after-close:ERR_HTTP2_INVALID_STREAM', 'push-callback:ok',
  'push-invalid-callback:TypeError/ERR_INVALID_ARG_TYPE', 'push-stream-id-even:true'
];

test('upstream compat createPushResponse: push headers, bodies and late push rejection', async () => {
  const native = await pushArm(http2);
  const ours = await pushArm(h2lean);
  assert.deepStrictEqual(native, NODE);
  assert.deepStrictEqual(ours, native);
});

// Client-side 'slow writer + idle timeout': a POST whose request body is trickled
// in over more than twice the client's idle timeout. Measured live against
// node v26.15.0 (internal/http2/core.js:2390 stream write -> kUpdateTimer, and
// callTimeout at 2702, which also refreshes when a write is in progress): while
// writes keep arriving the timeout is held off; once the stream goes quiet the
// session emits 'timeout' once and stays alive. h2lean's client arms a one-shot
// native timer in setTimeout() (lib/Http2Session.js:1870,
// lib/client/Http2ClientSession.js:2985) with no refresh on write activity, so
// it fires in the middle of the slow upload -- a KNOWN DIVERGENCE pinned below.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const { once } = require('node:events');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

const TIMEOUT = 200;
const STEP = 60;
const WRITES = 8; // 480 ms of continuous activity, > 2x TIMEOUT
const DEADLINE = 2000;

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

function waitUntil(fn, what) {
  return new Promise((resolve, reject) => {
    const started = Date.now();
    const tick = () => {
      if (fn()) {
        resolve();
        return;
      }
      if (Date.now() - started > DEADLINE) {
        reject(new Error(`deadline waiting for ${what}`));
        return;
      }
      setTimeout(tick, 5);
    };
    tick();
  });
}

async function slowWriter(clientImpl, t) {
  const srv = http2.createServer((req, res) => {
    req.resume();
    req.on('end', () => res.end('ok'));
  });
  const port = await listen(srv);
  const client = clientImpl.connect(`http://127.0.0.1:${port}`);
  client.on('error', () => {});
  t.after(async () => {
    client.destroy();
    for (const s of [...(srv.sessions || [])]) {
      s.destroy();
    }
    await closeServer(srv);
  });

  const timeline = [];
  let writesSoFar = 0;
  let cbCount = 0;
  client.setTimeout(TIMEOUT, () => {
    cbCount++;
  });
  client.on('timeout', () => {
    timeline.push({ event: 'timeout', writesSoFar });
  });
  const req = client.request({ ':method': 'POST', ':path': '/slow' });
  req.on('error', () => {});
  req.setEncoding('latin1');
  let body = '';
  req.on('data', (d) => {
    body += d;
  });
  for (let i = 0; i < WRITES; i++) {
    req.write('x'.repeat(1024));
    writesSoFar++;
    timeline.push({ event: 'write', index: i });
    await sleep(STEP);
  }
  req.end();
  await Promise.race([
    once(req, 'end'),
    sleep(DEADLINE).then(() => {
      throw new Error('response never ended');
    })
  ]);
  timeline.push({ event: 'end' });
  return {
    timeline,
    body,
    timeout: client.timeout,
    get cbCount() {
      return cbCount;
    },
    get destroyed() {
      return client.destroyed;
    }
  };
}

test('node client: slow writes hold off the idle timeout, silence fires it once', async (t) => {
  const r = await slowWriter(http2, t);
  // node's timeout is armed from the last activity, so it lands after 'end'.
  await waitUntil(() => r.timeline.some((e) => e.event === 'timeout'),
    'node timeout after silence');
  const timeouts = r.timeline.filter((e) => e.event === 'timeout');
  // Measured on node v26.15.0: no timeout during the 480 ms upload, one timeout
  // after the last write, callback once, session still alive (callTimeout only emits).
  assert.strictEqual(timeouts.length, 1,
    `one timeout after silence: ${JSON.stringify(r.timeline)}`);
  assert.strictEqual(timeouts[0].writesSoFar, WRITES,
    `timeout did not fire mid-write: ${JSON.stringify(r.timeline)}`);
  assert.strictEqual(r.cbCount, 1, 'the setTimeout callback ran once');
  assert.strictEqual(r.body, 'ok', 'response completed');
  assert.strictEqual(r.timeout, TIMEOUT, 'timeout property unchanged');
  assert.strictEqual(r.destroyed, false, 'timeout does not destroy the session');
});

test('KNOWN DIVERGENCE: h2lean client idle timer fires during slow writes', async (t) => {
  const r = await slowWriter(h2lean, t);
  const timeouts = r.timeline.filter((e) => e.event === 'timeout');
  assert.ok(timeouts.length >= 1, `a timeout fired: ${JSON.stringify(r.timeline)}`);
  assert.ok(timeouts[0].writesSoFar < WRITES,
    `h2lean fired before the slow upload finished: ${JSON.stringify(r.timeline)}`);
  assert.strictEqual(r.cbCount, timeouts.length, 'callback matched timeout events');
  assert.strictEqual(r.body, 'ok', 'the request still completed');
  assert.strictEqual(r.destroyed, false, 'timeout does not destroy the session');
});

// Port of node's `test/parallel/test-http2-compat-serverrequest-pause.js` at
// nodejs/node SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: the compat handler pauses the request, attaches a utf8 'data'
// listener, checks after 100 ms that no chunk has arrived, resumes, checks the full
// body at 'end', answers, and calls pause()/resume() again after 'finish' to prove they
// do not throw once the underlying stream is gone.
//
// Adaptations: common.mustCall / common.platformTimeout(100) become a recorded fact
// object with a fixed 100 ms delay (the assertion is on the data seen before resume,
// not on wall-clock accuracy); the client is the shared harness's node:http2 client for
// both arms; each arm owns its client and server, is bounded by a 5 s guard that
// resolves HANG instead of hanging the file, and tears down in its own try/finally on
// every path.
//
// Node values pinned (live v26.12.1): beforeResume is '', atEnd is the 24-byte body,
// req.complete is true at 'end', both post-finish pause()/resume() calls do not throw,
// and the client sees 200 with body 'ok'. h2lean records the same local facts. The
// documented difference in DIVERGENCES.md (h2lean releases credit as the buffered
// body is consumed, so req.pause() does not slow the peer down) is not visible in this
// scenario: measured with a 512 KB body, both arms had readableLength 0 and the client's
// 'finish' false at the 100 ms mark, and both had it true at request 'end'. No line is
// gated here; the standing note belongs to the decision record, not to this transcript.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const { listen, connect, closeServer, request, nodeHttp2 } = require('../diff-harness');
const h2lean = require('../../index');

const BODY = 'Request Body from Client';
const HEADERS = {
  ':path': '/foobar',
  ':method': 'POST',
  ':scheme': 'http',
  ':authority': 'localhost'
};

const NODE_FACTS = {
  beforeResume: '',
  atEnd: BODY,
  complete: true,
  afterFinish: ['pause:no-throw', 'resume:no-throw'],
  status: 200,
  body: 'ok'
};

// The guard stays ref'd: a race that loses still leaves its work in flight, and the
// arm's finally must be reached rather than the file waiting out the runner's deadline.
function bounded(promise) {
  let timer;
  const guard = new Promise((resolve) => {
    timer = setTimeout(() => resolve({ HANG: true }), 5000);
  });
  return Promise.race([promise, guard]).finally(() => clearTimeout(timer));
}

async function pauseArm(lib) {
  const log = [];
  const srv = lib.createServer((req, res) => {
    const facts = { data: '' };
    req.pause();
    req.setEncoding('utf8');
    req.on('data', (chunk) => (facts.data += chunk));
    setTimeout(() => {
      facts.beforeResume = facts.data;
      req.resume();
    }, 100);
    req.on('end', () => {
      facts.atEnd = facts.data;
      facts.complete = req.complete;
      res.end('ok');
    });
    res.on('finish', () => {
      facts.afterFinish = [];
      for (const fn of ['pause', 'resume']) {
        try {
          req[fn]();
          facts.afterFinish.push(`${fn}:no-throw`);
        } catch (e) {
          facts.afterFinish.push(`${fn}:${e.code}/${e.name}`);
        }
      }
      log.push({
        beforeResume: facts.beforeResume,
        atEnd: facts.atEnd,
        complete: facts.complete,
        afterFinish: facts.afterFinish
      });
    });
  });
  srv.on('error', () => {});
  let client;
  try {
    const port = await listen(srv);
    client = connect(port);
    const out = await bounded(request(client, HEADERS, BODY));
    return {
      log,
      result: { status: out.headers[':status'], body: out.body }
    };
  } finally {
    if (client) {
      client.destroy();
    }
    await closeServer(srv);
  }
}

function transcript(run) {
  return { ...run.log[0], status: run.result.status, body: run.result.body };
}

test('upstream compat-serverrequest: pause holds data and resume delivers it', async () => {
  const native = await pauseArm(nodeHttp2);
  const ours = await pauseArm(h2lean);
  assert.deepStrictEqual(transcript(native), NODE_FACTS);
  assert.deepStrictEqual(transcript(ours), NODE_FACTS);
});

// Port of node's `test/parallel/test-http2-max-concurrent-streams.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: an h2 server advertises SETTINGS_MAX_CONCURRENT_STREAMS=1 and
// handles one stream. The first client request completes; a second request opened
// while the first is still live is refused by the peer with RST_STREAM(REFUSED_STREAM),
// so the client sees ERR_HTTP2_STREAM_ERROR with no response and no body. The test
// also pins that the server advertises the configured value in remote SETTINGS and
// that its 'stream' handler is called exactly once.
//
// Adaptations: common.mustCall/mustNotCall/expectsError become recorded facts;
// Countdown becomes a bounded wait on the two 'close' events and remoteSettings;
// `localhost` becomes a loopback port from the harness. All four client/server
// pairs now agree: h2lean's client holds a request's body pump until after every
// HEADERS framed in the same turn, which is node's order on the wire, so the
// second stream is over the limit when its HEADERS arrives. The second request
// is deliberately never ended, as upstream leaves it; ending it changes which
// event the client emits on the refusal.
//
// Node values pinned (read off the running v26.12.1 binary): remoteSettings
// maxConcurrentStreams 1, one server 'stream' call, first request status 200 body
// 'hello world' ended/closed without abort or error, second request aborted true,
// no status or body, no end, closed true, error code ERR_HTTP2_STREAM_ERROR, message
// 'Stream closed with error code NGHTTP2_REFUSED_STREAM' and rstCode 7. SECURITY.md
// records the same REFUSED_STREAM refusal for a stream over the concurrency limit.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

const MAX_CONCURRENT_STREAMS = 1;

function withTimeout(promise, ms, label) {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error(`timeout: ${label}`)), ms);
    timer.unref();
    promise.then(resolve, reject);
  });
}

async function arm(serverLib, clientLib) {
  const facts = {
    remoteMaxConcurrentStreams: null, serverStreams: 0, requests: []
  };
  const server = serverLib.createServer({
    settings: { maxConcurrentStreams: MAX_CONCURRENT_STREAMS }
  });
  server.on('stream', (stream) => {
    facts.serverStreams++;
    stream.respond();
    stream.end('hello world');
    stream.on('error', () => {});
  });
  server.on('error', () => {});
  const port = await listen(server);
  const client = clientLib.connect(`http://127.0.0.1:${port}`);
  client.on('error', () => {});

  let markSettings;
  const settingsSeen = new Promise((resolve) => {
    markSettings = resolve;
  });
  client.on('remoteSettings', (settings) => {
    facts.remoteMaxConcurrentStreams = settings.maxConcurrentStreams;
    markSettings();
  });

  function track(req, label) {
    const entry = {
      label, aborted: false, status: null, body: '', ended: false, closed: false,
      errorCode: null, errorMessage: null, rstCode: null
    };
    facts.requests.push(entry);
    req.on('aborted', () => {
      entry.aborted = true;
    });
    req.on('response', (headers) => {
      entry.status = headers[':status'];
    });
    req.setEncoding('latin1');
    req.on('data', (chunk) => {
      entry.body += chunk;
    });
    req.on('end', () => {
      entry.ended = true;
    });
    req.on('close', () => {
      entry.closed = true;
    });
    req.on('error', (err) => {
      entry.errorCode = err.code;
      entry.errorMessage = err.message;
      entry.rstCode = req.rstCode;
    });
    req.resume();
    return entry;
  }

  const first = client.request({ ':method': 'POST' });
  track(first, 'first');
  first.end();
  const second = client.request({ ':method': 'POST' });
  track(second, 'second');

  try {
    await withTimeout(Promise.all([
      settingsSeen,
      new Promise((resolve) => first.once('close', resolve)),
      new Promise((resolve) => second.once('close', resolve))
    ]), 6000, 'max-concurrent-streams');
  } finally {
    client.destroy();
    await closeServer(server);
  }
  return facts;
}

test('upstream max concurrent streams: a second live stream is refused with REFUSED_STREAM', async () => {
  const nodeFacts = await arm(http2, http2);
  for (const [serverLib, clientLib] of [
    [h2lean, http2], [http2, h2lean], [h2lean, h2lean]
  ]) {
    assert.deepStrictEqual(await arm(serverLib, clientLib), nodeFacts,
      `client=${clientLib === h2lean ? 'h2lean' : 'node'} server=${serverLib === h2lean ? 'h2lean' : 'node'}`);
  }
  assert.strictEqual(nodeFacts.remoteMaxConcurrentStreams, 1,
    'the advertised value was read off the running node binary');
  assert.strictEqual(nodeFacts.serverStreams, 1);
  assert.deepStrictEqual(nodeFacts.requests, [
    {
      label: 'first', aborted: false, status: 200, body: 'hello world',
      ended: true, closed: true, errorCode: null, errorMessage: null, rstCode: null
    },
    {
      label: 'second', aborted: true, status: null, body: '', ended: false,
      closed: true, errorCode: 'ERR_HTTP2_STREAM_ERROR',
      errorMessage: 'Stream closed with error code NGHTTP2_REFUSED_STREAM', rstCode: 7
    }
  ], 'the refusal facts were read off the running node binary');
});

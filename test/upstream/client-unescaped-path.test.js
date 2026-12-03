// Port of node's `test/parallel/test-http2-client-unescaped-path.js` at nodejs/node SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: 33 requests whose :path contains each octet 0..32 are submitted
// over one client session. nghttp2 refuses the bad header value on each stream, so no
// stream reaches the server and every request closes with an error.
//
// Adaptations: Countdown and mustCall/expectsError become a close counter and a map of
// recorded error strings; the server's mustNotCall becomes a recorded stream count.
// setMaxListeners replaces upstream's 33. The client, server sessions and server are
// destroyed in finally, and a deadline records HANG instead of stalling the runner.
//
// Node values pinned (read off the running v26.12.1 binary over three rounds): 0 server
// streams, 33 closes and 33 copies of
// 'ERR_HTTP2_STREAM_ERROR/Error/Stream closed with error code NGHTTP2_PROTOCOL_ERROR',
// no client errors and no synchronous throws from request().
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const nodeHttp2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

const COUNT = 32;
const PROTOCOL_ERROR =
  'ERR_HTTP2_STREAM_ERROR/Error/Stream closed with error code NGHTTP2_PROTOCOL_ERROR';

function run(lib, setup) {
  const facts = {};
  const srv = lib.createServer();
  let client;
  let done;
  const finished = new Promise((resolve) => {
    done = () => resolve(facts);
  });
  const timer = setTimeout(() => {
    facts.hang = true;
    done();
  }, 6000);
  const settle = () => {
    clearTimeout(timer);
    setTimeout(done, 100);
  };
  srv.on('error', () => {});
  return listen(srv).then((port) => {
    setup({
      lib,
      srv,
      port,
      facts,
      settle,
      setClient: (c) => {
        client = c;
      }
    });
    return finished;
  }).finally(async () => {
    clearTimeout(timer);
    if (client) {
      client.destroy();
    }
    for (const session of srv.sessions || []) {
      session.destroy();
    }
    await closeServer(srv);
  }).then(() => facts);
}

function unescapedPath(lib) {
  return run(lib, ({ lib: impl, srv, port, facts, settle, setClient }) => {
    facts.serverStreams = 0;
    facts.closes = 0;
    facts.errors = {};
    facts.clientErrors = [];
    srv.on('stream', () => {
      facts.serverStreams++;
    });
    const client = impl.connect(`http://127.0.0.1:${port}`);
    setClient(client);
    client.setMaxListeners(COUNT + 1);
    client.on('error', (e) => facts.clientErrors.push(`${e.code}/${e.name}`));
    for (let i = 0; i <= COUNT; i++) {
      const req = client.request({ ':path': `bad${String.fromCharCode(i)}path` });
      req.on('error', (e) => {
        const line = `${e.code}/${e.name}/${e.message}`;
        facts.errors[line] = (facts.errors[line] || 0) + 1;
      });
      req.on('close', () => {
        facts.closes++;
        if (facts.closes === COUNT + 1) {
          settle();
        }
      });
      req.resume();
    }
  });
}

const PINNED = {
  serverStreams: 0,
  closes: COUNT + 1,
  errors: { [PROTOCOL_ERROR]: COUNT + 1 },
  clientErrors: []
};

test('upstream client-unescaped-path: control octets in :path are refused', async () => {
  const native = await unescapedPath(nodeHttp2);
  assert.deepStrictEqual(native, PINNED, 'read off the running v26.12.1 binary');
  const ours = await unescapedPath(h2lean);
  assert.deepStrictEqual(ours, PINNED);
});

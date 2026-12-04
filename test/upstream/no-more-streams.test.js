// Port of node's `test/parallel/test-http2-no-more-streams.js` at nodejs/node SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: move the client's next stream id to 2^31-1, make one request at that
// id (which must succeed), then make another. Upstream's assertion expects request() to
// throw ERR_HTTP2_OUT_OF_STREAMS synchronously; the running node instead returns a stream
// that reports the error asynchronously.
//
// Adaptations: common.mustCall/expectsError and Countdown become a recorded summary and
// two bounded events (first stream 'end', second stream 'error'); 127.0.0.1 replaces
// `localhost`. Only the client is varied: the server is always node:http2, so the
// transcript difference is the client's. Both requests are watched for errors, the client
// is destroyed and the server closed in finally, and a six-second deadline bounds the
// whole exchange without leaving a ref'd timer behind.
//
// Node values pinned (read off the running v26.12.1 binary): setNextStreamID(2^31-1)
// succeeds, state.nextStreamID is 2147483647 before the requests and 2147483649 after,
// the first request has id 2147483647 and receives its 'ok' body, the second request does
// not throw and has an undefined id, then emits ERR_HTTP2_OUT_OF_STREAMS with "No stream
// ID is available because maximum stream ID has been reached". h2lean now pins the same
// values; the session's nextStreamID still reports 2147483649 after the refusal.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

const NEXT_ID = 2 ** 31 - 1;
const OUT_OF_STREAMS = {
  name: 'Error',
  code: 'ERR_HTTP2_OUT_OF_STREAMS',
  message: 'No stream ID is available because maximum stream ID has been reached'
};

function verdict(err) {
  return { name: err.name, code: err.code, message: err.message };
}

async function arm(clientLib) {
  const server = http2.createServer();
  server.on('error', () => {});
  const serverIds = [];
  server.on('stream', (stream) => {
    serverIds.push(stream.id);
    stream.respond();
    stream.end('ok');
  });
  const port = await listen(server);
  const client = clientLib.connect(`http://127.0.0.1:${port}`);
  client.on('error', () => {});
  const rec = { set: null, nextBefore: null, firstId: null, firstEnded: false,
    secondThrew: false, secondId: null, secondError: null, serverIds: [], nextAfter: null };
  const deadline = setTimeout(() => client.destroy(), 6000);
  deadline.unref();
  try {
    await new Promise((resolve) => {
      client.on('connect', () => {
        try {
          client.setNextStreamID(NEXT_ID);
          rec.set = 'ok';
        } catch (err) {
          rec.set = verdict(err);
        }
        rec.nextBefore = client.state.nextStreamID;
        const first = client.request();
        rec.firstId = first.id;
        first.on('error', () => {});
        first.resume();
        first.on('end', () => {
          rec.firstEnded = true;
          finish();
        });
        let second;
        try {
          second = client.request();
        } catch (err) {
          rec.secondThrew = true;
          rec.secondError = verdict(err);
        }
        if (second) {
          rec.secondId = second.id;
          second.on('error', (err) => {
            rec.secondError = verdict(err);
            finish();
          });
        } else {
          finish();
        }
        rec.nextAfter = client.state.nextStreamID;
        let finished = false;
        function finish() {
          if (finished) {
            return;
          }
          finished = true;
          resolve();
        }
        setTimeout(finish, 1000).unref();
      });
    });
    await new Promise((resolve) => setTimeout(resolve, 50).unref());
    rec.serverIds = [...serverIds];
  } finally {
    clearTimeout(deadline);
    client.destroy();
    await closeServer(server);
  }
  return rec;
}

test('upstream: the client exhausts its stream id space', async () => {
  const native = await arm(http2);
  const ours = await arm(h2lean);
  const expected = {
    set: 'ok',
    nextBefore: 2147483647,
    firstId: 2147483647,
    firstEnded: true,
    secondThrew: false,
    secondId: undefined,
    secondError: OUT_OF_STREAMS,
    serverIds: [2147483647],
    nextAfter: 2147483649
  };
  assert.deepStrictEqual(native, expected,
    'the verdict was read off the running node v26.12.1 binary');
  assert.deepStrictEqual(ours, expected);
});

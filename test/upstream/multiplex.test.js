// Port of node's `test/parallel/test-http2-multiplex.js` at nodejs/node SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: one connection carries 100 simultaneous POST streams. Each request
// writes the ten letters "abcdefghij" one at a time with a short gap; the server responds
// and pipes each stream back to itself. Every request must receive its own exact body,
// which exercises per-stream flow control, id allocation and echo ordering under load.
//
// Adaptations: common.mustCall and Countdown become an explicit completion counter and a
// recorded summary; 127.0.0.1 replaces `localhost`; the ten write gaps are unref'd and a
// six-second deadline resolves even if a stream stalls. Only the server is varied: the
// client is always node:http2, so a difference in the transcript is the server's. The
// client is destroyed and the server closed in finally, error sinks are on both ends and
// no timer stays ref'd after the test body.
//
// Node values pinned (read off the running v26.12.1 binary): 100 server streams with ids
// 1, 3, 5, 7 ... 197, 199; all 100 echoed bodies are exactly "abcdefghij" with no
// stream or session error. h2lean produced the same transcript.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

const COUNT = 100;
const BODY = 'abcdefghij';

async function arm(serverLib) {
  const streamIds = [];
  const errors = [];
  const server = serverLib.createServer();
  server.on('error', (err) => errors.push(`server:${err.code || err.name}`));
  server.on('stream', (stream) => {
    streamIds.push(stream.id);
    stream.respond();
    stream.pipe(stream);
  });
  const port = await listen(server);
  const client = http2.connect(`http://127.0.0.1:${port}`);
  client.setMaxListeners(COUNT + 20);
  client.on('error', (err) => errors.push(`client:${err.code || err.name}`));
  const bodies = [];
  let finishAll;
  let timedOut = false;
  const deadline = setTimeout(() => {
    timedOut = true;
    finishAll();
  }, 6000);
  deadline.unref();
  try {
    await new Promise((resolve) => {
      finishAll = resolve;
      let settled = 0;
      for (let n = 0; n < COUNT; n++) {
        const req = client.request({ ':method': 'POST' });
        let body = '';
        req.setEncoding('utf8');
        req.on('data', (chunk) => {
          body += chunk;
        });
        req.on('error', (err) => errors.push(`stream:${err.code || err.name}`));
        req.on('end', () => {
          bodies.push(body);
          if (++settled === COUNT) {
            resolve();
          }
        });
        let index = 0;
        const writeNext = () => {
          if (index < 10) {
            req.write(String.fromCharCode(97 + index++));
            setTimeout(writeNext, 10).unref();
          } else {
            req.end();
          }
        };
        writeNext();
      }
    });
    clearTimeout(deadline);
  } finally {
    clearTimeout(deadline);
    client.destroy();
    await closeServer(server);
  }
  return {
    timedOut,
    streamCount: streamIds.length,
    firstIds: streamIds.slice(0, 4),
    lastIds: streamIds.slice(-2),
    bodies: [...new Set(bodies)],
    bodyCount: bodies.length,
    errors
  };
}

test('upstream: 100 concurrently multiplexed upload streams echo their own bodies', async () => {
  const native = await arm(http2);
  const ours = await arm(h2lean);
  const expected = {
    timedOut: false,
    streamCount: 100,
    firstIds: [1, 3, 5, 7],
    lastIds: [197, 199],
    bodies: [BODY],
    bodyCount: 100,
    errors: []
  };
  assert.deepStrictEqual(native, expected,
    'the transcript was read off the running node v26.12.1 binary');
  assert.deepStrictEqual(ours, expected);
});

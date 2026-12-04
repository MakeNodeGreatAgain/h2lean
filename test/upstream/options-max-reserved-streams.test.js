// Port of node's `test/parallel/test-http2-options-max-reserved-streams.js` at
// nodejs/node SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: a server stream starts two PUSH_PROMISEs; the client connects with
// maxReservedRemoteStreams: 1. The first push is delivered normally, the second is aborted
// on the server with the RST code upstream reads as 8, and the client emits exactly one
// 'stream' event. The parent request still answers with its body and closes cleanly.
//
// Adaptations: `common.mustCall`/`mustSucceed`/`mustNotCall` and the Countdown become a
// recorded fact object; the server is fixed to node:http2 and only the client arm varies,
// because the option belongs to the client connection. The pushed headers are read from
// the public 'push' event (no argument is used) and the client's stream events are counted
// rather than subscribed to with internal helpers. The generated `date` header is ignored.
//
// Node values pinned (read off the running v26.12.1 binary, two identical rounds):
// server stream id 1, push callbacks ok for ids 2 and 4, one client 'stream' event for
// id 2 with one 'push', 'end' and close code 0, second pushed stream 'aborted' with close
// code 8 (NGHTTP2_CANCEL; upstream's comment calls it REFUSED_STREAM, but the measured
// number is 8), parent response 200 with body "hello world", request close code 0.
// No client or stream error event appeared in either round.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

function quiet(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function withTimeout(promise, label, ms) {
  let timer;
  const guard = new Promise((_, reject) => {
    timer = setTimeout(() => reject(new Error(`timeout: ${label}`)), ms);
    timer.unref();
  });
  return Promise.race([promise, guard]).finally(() => clearTimeout(timer));
}

async function arm(clientImpl) {
  const facts = {
    serverStreams: [], pushCallbacks: [],
    secondPush: { aborted: false, rstCode: null },
    clientStreams: [], pushEvents: 0, clientEnds: 0, clientCloseCodes: [],
    status: null, body: '', rstCode: null, errors: []
  };
  let recording = true;
  const note = (err) => {
    if (recording) {
      facts.errors.push(`${err.code || err.name}: ${err.message}`);
    }
  };
  const srv = http2.createServer();
  srv.on('error', note);
  srv.on('session', (session) => session.on('error', note));
  srv.on('stream', (stream) => {
    if (recording) {
      facts.serverStreams.push(stream.id);
    }
    stream.on('error', note);
    stream.pushStream({ ':path': '/foobar' }, (err, pushed) => {
      if (err) {
        note(err);
        return;
      }
      if (recording) {
        facts.pushCallbacks.push(`ok/${pushed.id}`);
      }
      pushed.on('error', note);
      pushed.respond();
      pushed.end();
    });
    stream.pushStream({ ':path': '/foobar' }, (err, pushed) => {
      if (err) {
        note(err);
        return;
      }
      if (recording) {
        facts.pushCallbacks.push(`ok/${pushed.id}`);
      }
      pushed.on('error', note);
      pushed.on('aborted', () => {
        if (recording) {
          facts.secondPush.aborted = true;
        }
      });
      pushed.on('close', () => {
        if (recording) {
          facts.secondPush.rstCode = pushed.rstCode;
        }
      });
      pushed.respond();
      pushed.resume();
    });
    stream.respond();
    stream.end('hello world');
  });
  let client;
  try {
    const port = await listen(srv);
    client = clientImpl.connect(`http://127.0.0.1:${port}`, {
      maxReservedRemoteStreams: 1
    });
    client.on('error', note);
    client.on('stream', (stream) => {
      if (recording) {
        facts.clientStreams.push(stream.id);
      }
      stream.on('error', note);
      stream.on('push', () => {
        if (recording) {
          facts.pushEvents++;
        }
      });
      stream.on('end', () => {
        if (recording) {
          facts.clientEnds++;
        }
      });
      stream.on('close', () => {
        if (recording) {
          facts.clientCloseCodes.push(stream.rstCode);
        }
      });
      stream.resume();
    });
    const req = client.request();
    req.on('response', (headers) => {
      if (recording) {
        facts.status = headers[':status'];
      }
    });
    req.on('error', note);
    req.setEncoding('latin1');
    req.on('data', (chunk) => {
      if (recording) {
        facts.body += chunk;
      }
    });
    await withTimeout(new Promise((resolve) => req.once('close', resolve)),
      'push request close', 6000);
    facts.rstCode = req.rstCode;
    await quiet(100);
  } finally {
    recording = false;
    if (client) {
      client.destroy();
    }
    await closeServer(srv);
  }
  return facts;
}

const NODE = {
  serverStreams: [1],
  pushCallbacks: ['ok/2', 'ok/4'],
  secondPush: { aborted: true, rstCode: 8 },
  clientStreams: [2],
  pushEvents: 1,
  clientEnds: 1,
  clientCloseCodes: [0],
  status: 200,
  body: 'hello world',
  rstCode: 0,
  errors: []
};

test('upstream maxReservedRemoteStreams: the second push is refused with code 8',
  async () => {
    const native = await arm(http2);
    assert.deepStrictEqual(native, NODE);
    assert.strictEqual(http2.constants.NGHTTP2_CANCEL, 8);

    const ours = await arm(h2lean);
    assert.deepStrictEqual(ours, native);
  });

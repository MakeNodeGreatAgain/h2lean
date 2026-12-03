// Port of node's `test/parallel/test-http2-client-onconnect-errors.js` at nodejs/node SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream's scenario: requestOnConnect classifies the errors a binding's submitRequest()
// can return. NGHTTP2_ERR_STREAM_ID_NOT_AVAILABLE and NGHTTP2_ERR_INVALID_ARGUMENT destroy
// the stream with ERR_HTTP2_OUT_OF_STREAMS / ERR_HTTP2_STREAM_SELF_DEPENDENCY; every other
// NGHTTP2 error destroys the session with ERR_HTTP2_ERROR. A stream that waited through a
// close is refused with ERR_HTTP2_GOAWAY_SESSION. Upstream injects the return value by
// mocking Http2Session.prototype.request through internalBinding('http2').
//
// Adaptations: node internals are off limits here (the porting rules), so only branches
// reachable from the public API are exercised. The stream-ID ceiling is reached with
// setNextStreamID(0x7fffffff) followed by two requests; the closed-session branch with
// close() followed by request(). The self-dependency and generic NGHTTP2 branches cannot be
// driven publicly: a priority `parent` equal to the new stream ID is ignored by nghttp2, and
// header validation runs in JS before submission, so no public call returns an NGHTTP2 code.
// common.mustCall/mustNotCall become recorded facts, each arm has bounded deadlines, and
// the client-side scenarios run against both servers so all four pairs are exercised.
//
// Node values pinned (read off the running v26.12.1 binary): after close(), request() emits
// 'error' ERR_HTTP2_GOAWAY_SESSION then 'close', the session is destroyed and the server sees
// no stream. After setNextStreamID(0x7fffffff), the first request answers 200 and the second
// emits 'error' ERR_HTTP2_OUT_OF_STREAMS then 'close'; the session stays alive and one server
// stream exists and nextStreamID stays 2147483649 after the refusal. h2lean's
// client matches both on v26.12.1.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const nodeHttp2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');
const { DEFERRED_REQUEST_ERROR } = require('../node-version');

function withTimeout(promise, ms, label) {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error(`timeout: ${label}`)), ms);
    timer.unref();
    promise.then(resolve, reject);
  });
}

function once(emitter, name) {
  return new Promise((resolve) => emitter.once(name, resolve));
}

function verdict(err) {
  return `${err.constructor.name}:${err.code || ''}:"${err.message}"`;
}

async function arm(serverLib, clientLib, mode) {
  const srv = serverLib.createServer();
  srv.on('error', () => {});
  const sessions = [];
  srv.on('session', (session) => {
    sessions.push(session);
    session.on('error', () => {});
  });
  let serverStreams = 0;
  srv.on('stream', (stream) => {
    serverStreams++;
    stream.respond({ ':status': 200 });
    stream.end('ok');
  });
  const port = await listen(srv);
  const client = clientLib.connect(`http://127.0.0.1:${port}`);
  const facts = { sessionErrors: [], events: [], serverStreams: 0, destroyed: null };
  client.on('error', (err) => facts.sessionErrors.push(verdict(err)));
  let snapshot;
  try {
    await withTimeout(once(client, 'connect'), 6000, 'connect');
    if (mode === 'out-of-streams') {
      client.setNextStreamID(0x7fffffff);
    } else {
      client.close();
    }
    const first = client.request({ ':method': 'GET' });
    const watch = (stream, who) => {
      stream.on('error', (err) => facts.events.push(`${who} err ${verdict(err)}`));
      stream.on('aborted', () => facts.events.push(`${who} aborted`));
      stream.on('response', (headers) => {
        facts.events.push(`${who} resp ${headers[':status']}`);
      });
      stream.on('close', () => facts.events.push(`${who} close`));
      return withTimeout(once(stream, 'close'), 6000, `${who} close`);
    };
    const firstClosed = watch(first, 'a');
    first.resume();
    first.end();
    let secondClosed = null;
    if (mode === 'out-of-streams') {
      const second = client.request({ ':method': 'GET' });
      secondClosed = watch(second, 'b');
      second.resume();
      second.end();
    }
    // A refused stream may never close on the divergent arm; only the first close is a
    // deadline. The settle gives any late error or close on either stream a turn to arrive.
    await withTimeout(firstClosed, 6000, 'first stream close');
    if (secondClosed) {
      await Promise.race([secondClosed, new Promise((resolve) => setTimeout(resolve, 150))]);
    }
    await new Promise((resolve) => setTimeout(resolve, 60));
    facts.serverStreams = serverStreams;
    facts.destroyed = client.destroyed;
    facts.nextStreamID = client.state.nextStreamID;
    snapshot = {
      sessionErrors: [...facts.sessionErrors], events: [...facts.events],
      serverStreams: facts.serverStreams, destroyed: facts.destroyed,
      // node's state getter is empty on a destroyed session, so the ID is only
      // observable in the out-of-streams case where the session stays alive.
      ...(mode === 'out-of-streams' ? { nextStreamID: facts.nextStreamID } : {})
    };
  } finally {
    client.destroy();
    for (const session of sessions) {
      session.destroy();
    }
    await closeServer(srv);
  }
  return snapshot;
}

test('upstream: a request after close() is refused on the stream, not the session', {
  skip: DEFERRED_REQUEST_ERROR ? false : 'request() throws synchronously before node 24'
}, async () => {
  const nodeFacts = await arm(nodeHttp2, nodeHttp2, 'closed');
  assert.deepStrictEqual(nodeFacts, {
    sessionErrors: [],
    events: ['a err Error:ERR_HTTP2_GOAWAY_SESSION:"New streams cannot be created after receiving a GOAWAY"',
      'a close'],
    serverStreams: 0,
    destroyed: true
  }, 'read off the running v26.12.1 binary');
  for (const [serverLib, clientLib] of [
    [h2lean, nodeHttp2], [nodeHttp2, h2lean], [h2lean, h2lean]
  ]) {
    assert.deepStrictEqual(await arm(serverLib, clientLib, 'closed'), nodeFacts,
      `client=${clientLib === h2lean ? 'h2lean' : 'node'} server=${serverLib === h2lean ? 'h2lean' : 'node'}`);
  }
});

test('upstream: a stream ID past the ceiling errors with ERR_HTTP2_OUT_OF_STREAMS', async () => {
  const expected = {
    sessionErrors: [],
    events: ['b err Error:ERR_HTTP2_OUT_OF_STREAMS:"No stream ID is available because maximum stream ID has been reached"',
      'b close', 'a resp 200', 'a close'],
    serverStreams: 1,
    destroyed: false,
    nextStreamID: 2147483649
  };
  assert.deepStrictEqual(await arm(nodeHttp2, nodeHttp2, 'out-of-streams'), expected,
    'read off the running v26.12.1 binary');
  // The ceiling is a client rule, so both server halves must accept the same verdict.
  for (const [serverLib, clientLib] of [
    [h2lean, nodeHttp2], [nodeHttp2, h2lean], [h2lean, h2lean]
  ]) {
    assert.deepStrictEqual(await arm(serverLib, clientLib, 'out-of-streams'), expected,
      `client=${clientLib === h2lean ? 'h2lean' : 'node'} server=${serverLib === h2lean ? 'h2lean' : 'node'}`);
  }
});

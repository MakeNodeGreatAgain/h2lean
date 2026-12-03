// Port of node's `test/parallel/test-http2-client-session-close-before-stream-close.js` at nodejs/node SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: the server writes a partial answer to '/close' and
// destroys the socket from the write callback via setImmediate. The client
// request sees 'response' and 'close', and the new request issued from that
// 'close' must not throw synchronously; it reports ERR_HTTP2_INVALID_SESSION or
// ERR_HTTP2_GOAWAY_SESSION on error, by which time the session has already
// emitted 'close'.
//
// Adaptations: common.mustCall becomes recorded facts and a bounded promise;
// node's fixtures/host become a loopback h2c server. The whole scenario runs
// over all four server/client pairs.
//
// Node values pinned (read off the running v26.12.1 binary): serverPaths
// ['/close'], the session emits 'close', the first request sees 'response' and
// 'close', req2 does not throw, req2Errors ['ERR_HTTP2_INVALID_SESSION'],
// req2Events ['close'], and the cached session is already undefined when req2
// errors. The first request's terminal and the session's 'error' event are a
// race on BOTH stacks when the socket is destroyed mid-body: nine of ten node
// rounds ended with reqEvents ['response', 'end', 'close'] and an empty error
// list, one raised ECONNRESET on the request and the session; h2lean was three
// of five clean and two of five with ECONNRESET. Upstream installs an error
// sink and pins none of that, so the differential comparison covers the
// upstream-observable facts and the racy fields stay in the recorded facts.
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

async function closeBeforeStreamCloseArm(serverLib, clientLib) {
  const srv = serverLib.createServer();
  const facts = {
    serverPaths: [],
    sessionEvents: [],
    sessionErrors: [],
    reqEvents: [],
    reqErrors: [],
    req2Threw: null,
    req2Errors: [],
    req2Events: [],
    cachedAtReq2Error: 'unset'
  };
  let serverSocket;
  let session;
  let resolveReq2;
  const req2Settled = new Promise((resolve) => {
    resolveReq2 = resolve;
  });
  srv.on('error', () => {});
  srv.on('connection', (socket) => {
    serverSocket = socket;
    socket.on('error', () => {});
  });
  srv.on('sessionError', () => {});
  srv.on('stream', (stream, headers) => {
    facts.serverPaths.push(headers[':path']);
    stream.respond({ ':status': 200 });
    if (headers[':path'] === '/close') {
      stream.write('partial', () => setImmediate(() => serverSocket.destroy()));
      return;
    }
    stream.end('ok');
  });
  const port = await listen(srv);
  try {
    session = clientLib.connect(`http://127.0.0.1:${port}`);
    let cachedSession = session;
    session.on('error', (err) => {
      facts.sessionErrors.push(err.code);
      facts.sessionEvents.push('error');
    });
    session.on('close', () => {
      cachedSession = undefined;
      facts.sessionEvents.push('close');
    });
    const req = session.request({ ':path': '/close' });
    req.on('response', () => facts.reqEvents.push('response'));
    req.on('aborted', () => facts.reqEvents.push('aborted'));
    req.on('error', (err) => {
      facts.reqEvents.push('error');
      facts.reqErrors.push(err.code);
    });
    req.on('data', () => {});
    req.on('end', () => facts.reqEvents.push('end'));
    req.on('close', () => {
      facts.reqEvents.push('close');
      let req2;
      try {
        req2 = session.request({ ':path': '/again' });
      } catch (err) {
        facts.req2Threw = err.code;
        resolveReq2();
        return;
      }
      req2.on('error', (err) => {
        facts.req2Errors.push(err.code);
        facts.cachedAtReq2Error = cachedSession === undefined ? 'undefined' : 'defined';
        resolveReq2();
      });
      for (const name of ['response', 'close']) {
        req2.on(name, () => {
          facts.req2Events.push(name);
          if (name === 'close') {
            resolveReq2();
          }
        });
      }
      req2.resume();
    });
    await withTimeout(req2Settled, 6000, 'second request settles');
    await new Promise((resolve) => setTimeout(resolve, 20));
  } finally {
    if (session) {
      session.destroy();
    }
    for (const s of srv.sessions || []) {
      s.destroy();
    }
    await closeServer(srv);
  }
  return facts;
}

const nodeFacts = {
  serverPaths: ['/close'],
  sessionSawClose: true,
  reqSawResponse: true,
  reqSawClose: true,
  req2Threw: null,
  req2Errors: ['ERR_HTTP2_INVALID_SESSION'],
  req2Events: ['close'],
  cachedAtReq2Error: 'undefined'
};

// Upstream pins the terminal events it subscribes to ('response', 'close'), the
// second request's refusal and the session's state at that point. The first
// request's data terminal and the session's 'error' event are the measured
// race above: both stacks can raise ECONNRESET, so they are recorded in facts
// but deliberately are not part of the comparison.
function upstreamFacts(facts) {
  return {
    serverPaths: facts.serverPaths,
    sessionSawClose: facts.sessionEvents.includes('close'),
    reqSawResponse: facts.reqEvents.includes('response'),
    reqSawClose: facts.reqEvents.includes('close'),
    req2Threw: facts.req2Threw,
    req2Errors: facts.req2Errors,
    req2Events: facts.req2Events,
    cachedAtReq2Error: facts.cachedAtReq2Error
  };
}

test('upstream: session closes before the stream, node transcript', {
  skip: DEFERRED_REQUEST_ERROR ? false : 'request() throws synchronously before node 24'
}, async () => {
  const measured = await closeBeforeStreamCloseArm(nodeHttp2, nodeHttp2);
  assert.deepStrictEqual(upstreamFacts(measured), nodeFacts,
    'read off the running v26.12.1 binary');
});

test('upstream: session closes before the stream, all pairs', {
  skip: DEFERRED_REQUEST_ERROR ? false : 'request() throws synchronously before node 24'
}, async () => {
  for (const [serverLib, clientLib] of [
    [h2lean, nodeHttp2], [nodeHttp2, h2lean], [h2lean, h2lean]
  ]) {
    const ours = await closeBeforeStreamCloseArm(serverLib, clientLib);
    assert.deepStrictEqual(upstreamFacts(ours), nodeFacts,
      `client=${clientLib === h2lean ? 'h2lean' : 'node'} server=${serverLib === h2lean ? 'h2lean' : 'node'}`);
  }
});

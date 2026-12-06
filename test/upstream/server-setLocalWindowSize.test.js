// Port of node's `test/parallel/test-http2-server-setLocalWindowSize.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: on 'session' the server lowers the local connection window to
// 2^20 and checks the public session.state counters, while a stream answers 'ok'.
//
// Adaptations: `common.mustCall` becomes recorded facts; only the three state fields
// upstream asserts (plus nextStreamID) are copied out, since the rest of session.state
// is implementation detail and outboundQueueSize in particular differs between the
// two stacks. The client is fixed to node:http2 and only the server is varied. The
// generated `date` header is left out of the response comparison, waits are bounded
// and the client and server are torn down in a finally block.
//
// Node values pinned (read off the running v26.12.1 binary with out/probe-upstream-
// batch7.js): before the call effectiveLocalWindowSize is 65535, localWindowSize 65535,
// remoteWindowSize 65535 and nextStreamID 2; after setLocalWindowSize(2^20)
// effectiveLocalWindowSize and localWindowSize are both 1048576 and remoteWindowSize
// stays 65535. The upstream comment claiming localWindowSize remains 33554432 is not
// what the running binary reports. The client sees status 200 and body 'ok'. h2lean
// matches every pinned field; outboundQueueSize (1 -> 2 on node, 0 on h2lean) is not
// pinned.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

function verdict(err) {
  return err === null || err === undefined ? null : {
    name: err.name, code: err.code, message: err.message
  };
}

function counters(session) {
  return {
    effectiveLocalWindowSize: session.state.effectiveLocalWindowSize,
    localWindowSize: session.state.localWindowSize,
    remoteWindowSize: session.state.remoteWindowSize,
    nextStreamID: session.state.nextStreamID
  };
}

async function arm(serverLib) {
  const facts = {
    before: null, after: null, setCall: null, hasState: false,
    serverErrors: [], clientErrors: [], reqErrors: [],
    events: [], status: null, body: null, timedOut: false
  };
  const srv = serverLib.createServer();
  srv.on('error', (err) => facts.serverErrors.push(verdict(err)));
  srv.on('session', (session) => {
    facts.hasState = session.state !== undefined;
    facts.before = counters(session);
    try {
      session.setLocalWindowSize(2 ** 20);
      facts.setCall = 'ok';
    } catch (err) {
      facts.setCall = verdict(err);
    }
    facts.after = counters(session);
    session.on('error', (err) => facts.serverErrors.push(verdict(err)));
  });
  srv.on('stream', (stream) => {
    stream.respond();
    stream.end('ok');
    stream.on('error', (err) => facts.serverErrors.push(verdict(err)));
  });
  let client;
  try {
    const port = await listen(srv);
    client = http2.connect(`http://127.0.0.1:${port}`);
    client.on('error', (err) => facts.clientErrors.push(verdict(err)));
    const req = client.request();
    for (const ev of ['response', 'end']) {
      req.on(ev, () => facts.events.push(ev));
    }
    req.on('response', (headers) => {
      facts.status = headers[':status'];
    });
    req.on('error', (err) => facts.reqErrors.push(verdict(err)));
    req.setEncoding('latin1');
    let data = '';
    req.on('data', (chunk) => {
      data += chunk;
    });
    req.on('end', () => {
      facts.body = data;
    });
    req.resume();
    await new Promise((resolve) => {
      const timer = setTimeout(() => {
        facts.timedOut = true;
        resolve();
      }, 6000);
      req.on('end', () => {
        clearTimeout(timer);
        resolve();
      });
    });
    await new Promise((resolve) => setTimeout(resolve, 20));
  } finally {
    if (client) {
      client.destroy();
    }
    await closeServer(srv);
  }
  return facts;
}

const BEFORE = {
  effectiveLocalWindowSize: 65535, localWindowSize: 65535,
  remoteWindowSize: 65535, nextStreamID: 2
};
const AFTER = {
  effectiveLocalWindowSize: 1048576, localWindowSize: 1048576,
  remoteWindowSize: 65535, nextStreamID: 2
};

test('upstream server-setLocalWindowSize: the public state counters', async () => {
  const native = await arm(http2);
  assert.deepStrictEqual({
    hasState: native.hasState, setCall: native.setCall,
    before: native.before, after: native.after, serverErrors: native.serverErrors
  }, {
    hasState: true, setCall: 'ok', before: BEFORE, after: AFTER, serverErrors: []
  }, 'the state counters were read off the running node binary');
  const ours = await arm(h2lean);
  assert.deepStrictEqual({
    hasState: ours.hasState, setCall: ours.setCall,
    before: ours.before, after: ours.after, serverErrors: ours.serverErrors
  }, {
    hasState: true, setCall: 'ok', before: BEFORE, after: AFTER, serverErrors: []
  });
});

test('upstream server-setLocalWindowSize: the stream still answers ok', async () => {
  const native = await arm(http2);
  assert.deepStrictEqual({
    events: native.events, status: native.status, body: native.body,
    clientErrors: native.clientErrors, reqErrors: native.reqErrors, timedOut: native.timedOut
  }, {
    events: ['response', 'end'], status: 200, body: 'ok',
    clientErrors: [], reqErrors: [], timedOut: false
  }, 'the response was read off the running node binary');
  assert.deepStrictEqual(await arm(h2lean), native);
});

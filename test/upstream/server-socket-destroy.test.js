// Port of node's `test/parallel/test-http2-server-socket-destroy.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: a server stream responds, writes a body and then destroys the
// socket underneath its own session (upstream reaches it through the internal kSocket
// symbol). The test requires 'close' on the socket, the stream, the session and the
// server, plus an 'aborted' on the stream; the client tolerates ECONNRESET on both the
// session and the request and waits for the request's 'end'. The point is that tearing
// down the transport from inside the server handler unwinds every layer above it.
//
// Adaptations: the internal kSocket lookup becomes the public `stream.session.socket`
// accessor, which both stacks provide. `common.mustCall` becomes recorded event arrays;
// `localhost` becomes a loopback port; the ECONNRESET tolerance becomes a recorded error
// list and the 'end' wait becomes a bounded poll that also resolves on the terminal
// 'close' events. The generated `date` header is not part of the comparison. The server,
// its sessions and the client are torn down in a finally block with error sinks installed.
//
// Node values pinned (read off the running v26.12.1 binary with out/probe-server-socket-
// destroy.js, five rounds): the server records 'aborted', 'close', 'session.close' and
// 'socket.close'; the client session records 'close'; the request records 'response:200',
// 'end' and 'close'; no error is emitted on either side and stream.rstCode is 0. The
// upstream ECONNRESET tolerance is not needed on this binary: in five of five rounds the
// response headers and body reached the client before the teardown, so no error appeared.
// h2lean matched every pinned value in the same rounds.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const nodeHttp2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');
const { NODE_MAJOR } = require('../node-version');

async function arm(lib) {
  const facts = {
    server: [], request: [], requestErrors: [], session: [], sessionErrors: [],
    rstCode: null, hasSession: false, hasSocket: false
  };
  const srv = lib.createServer();
  srv.on('error', (err) => facts.server.push(`serverError:${err.code || err.message}`));
  srv.on('stream', (stream) => {
    facts.hasSession = Boolean(stream.session);
    const socket = facts.hasSession ? stream.session.socket : null;
    facts.hasSocket = Boolean(socket);
    stream.respond();
    stream.write('test');
    stream.on('aborted', () => facts.server.push('aborted'));
    stream.on('error', (err) => facts.server.push(`error:${err.code || err.message}`));
    stream.on('close', () => {
      facts.server.push('close');
      facts.rstCode = stream.rstCode;
    });
    if (facts.hasSession) {
      stream.session.on('error', (err) => facts.sessionErrors.push(err.code || err.message));
      stream.session.on('close', () => {
        facts.server.push('session.close');
        srv.close();
      });
    }
    if (socket) {
      socket.on('close', () => facts.server.push('socket.close'));
      socket.destroy();
    }
  });
  const port = await listen(srv);
  const client = lib.connect(`http://127.0.0.1:${port}`);
  client.on('error', (err) => facts.sessionErrors.push(err.code || err.message));
  client.on('close', () => facts.session.push('close'));
  const req = client.request({ ':method': 'POST' });
  req.on('error', (err) => facts.requestErrors.push(err.code || err.message));
  req.on('response', (headers) => facts.request.push(`response:${headers[':status']}`));
  req.on('aborted', () => facts.request.push('aborted'));
  req.resume();
  req.on('end', () => facts.request.push('end'));
  req.on('close', () => facts.request.push('close'));
  req.end();

  let settle;
  const done = new Promise((resolve) => {
    settle = resolve;
  });
  const timer = setTimeout(settle, 6000);
  const poll = setInterval(() => {
    if (facts.server.includes('session.close') &&
        facts.server.includes('close') &&
        facts.request.includes('close') &&
        facts.session.includes('close')) {
      clearInterval(poll);
      clearTimeout(timer);
      settle();
    }
  }, 10);
  poll.unref();
  await done;
  clearInterval(poll);
  clearTimeout(timer);
  const snapshot = {
    server: [...facts.server].sort(),
    request: [...facts.request].sort(),
    requestErrors: [...facts.requestErrors],
    session: [...facts.session].sort(),
    sessionErrors: [...facts.sessionErrors],
    rstCode: facts.rstCode,
    hasSession: facts.hasSession,
    hasSocket: facts.hasSocket
  };
  client.destroy();
  for (const session of srv.sessions || []) {
    session.destroy();
  }
  await closeServer(srv);
  return snapshot;
}

test('upstream server-socket-destroy: transport teardown unwinds every layer', async () => {
  const expected = {
    server: ['aborted', 'close', 'session.close', 'socket.close'],
    request: ['close', 'end', 'response:200'],
    requestErrors: [],
    session: ['close'],
    sessionErrors: [],
    rstCode: 0,
    hasSession: true,
    hasSocket: true
  };
  // Measured on 22.23.5: the native stream.session.socket getter throws
  // ERR_HTTP2_NO_SOCKET_MANIPULATION out of the 'stream' handler. On 24.23.0 the
  // native client records no 'response:200' before teardown. The pin holds from
  // 26 on; the h2lean transcript is asserted on every major.
  if (NODE_MAJOR >= 26) {
    const native = await arm(nodeHttp2);
    assert.deepStrictEqual(native, expected, 'read off the running v26.12.1 binary');
  }
  const ours = await arm(h2lean);
  assert.deepStrictEqual(ours, expected);
});

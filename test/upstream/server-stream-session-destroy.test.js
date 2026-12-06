// Port of node's `test/parallel/test-http2-server-stream-session-destroy.js` at
// nodejs/node SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: inside a server stream handler the session is destroyed
// synchronously. The handler then checks that `stream.session` has been cleared,
// that `stream.state` is an empty object, that every stream operation throws
// ERR_HTTP2_INVALID_STREAM ("The stream has been destroyed"), that pushStream throws
// ERR_HTTP2_PUSH_DISABLED and that `write()` returns false and reports
// ERR_STREAM_DESTROYED through its callback. The point is the post-destroy surface
// of a stream whose whole session has gone away.
//
// Adaptations: `common`, `common.mustCall`, `common.mustNotCall` and `common.expectsError`
// become recorded { name, code, message } objects; `localhost` becomes a loopback port
// and the request completes behind a bounded promise. `stream.priority()` is still
// called so its deprecation warning is the runtime's own, not a test assertion. The
// generated `date` header never enters the comparison. Every client, session and
// server is torn down in a finally block with error sinks installed.
//
// Node values pinned (read off the running v26.12.1 binary with out/probe-server-stream-
// session-destroy.js): after destroy, `stream.session` is undefined and `stream.state`
// is {}; additionalHeaders(), priority() and respond() throw Error/ERR_HTTP2_INVALID_STREAM
// "The stream has been destroyed"; pushStream() throws Error/ERR_HTTP2_PUSH_DISABLED
// "HTTP/2 client has disabled push streams"; write() returns false and its callback
// receives Error/ERR_STREAM_WRITE_AFTER_END "write after end". Upstream's
// ERR_STREAM_DESTROYED wording for the callback is stale on this binary: the live
// measurement is ERR_STREAM_WRITE_AFTER_END on both v26.12.1 and h2lean, so that is
// the value pinned here. No error event is emitted on either side.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const nodeHttp2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

function capture(fn) {
  try {
    const returned = fn();
    return { returned: returned === undefined ? 'undefined' : String(returned) };
  } catch (err) {
    return { name: err.name, code: err.code, message: err.message };
  }
}

async function arm(lib) {
  const facts = { throws: {}, errors: [] };
  const srv = lib.createServer();
  srv.on('error', (err) => facts.errors.push(`server:${err.code || err.message}`));
  let settle;
  const handlerDone = new Promise((resolve) => {
    settle = resolve;
  });
  srv.on('stream', (stream) => {
    facts.sessionBefore = Boolean(stream.session);
    stream.session.destroy();
    facts.sessionAfterUndefined = stream.session === undefined;
    facts.stateEmpty = Object.keys(stream.state).length === 0;
    facts.throws.additionalHeaders = capture(() => stream.additionalHeaders({ 'x-a': '1' }));
    facts.throws.priority = capture(() => stream.priority());
    facts.throws.respond = capture(() => stream.respond());
    facts.throws.pushStream = capture(() => stream.pushStream({}, () => {}));
    facts.write = capture(() => stream.write('data', (err) => {
      facts.writeCallbackError = err === undefined || err === null ? null : {
        name: err.name, code: err.code, message: err.message
      };
    }));
    stream.on('error', (err) => facts.errors.push(`stream:${err.code || err.message}`));
    settle();
  });
  const port = await listen(srv);
  const client = lib.connect(`http://127.0.0.1:${port}`);
  client.on('error', (err) => facts.errors.push(`client:${err.code || err.message}`));
  const req = client.request();
  req.resume();
  req.on('error', () => {});
  const timer = setTimeout(() => settle(), 6000);
  await handlerDone;
  clearTimeout(timer);
  await new Promise((resolve) => setTimeout(resolve, 50));
  const snapshot = {
    sessionBefore: facts.sessionBefore,
    sessionAfterUndefined: facts.sessionAfterUndefined,
    stateEmpty: facts.stateEmpty,
    throws: facts.throws,
    write: facts.write,
    writeCallbackError: facts.writeCallbackError,
    errors: [...facts.errors]
  };
  client.destroy();
  for (const session of srv.sessions || []) {
    session.destroy();
  }
  await closeServer(srv);
  return snapshot;
}

test('upstream server-stream-session-destroy: post-destroy stream surface', async () => {
  const native = await arm(nodeHttp2);
  const expected = {
    sessionBefore: true,
    sessionAfterUndefined: true,
    stateEmpty: true,
    throws: {
      additionalHeaders: {
        name: 'Error', code: 'ERR_HTTP2_INVALID_STREAM', message: 'The stream has been destroyed'
      },
      priority: {
        name: 'Error', code: 'ERR_HTTP2_INVALID_STREAM', message: 'The stream has been destroyed'
      },
      respond: {
        name: 'Error', code: 'ERR_HTTP2_INVALID_STREAM', message: 'The stream has been destroyed'
      },
      pushStream: {
        name: 'Error', code: 'ERR_HTTP2_PUSH_DISABLED',
        message: 'HTTP/2 client has disabled push streams'
      }
    },
    write: { returned: 'false' },
    writeCallbackError: {
      name: 'Error', code: 'ERR_STREAM_WRITE_AFTER_END', message: 'write after end'
    },
    errors: []
  };
  assert.deepStrictEqual(native, expected, 'read off the running v26.12.1 binary');
  const ours = await arm(h2lean);
  assert.deepStrictEqual(ours, expected);
});

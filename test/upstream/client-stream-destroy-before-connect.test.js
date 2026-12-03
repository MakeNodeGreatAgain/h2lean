// Port of node's `test/parallel/test-http2-client-stream-destroy-before-connect.js` at nodejs/node SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: a request is made on a freshly connected client and destroyed with
// Error('test') before the socket finishes connecting. Upstream requires the request to
// report that caller error, to close with NGHTTP2_INTERNAL_ERROR, and never to see a
// response or an 'end'; the server-side stream callback is explicitly optional (its
// arrival depends on OS timing).
//
// Adaptations: mustCall/mustNotCall/Countdown/expectsError become recorded facts and a
// bounded promise. The server 'connection' event is recorded, but the server 'stream'
// line is left out of the pin: it did not arrive in any of five measured rounds on
// either stack, yet upstream deliberately treats it as timing-dependent. Client, server
// sessions and server are destroyed in finally.
//
// Node values pinned (read off the running v26.12.1 binary over five rounds): server
// ['connection'], request ['close'] with error { code: null, name: 'Error', message: 'test' }
// and rstCode 2 (NGHTTP2_INTERNAL_ERROR), session ['connect','close'], no errors.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const nodeHttp2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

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
    setTimeout(done, 300);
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

const shape = (f) => ({
  server: [...f.server].sort(),
  request: [...f.request].sort(),
  requestErrors: f.requestErrors,
  session: [...f.session].sort(),
  sessionErrors: f.sessionErrors
});

const PINNED = {
  server: ['connection'],
  request: ['close'],
  requestErrors: [{ code: null, name: 'Error', message: 'test' }],
  session: ['close', 'connect'],
  sessionErrors: []
};

function destroyBeforeConnect(lib) {
  return run(lib, ({ lib: impl, srv, port, facts, settle, setClient }) => {
    facts.server = [];
    facts.request = [];
    facts.requestErrors = [];
    facts.session = [];
    facts.sessionErrors = [];
    facts.requestRstCode = null;
    srv.on('connection', () => facts.server.push('connection'));
    srv.on('stream', (st) => {
      // Deliberately not recorded: whether a stream reaches the server at all is the
      // OS-timing race upstream flags with mustCallAtLeast(..., 0).
      st.on('error', () => {});
      st.respond();
      st.end();
    });
    const client = impl.connect(`http://127.0.0.1:${port}`);
    setClient(client);
    client.on('error', (e) => facts.sessionErrors.push(`${e.code}/${e.name}`));
    client.on('connect', () => facts.session.push('connect'));
    client.on('close', () => facts.session.push('close'));
    const req = client.request();
    req.on('error', (e) => {
      facts.requestErrors.push({ code: e.code ?? null, name: e.name, message: e.message });
    });
    req.on('response', () => facts.request.push('response'));
    req.on('aborted', () => facts.request.push('aborted'));
    req.resume();
    req.on('end', () => facts.request.push('end'));
    req.on('close', () => {
      facts.request.push('close');
      facts.requestRstCode = req.rstCode;
      settle();
    });
    req.destroy(new Error('test'));
  });
}

test('upstream client-stream-destroy-before-connect: destroy a pending request', async () => {
  const native = await destroyBeforeConnect(nodeHttp2);
  assert.deepStrictEqual(shape(native), PINNED, 'read off the running v26.12.1 binary');
  const ours = await destroyBeforeConnect(h2lean);
  assert.deepStrictEqual(shape(ours), PINNED);
  assert.strictEqual(native.requestRstCode, 2, 'NGHTTP2_INTERNAL_ERROR');
  assert.strictEqual(ours.requestRstCode, native.requestRstCode);
});

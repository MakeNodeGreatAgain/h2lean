// Port of node's `test/parallel/test-http2-client-socket-destroy.js` at nodejs/node SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: an h2c server responds to a stream with a body and deliberately
// never ends it; on the client's 'response' the raw socket is destroyed (upstream uses
// the internal client[kSocket]). Upstream requires a server 'aborted' and 'close', a
// client request 'end' and 'close', and a client session 'close'.
//
// Adaptations: mustCall becomes recorded fact arrays and a bounded close promise; the
// public client.socket replaces the internal kSocket. The client, every server session
// and the server are torn down in finally so a late 'error' cannot fail the file.
//
// Node values pinned (read off the running v26.12.1 binary): server ['aborted','close']
// without 'error', request ['end','response','close'] without error, session
// ['connect','close']. The server stream rstCode is racy on node: 16 of 20 rounds
// reported 8, four reported 0, and 0 also appeared under combined-suite load. The 8 is
// node's socketOnClose (internal/http2/core.js:3653) closing every live stream with
// NGHTTP2_CANCEL before closeSession; the 0 is closeSession (core.js:1241) destroying
// open streams with NO_ERROR when it wins the same race. h2lean now performs the same
// CANCEL sweep at its socket teardown: 8 dominates, 0 appears when the other
// teardown path wins under combined-suite load. Both outcomes are accepted on both
// stacks because both come from measurements of the running v26.12.1 binary.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const nodeHttp2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');
const { NODE_MAJOR } = require('../node-version');

const BODY = '<html><head></head><body><h1>this is some data</h2></body></html>';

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

const shape = (f) => ({
  server: [...f.server].sort(),
  request: [...f.request].sort(),
  requestErrors: f.requestErrors,
  session: [...f.session].sort(),
  sessionErrors: f.sessionErrors
});

const PINNED = {
  server: ['aborted', 'close'],
  request: ['close', 'end', 'response'],
  requestErrors: [],
  session: ['close', 'connect'],
  sessionErrors: []
};

function socketDestroy(lib) {
  return run(lib, ({ lib: impl, srv, port, facts, settle, setClient }) => {
    facts.server = [];
    facts.request = [];
    facts.requestErrors = [];
    facts.session = [];
    facts.sessionErrors = [];
    facts.serverRstCode = null;
    srv.on('stream', (st) => {
      st.on('error', () => facts.server.push('error'));
      st.on('aborted', () => facts.server.push('aborted'));
      st.on('close', () => {
        facts.server.push('close');
        facts.serverRstCode = st.rstCode;
      });
      st.respond();
      st.write(BODY);
    });
    const client = impl.connect(`http://127.0.0.1:${port}`);
    setClient(client);
    client.on('error', (e) => facts.sessionErrors.push(`${e.code}/${e.name}`));
    client.on('connect', () => facts.session.push('connect'));
    client.on('close', () => facts.session.push('close'));
    const req = client.request();
    req.on('error', (e) => facts.requestErrors.push(`${e.code}/${e.name}`));
    req.on('response', () => {
      facts.request.push('response');
      client.socket.destroy();
    });
    req.resume();
    req.on('end', () => facts.request.push('end'));
    req.on('close', () => {
      facts.request.push('close');
      settle();
    });
  });
}

test('upstream client-socket-destroy: premature socket close after response', {
  skip: NODE_MAJOR >= 24 ? false : 'client.socket proxy refuses socket access before node 24'
}, async () => {
  const native = await socketDestroy(nodeHttp2);
  assert.deepStrictEqual(shape(native), PINNED, 'read off the running v26.12.1 binary');
  const ours = await socketDestroy(h2lean);
  assert.deepStrictEqual(shape(ours), PINNED);
  // node's socketOnClose (core.js:3653) sweeps live streams with NGHTTP2_CANCEL (8);
  // when closeSession (core.js:1241) wins the race the code is 0. Measured 16/20
  // rounds at 8 and 4/20 at 0. Both node values are pinned.
  assert.ok(native.serverRstCode === 8 || native.serverRstCode === 0,
    `node rstCode was ${native.serverRstCode}, expected 8 or 0`);
  // h2lean sweeps its live streams with CANCEL at the same teardown point; the
  // dominant result is 8, with 0 when the other teardown path wins the turn.
  assert.ok(ours.serverRstCode === 8 || ours.serverRstCode === 0,
    `h2lean rstCode was ${ours.serverRstCode}, expected 8 or 0`);
});

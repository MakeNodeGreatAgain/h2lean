// Port of node's `test/parallel/test-http2-goaway-opaquedata.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream's scenario: a server stream calls `session.goaway(0, 0, data)` with five
// opaque bytes, then answers the stream; the client's 'goaway' listener checks code 0,
// lastStreamID 1 and the exact five bytes, and the request still ends and closes. The
// point is that opaque GOAWAY data survives the wire and that a zero lastStreamID is
// replaced by the session's highest received stream id.
//
// Adaptations: `common` helpers become recorded facts and bounded promises, and
// `localhost` becomes a loopback port. The bytes are compared as hex so the transcript
// never depends on a string encoding. The 'buffer' case now hands every arm a Buffer:
// h2lean accepts Buffer/TypedArray opaque data and substitutes the highest received
// stream id for a non-positive lastStreamID, as node's C++ layer does. The 'string'
// case is kept as the explicit-id control; h2lean preserves its older string form.
//
// Node values pinned (read off the running v26.12.1 binary): with a Buffer reason and
// lastStreamID 0 the client sees { code: 0, lastStreamID: 1, data: '0102030405',
// isBuffer: true } and request events ['response', 'end', 'close'] with no errors.
// All four pairs now produce that same transcript.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const nodeHttp2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');
const { NODE_MAJOR } = require('../node-version');

// node 22 never drains an http2 server whose last session ended after a GOAWAY
// (nodejs/node#57611, fixed for v24+, never backported): closeServer reaches its
// 1000ms+500ms escape instead of the close callback and both peer sockets stay ref'd
// even after client.destroy() and session.destroy(), so the whole test FILE hangs at
// the runner's deadline. Measured on 22.23.5 for every probed arm with a node server
// (Buffer and string reasons, lastStreamID 0 and 1); 24.22.3 and 26.12.1 close in a
// millisecond with no leftover sockets. h2lean server arms close on every major, but
// the upstream case needs the node server for its pinned transcript, so gate the case.
const GOAWAY_CLOSE_DRAINS = NODE_MAJOR >= 24;
const GOAWAY_SKIP = GOAWAY_CLOSE_DRAINS ? false
  : 'node 22 leaves GOAWAY sessions and their sockets refd after close';

const DATA = Buffer.from([0x1, 0x2, 0x3, 0x4, 0x5]);

async function arm(serverLib, clientLib, lastStreamID, reasonKind) {
  const facts = {
    serverStreams: 0,
    sessionErrors: [],
    goaway: null,
    argTypes: null,
    reqEvents: [],
    reqErrors: [],
    clientErrors: [],
    timedOut: false
  };
  const srv = serverLib.createServer();
  srv.on('error', () => {});
  srv.on('stream', (stream) => {
    facts.serverStreams++;
    const session = stream.session;
    session.on('error', (err) => {
      const code = err.code || err.name;
      // A write to the peer's socket after the client teardown can surface as EPIPE;
      // that belongs to cleanup, not to the GOAWAY transcript being pinned here.
      if (code !== 'EPIPE') {
        facts.sessionErrors.push(code);
      }
    });
    session.on('close', () => {});
    // node only accepts a view as opaqueData, so it gets the Buffer in both kinds;
    // the 'string' control keeps h2lean's older string form.
    const reason = serverLib === nodeHttp2 || reasonKind === 'buffer'
      ? DATA : DATA.toString('latin1');
    session.goaway(0, lastStreamID, reason);
    stream.respond();
    stream.end();
    stream.on('error', () => {});
  });
  const port = await listen(srv);
  let client;
  let settle;
  const done = new Promise((resolve) => {
    settle = resolve;
  });
  const timer = setTimeout(() => {
    facts.timedOut = true;
    settle();
  }, 5000);
  try {
    client = clientLib.connect(`http://127.0.0.1:${port}`);
    client.on('error', (err) => {
      facts.clientErrors.push(err.code || err.name);
      settle();
    });
    client.on('goaway', (code, id, buf) => {
      facts.goaway = {
        code,
        lastStreamID: id,
        data: Buffer.from(buf).toString('hex'),
        isBuffer: Buffer.isBuffer(buf)
      };
      facts.argTypes = [typeof code, typeof id, typeof buf];
    });
    client.on('close', settle);
    const req = client.request();
    for (const name of ['response', 'end', 'close']) {
      req.on(name, () => {
        facts.reqEvents.push(name);
        if (name === 'close') {
          settle();
        }
      });
    }
    req.on('error', (err) => {
      facts.reqErrors.push(err.code || err.name);
      settle();
    });
    req.resume();
    req.end();
    await done;
    await new Promise((resolve) => setTimeout(resolve, 30));
  } finally {
    clearTimeout(timer);
    if (client) {
      client.destroy();
    }
    for (const session of srv.sessions || []) {
      session.destroy();
    }
    await closeServer(srv);
  }
  return facts;
}

const nodeFacts = {
  serverStreams: 1,
  sessionErrors: [],
  goaway: { code: 0, lastStreamID: 1, data: '0102030405', isBuffer: true },
  argTypes: ['number', 'number', 'object'],
  reqEvents: ['response', 'end', 'close'],
  reqErrors: [],
  clientErrors: [],
  timedOut: false
};

test('upstream: GOAWAY(0, 0, Buffer) carries opaque bytes on node', {
  skip: GOAWAY_SKIP
}, async () => {
  assert.deepStrictEqual(await arm(nodeHttp2, nodeHttp2, 0, 'buffer'), nodeFacts,
    'read off the running v26.12.1 binary');
});

test('upstream: all pairs carry a Buffer GOAWAY reason and substitute a zero id', {
  skip: GOAWAY_SKIP
}, async () => {
  for (const [serverLib, clientLib] of [
    [nodeHttp2, nodeHttp2], [h2lean, nodeHttp2], [nodeHttp2, h2lean], [h2lean, h2lean]
  ]) {
    assert.deepStrictEqual(await arm(serverLib, clientLib, 0, 'buffer'), nodeFacts,
      `client=${clientLib === h2lean ? 'h2lean' : 'node'} server=${serverLib === h2lean ? 'h2lean' : 'node'}`);
  }
});

test('upstream: with lastStreamID 1 the opaque GOAWAY data agrees on all pairs', {
  skip: GOAWAY_SKIP
}, async () => {
  for (const [serverLib, clientLib] of [
    [nodeHttp2, nodeHttp2], [h2lean, nodeHttp2], [nodeHttp2, h2lean], [h2lean, h2lean]
  ]) {
    const facts = await arm(serverLib, clientLib, 1, 'string');
    assert.deepStrictEqual(facts, nodeFacts,
      `client=${clientLib === h2lean ? 'h2lean' : 'node'} server=${serverLib === h2lean ? 'h2lean' : 'node'}`);
  }
});

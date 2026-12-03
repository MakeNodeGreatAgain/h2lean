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
// never depends on a string encoding. Two measured h2lean gaps are pinned as KNOWN
// DIVERGENCE transcripts rather than papered over: h2lean's goaway() rejects a Buffer
// reason (it writes it as a string and an internal session error sends
// GOAWAY(PROTOCOL_ERROR) with the text "argument must be a string" instead), so the
// second case hands each arm the reason type it accepts -- a Buffer to node and the
// same five bytes as a latin1 string to h2lean; and with an explicit zero lastStreamID
// h2lean sends zero and tears the session down before the response, where node sends 1
// and lets the stream finish. The last case passes lastStreamID 1 on both arms to
// show that the remaining h2lean behaviour agrees once the id is explicit.
//
// Node values pinned (read off the running v26.12.1 binary): with a Buffer reason and
// lastStreamID 0 the client sees { code: 0, lastStreamID: 1, data: '0102030405',
// isBuffer: true } and request events ['response', 'end', 'close'] with no errors.
// h2lean with a Buffer reason was measured three of three times at code 2 with the
// error text as opaque data; h2lean with a string reason and lastStreamID 0 was
// measured three of three times at lastStreamID 0 with request events ['close'] and
// ERR_HTTP2_STREAM_ERROR. With lastStreamID 1 all four pairs matched node.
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
const BUFFER_REASON_DATA = Buffer.from('argument must be a string').toString('hex');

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
    // node refuses a string opaqueData; h2lean refuses a Buffer. The 'buffer' kind
    // deliberately hands h2lean a Buffer so its rejection is part of the transcript.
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

const h2leanBufferFacts = {
  serverStreams: 1,
  sessionErrors: ['ERR_HTTP2_SESSION_ERROR'],
  goaway: { code: 2, lastStreamID: 1, data: BUFFER_REASON_DATA, isBuffer: true },
  argTypes: ['number', 'number', 'object'],
  reqEvents: ['close'],
  reqErrors: ['ERR_HTTP2_SESSION_ERROR'],
  clientErrors: ['ERR_HTTP2_SESSION_ERROR'],
  timedOut: false
};

const h2leanZeroIdFacts = {
  serverStreams: 1,
  sessionErrors: [],
  goaway: { code: 0, lastStreamID: 0, data: '0102030405', isBuffer: true },
  argTypes: ['number', 'number', 'object'],
  reqEvents: ['close'],
  reqErrors: ['ERR_HTTP2_STREAM_ERROR'],
  clientErrors: [],
  timedOut: false
};

test('upstream: GOAWAY(0, 0, Buffer) carries opaque bytes on node', {
  skip: GOAWAY_SKIP
}, async () => {
  assert.deepStrictEqual(await arm(nodeHttp2, nodeHttp2, 0, 'buffer'), nodeFacts,
    'read off the running v26.12.1 binary');
});

test('upstream: KNOWN DIVERGENCE -- h2lean rejects a Buffer GOAWAY reason', {
  skip: GOAWAY_SKIP
}, async () => {
  for (const clientLib of [nodeHttp2, h2lean]) {
    const ours = await arm(h2lean, clientLib, 0, 'buffer');
    assert.deepStrictEqual(ours, h2leanBufferFacts,
      `client=${clientLib === h2lean ? 'h2lean' : 'node'}`);
    assert.notDeepStrictEqual(ours, nodeFacts);
  }
  assert.deepStrictEqual(await arm(nodeHttp2, h2lean, 0, 'buffer'), nodeFacts);
});

test('upstream: KNOWN DIVERGENCE -- h2lean does not substitute a zero lastStreamID', {
  skip: GOAWAY_SKIP
}, async () => {
  for (const clientLib of [nodeHttp2, h2lean]) {
    const ours = await arm(h2lean, clientLib, 0, 'string');
    assert.deepStrictEqual(ours, h2leanZeroIdFacts,
      `client=${clientLib === h2lean ? 'h2lean' : 'node'}`);
    assert.notDeepStrictEqual(ours, nodeFacts);
  }
  assert.deepStrictEqual(await arm(nodeHttp2, h2lean, 0, 'string'), nodeFacts);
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

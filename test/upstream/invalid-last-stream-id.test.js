// Port of node's `test/parallel/test-http2-invalid-last-stream-id.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: a raw TCP client speaks the HTTP/2 preface and an empty SETTINGS frame,
// then sends a client GOAWAY whose Last-Stream-ID is 1 even though the client opened no
// streams, with the debug string 'client transport shutdown'. node's server reports a
// connection-level protocol error through 'sessionError' with a ServerHttp2Session argument;
// the server handler closes the session and the server. The point is the inbound validation
// of GOAWAY at the byte level, not the whole application API.
//
// Adaptations: --expose-internals, the hasCrypto/hasIPv6 gates and common.mustCall/mustNotCall
// are gone; the session class is identified by its constructor name instead of an instanceof
// check against node's internal export. The raw socket and every wait are bounded, the socket
// is destroyed and the server closed in a finally block, and a deadline records an absent
// sessionError instead of hanging.
//
// Node values pinned (read off the running v26.12.1 binary): one 'sessionError' event with
// name 'Error', code ERR_HTTP2_ERROR, message 'Protocol error' and a session whose constructor
// is ServerHttp2Session; no server 'error' event; no 'goaway' event. A control run with
// Last-Stream-ID 0 produced no error, so the value 1 is what trips validation.
// h2lean now applies the same inbound rule. Live v26.12.1 probing (`out/probe-goaway-odd.js`,
// 21 cases) shows the verdict turns on the parity of Last-Stream-ID: every odd id is a
// protocol error and every even id -- including one above the highest received stream -- is
// accepted, independent of the streams the peer opened. The check sits in nghttp2, not core.js.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const net = require('node:net');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

const DEBUG = 'client transport shutdown';

function invalidGoaway(lastStreamId) {
  const frame = Buffer.alloc(17 + DEBUG.length);
  frame.writeUIntBE(8 + DEBUG.length, 0, 3);
  frame[3] = 7; // GOAWAY
  frame.writeUInt32BE(0, 5); // stream id
  frame.writeUInt32BE(lastStreamId, 9);
  frame.writeUInt32BE(0, 13); // NO_ERROR
  frame.write(DEBUG, 17);
  return frame;
}

async function arm(serverLib, lastStreamId) {
  const facts = { sessionErrors: [], serverErrors: [], goaways: [] };
  const srv = serverLib.createServer();
  srv.on('error', (err) => facts.serverErrors.push(err.code || err.message));
  srv.on('goaway', (code, last) => facts.goaways.push([code, last]));
  let markError;
  const errored = new Promise((resolve) => {
    markError = resolve;
  });
  srv.on('sessionError', (err, session) => {
    facts.sessionErrors.push({
      name: err.name, code: err.code, message: err.message,
      sessionCtor: session && session.constructor.name
    });
    markError();
  });
  const client = new net.Socket();
  client.on('error', () => {});
  let deadline;
  let markDeadline;
  const timedOut = new Promise((resolve) => {
    markDeadline = resolve;
    deadline = setTimeout(resolve, 2000);
    deadline.unref();
  });
  try {
    const port = await listen(srv);
    await new Promise((resolve, reject) => {
      client.once('connect', resolve);
      client.once('error', reject);
      client.connect(port, '127.0.0.1');
    });
    client.write('PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n');
    client.write(Buffer.from([0, 0, 0, 4, 0, 0, 0, 0, 0]));
    client.write(invalidGoaway(lastStreamId));
    await Promise.race([errored, timedOut]);
    return facts;
  } finally {
    clearTimeout(deadline);
    markDeadline();
    client.destroy();
    for (const session of srv.sessions || []) {
      session.destroy();
    }
    await closeServer(srv);
  }
}

test('upstream invalid-last-stream-id: a client GOAWAY naming stream 1 is a protocol error', async () => {
  const node = await arm(http2, 1);
  const ours = await arm(h2lean, 1);
  const facts = { node, ours };
  assert.deepStrictEqual(facts.node, {
    sessionErrors: [{
      name: 'Error', code: 'ERR_HTTP2_ERROR', message: 'Protocol error',
      sessionCtor: 'ServerHttp2Session'
    }],
    serverErrors: [], goaways: []
  }, 'read off the running v26.12.1 binary');
  assert.deepStrictEqual(ours, {
    ...node,
    sessionErrors: [{
      ...node.sessionErrors[0], sessionCtor: 'Http2ServerSession'
    }]
  }, 'h2lean applies the same nghttp2 parity rule');

  for (const lastId of [0, 2, 4]) {
    assert.deepStrictEqual(await arm(http2, lastId), {
      sessionErrors: [], serverErrors: [], goaways: []
    }, `node accepts the even id ${lastId}`);
    assert.deepStrictEqual(await arm(h2lean, lastId), {
      sessionErrors: [], serverErrors: [], goaways: []
    }, `h2lean accepts the even id ${lastId}`);
  }
  for (const lastId of [3, 5]) {
    const oddNode = await arm(http2, lastId);
    assert.strictEqual(oddNode.sessionErrors[0].code, 'ERR_HTTP2_ERROR', `node rejects ${lastId}`);
    const oddOurs = await arm(h2lean, lastId);
    assert.strictEqual(oddOurs.sessionErrors[0].code, 'ERR_HTTP2_ERROR', `h2lean rejects ${lastId}`);
  }
});

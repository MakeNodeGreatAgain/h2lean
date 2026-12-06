// Port of node's `test/parallel/test-http2-session-stream-state.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: a server stream handler and a client stream each read their
// own `stream.state` and their session's `state` and assert that every documented
// field is a number — on the stream: state, weight, sumDependencyWeight,
// localClose, remoteClose, localWindowSize; on the session: nine window/stream-id
// and dynamic-table counters. It asserts the shape of the snapshot, not its values.
//
// Adaptations: `common.mustCall` becomes recorded facts and a bounded promise;
// `localhost` becomes a loopback port. The upstream client reads the state on the
// stream's 'ready' event, which h2lean does not emit in this shape, so the port
// reads it on 'response' on both stacks — the state getter is stable by then and
// the same assertion is made. The values inside the snapshot are deliberately not
// compared: AGENTS.md §1 places internal state objects outside the compatibility
// target, and the two stacks disagree on the stream-state enum and on the HPACK
// table sizes. Only the field names and their types are pinned. Every client is
// destroyed and the server closed in a finally block; the one long await is
// bounded and all error sinks are installed. The generated `date` header is not
// part of the comparison.
//
// Node values pinned (read off the running v26.12.1 binary with scratch probe
// out/probe-session-state-timeout.js): on both stacks, at both ends of the
// connection, `state` is an object and all six stream fields and all nine session
// fields are typeof 'number'.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const nodeHttp2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

const STREAM_FIELDS = ['state', 'weight', 'sumDependencyWeight', 'localClose',
  'remoteClose', 'localWindowSize'];
const SESSION_FIELDS = ['effectiveLocalWindowSize', 'effectiveRecvDataLength',
  'nextStreamID', 'localWindowSize', 'lastProcStreamID', 'remoteWindowSize',
  'outboundQueueSize', 'deflateDynamicTableSize', 'inflateDynamicTableSize'];

function types(obj, fields) {
  const out = {};
  for (const key of fields) {
    out[key] = typeof obj[key];
  }
  return out;
}

const numbers = (fields) => Object.fromEntries(fields.map((key) => [key, 'number']));

async function arm(impl) {
  const facts = { errors: [], timedOut: false, serverStream: null, serverSession: null,
    clientStream: null, clientSession: null };
  const srv = impl.createServer();
  srv.on('error', (err) => facts.errors.push(`server:${err.code || err.message}`));
  srv.on('session', (session) => {
    session.on('error', () => {});
  });
  srv.on('stream', (stream) => {
    facts.serverStream = { type: typeof stream.state, fields: types(stream.state, STREAM_FIELDS) };
    facts.serverSession = { type: typeof stream.session.state,
      fields: types(stream.session.state, SESSION_FIELDS) };
    stream.respond({ 'content-type': 'text/html', ':status': 200 });
    stream.end('hello world');
    stream.on('error', () => {});
  });
  const port = await listen(srv);
  let client;
  const timer = setTimeout(() => {
    facts.timedOut = true;
  }, 6000);
  try {
    client = impl.connect(`http://127.0.0.1:${port}`);
    client.on('error', (err) => facts.errors.push(`client:${err.code || err.message}`));
    const req = client.request({ ':path': '/' });
    req.on('error', (err) => facts.errors.push(`request:${err.code || err.message}`));
    await new Promise((resolve) => {
      const guard = setTimeout(resolve, 4000);
      req.on('response', () => {
        facts.clientStream = { type: typeof req.state, fields: types(req.state, STREAM_FIELDS) };
        facts.clientSession = { type: typeof req.session.state,
          fields: types(req.session.state, SESSION_FIELDS) };
      });
      req.resume();
      req.end();
      req.on('end', () => {
        clearTimeout(guard);
        resolve();
      });
    });
    return facts;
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
}

test('upstream: stream and session state snapshots expose numeric fields on both ends', async () => {
  const expected = {
    errors: [],
    timedOut: false,
    serverStream: { type: 'object', fields: numbers(STREAM_FIELDS) },
    serverSession: { type: 'object', fields: numbers(SESSION_FIELDS) },
    clientStream: { type: 'object', fields: numbers(STREAM_FIELDS) },
    clientSession: { type: 'object', fields: numbers(SESSION_FIELDS) }
  };
  const native = await arm(nodeHttp2);
  assert.deepStrictEqual(native, expected, 'the field types were read off the running node binary');
  assert.deepStrictEqual(await arm(h2lean), expected);
});

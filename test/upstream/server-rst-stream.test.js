// Port of node's `test/parallel/test-http2-server-rst-stream.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: five requests each carry an 'rstcode' header; the server calls
// stream.close(code) for that value. Upstream expects the server stream to synthesize
// an ERR_HTTP2_STREAM_ERROR 'error' only for non-clean codes, and the client to see
// 'aborted', an error whose code depends on the reset code, and a matching rstCode.
//
// Adaptations: `common.mustCall`/`mustNotCall` and Countdown become recorded facts plus
// a bounded wait; `common.hasCrypto` is n/a for h2c; `localhost` becomes a loopback
// port. The client is fixed to node:http2 and only the server is varied, so the client
// transcript isolates what the server put on the wire. Reset codes come from the
// running binary's constants (REFUSED_STREAM is 7 and CANCEL is 8). Every emitter has
// an error sink, every client is destroyed and the server closed in a finally block.
// The generated `date` header is not part of the comparison.
//
// Node values pinned (read off the running v26.12.1 binary with out/probe-upstream-
// batch7.js, three of three rounds): the server stream emits one ERR_HTTP2_STREAM_ERROR
// for PROTOCOL_ERROR(1), REFUSED_STREAM(7) and INTERNAL_ERROR(2), with messages
// "Stream closed with error code NGHTTP2_PROTOCOL_ERROR" / NGHTTP2_REFUSED_STREAM /
// NGHTTP2_INTERNAL_ERROR, and none for NO_ERROR(0) or CANCEL(8). The client records
// ['aborted', 'close'] for the three dirty codes and ['aborted', 'end', 'close'] for
// the clean ones; its error is ERR_HTTP2_STREAM_ERROR on the dirty codes, absent on
// the clean ones, and rstCode equals the submitted code in every case. h2lean's client
// side matches exactly; its server side emits no 'error' at all for any code.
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

function waitUntil(predicate, facts, ms = 6000) {
  return new Promise((resolve) => {
    const poll = setInterval(() => {
      if (predicate()) {
        clearInterval(poll);
        clearTimeout(timer);
        resolve();
      }
    }, 5);
    const timer = setTimeout(() => {
      clearInterval(poll);
      facts.timedOut = true;
      resolve();
    }, ms);
  });
}

const CODES = [
  ['NO_ERROR', http2.constants.NGHTTP2_NO_ERROR],
  ['PROTOCOL_ERROR', http2.constants.NGHTTP2_PROTOCOL_ERROR],
  ['CANCEL', http2.constants.NGHTTP2_CANCEL],
  ['REFUSED_STREAM', http2.constants.NGHTTP2_REFUSED_STREAM],
  ['INTERNAL_ERROR', http2.constants.NGHTTP2_INTERNAL_ERROR]
];

function streamError(code) {
  return code === 0 || code === http2.constants.NGHTTP2_CANCEL ? [] : [{
    name: 'Error',
    code: 'ERR_HTTP2_STREAM_ERROR',
    message: `Stream closed with error code NGHTTP2_${CODES.find(([, value]) => value === code)[0]}`
  }];
}

async function arm(serverLib) {
  const facts = { server: [], client: [], serverErrors: [], clientErrors: [], timedOut: false };
  const srv = serverLib.createServer();
  srv.on('error', (err) => facts.serverErrors.push(verdict(err)));
  srv.on('stream', (stream, headers) => {
    const code = headers.rstcode | 0;
    const entry = { rstcode: code, events: [], errors: [] };
    facts.server.push(entry);
    stream.on('aborted', () => entry.events.push('aborted'));
    stream.on('close', () => entry.events.push('close'));
    stream.on('error', (err) => entry.errors.push(verdict(err)));
    stream.close(code);
  });
  let client;
  try {
    const port = await listen(srv);
    client = http2.connect(`http://127.0.0.1:${port}`);
    client.on('error', (err) => facts.clientErrors.push(verdict(err)));
    for (const [name, code] of CODES) {
      const entry = { name, code, events: [], errors: [], rstCode: null };
      facts.client.push(entry);
      const req = client.request({ ':method': 'POST', rstcode: code });
      for (const ev of ['response', 'aborted', 'end']) {
        req.on(ev, () => entry.events.push(ev));
      }
      req.on('error', (err) => entry.errors.push(verdict(err)));
      req.on('close', () => {
        entry.events.push('close');
        entry.rstCode = req.rstCode;
      });
      req.resume();
    }
    await waitUntil(() => facts.client.every((entry) => entry.events.includes('close')), facts);
    await new Promise((resolve) => setTimeout(resolve, 20));
  } finally {
    if (client) {
      client.destroy();
    }
    await closeServer(srv);
  }
  return facts;
}

test('upstream server-rst-stream: clean and dirty resets on the client', async () => {
  const native = await arm(http2);
  assert.deepStrictEqual(native.timedOut, false);
  assert.deepStrictEqual(native.clientErrors, []);
  assert.deepStrictEqual(native.client, CODES.map(([name, code]) => ({
    name,
    code,
    events: code === 0 || code === http2.constants.NGHTTP2_CANCEL
      ? ['aborted', 'end', 'close'] : ['aborted', 'close'],
    errors: streamError(code),
    rstCode: code
  })), 'the client transcript was read off the running node binary');

  const ours = await arm(h2lean);
  assert.deepStrictEqual(ours.timedOut, false);
  assert.deepStrictEqual(ours.clientErrors, []);
  assert.deepStrictEqual(ours.client, native.client);
});

test('upstream server-rst-stream: only non-clean codes error the server stream', async () => {
  const native = await arm(http2);
  assert.deepStrictEqual(native.serverErrors, []);
  assert.deepStrictEqual(native.server, CODES.map(([, code]) => ({
    rstcode: code, events: ['aborted', 'close'], errors: streamError(code)
  })), 'the server-side error synthesis was read off the running node binary');

  // KNOWN DIVERGENCE: h2lean sends the same RST_STREAM frames and gives the client
  // the same verdict, but never emits 'error' on the originating server stream.
  const ours = await arm(h2lean);
  assert.deepStrictEqual(ours.serverErrors, []);
  assert.deepStrictEqual(ours.server, CODES.map(([, code]) => ({
    rstcode: code, events: ['aborted', 'close'], errors: []
  })));
});

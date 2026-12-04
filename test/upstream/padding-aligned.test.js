// Port of node's `test/parallel/test-http2-padding-aligned.js` at nodejs/node SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: both ends use PADDING_STRATEGY_ALIGNED over a duplexPair in-memory
// transport; the server sends an HTML body, and the test records the lengths of each write
// on both sides. Padded HEADERS/DATA frames must end on an eight-byte boundary. It also
// checks that PADDING_STRATEGY_CALLBACK is an alias of PADDING_STRATEGY_ALIGNED.
//
// Adaptations: common.mustCall becomes a recorded list of chunk lengths and frame headers;
// the test keeps the duplexPair transport because write boundaries are the scenario, but
// ends both halves instead of destroying one (the in-memory transport aborts node's
// JSStreamSocket on destroy here). The exact upstream chunk-length arrays and the 15/13/9
// byte settings adjustment are treated as stale, not copied as expectations. A bounded
// deadline resolves the request, the client is destroyed and the server closed in finally,
// and error sinks stay on both duplex halves and both http2 objects.
//
// Node values pinned (read off the running v26.12.1 binary): both constants are 1, the
// body is "<h1>Hello World.</h1>", serverSide writes [24,9,9,32] bytes, clientSide
// writes [9,9,48,9,1,21,1] bytes (5/5 rounds), and the aligned wire frames are HEADERS
// length 39 with flags 12 and DATA length 23 with flags 9 on one side and HEADERS length
// 23 with flags 13 on the other; each frame plus its nine-byte header is a multiple of
// eight. h2lean agrees on the frame lengths but batches the writes differently
// ([33,32,9] and [9,89]) -- a KNOWN DIVERGENCE in in-memory write boundaries only.
// The teardown GOAWAY chunk is deliberately outside the capture window: its arrival is a
// race with the client destroy, not part of the padding scenario.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const { duplexPair } = require('node:stream');
const h2lean = require('../../index');
const { closeServer } = require('../diff-harness');

const BODY = '<h1>Hello World.</h1>';

function frameSummaries(chunk) {
  const out = [];
  let offset = 0;
  while (offset + 9 <= chunk.length) {
    const len = chunk.readUIntBE(offset, 3);
    const summary = {
      type: chunk[offset + 3],
      stream: chunk.readUInt32BE(offset + 5) & 0x7fffffff,
      flags: chunk[offset + 4],
      len
    };
    if (summary.type === 1 || summary.type === 0) {
      out.push(summary);
    }
    if (offset + 9 + len > chunk.length) {
      break;
    }
    offset += 9 + len;
  }
  return out;
}

async function arm(impl) {
  const rec = {
    serverLengths: [], clientLengths: [], serverFrames: [], clientFrames: [],
    bodies: [], errors: []
  };
  const server = impl.createServer({
    paddingStrategy: http2.constants.PADDING_STRATEGY_ALIGNED
  });
  server.on('error', (err) => {
    if (capturing) {
      rec.errors.push(`server:${err.code || err.name}`);
    }
  });
  server.on('stream', (stream) => {
    stream.respond({ 'content-type': 'text/html', ':status': 200 });
    stream.end(BODY);
  });
  let capturing = true;
  const [clientSide, serverSide] = duplexPair();
  clientSide.on('error', (err) => {
    if (capturing) {
      rec.errors.push(`clientSide:${err.code || err.name}`);
    }
  });
  serverSide.on('error', (err) => {
    if (capturing) {
      rec.errors.push(`serverSide:${err.code || err.name}`);
    }
  });
  serverSide.on('data', (chunk) => {
    if (!capturing) {
      return;
    }
    rec.serverLengths.push(chunk.length);
    rec.serverFrames.push(...frameSummaries(chunk));
  });
  clientSide.on('data', (chunk) => {
    if (!capturing) {
      return;
    }
    rec.clientLengths.push(chunk.length);
    rec.clientFrames.push(...frameSummaries(chunk));
  });
  server.emit('connection', serverSide);
  const client = impl.connect('http://localhost:80', {
    paddingStrategy: http2.constants.PADDING_STRATEGY_ALIGNED,
    createConnection: () => clientSide
  });
  client.on('error', (err) => {
    if (capturing) {
      rec.errors.push(`client:${err.code || err.name}`);
    }
  });
  // Keep this deadline ref'd: on node 22 an in-memory duplexPair holds no ref'd
  // handle of its own, so with only unref'd timers the event loop drains before
  // the request's 'close' fires and node:test cancels the pending promise.
  const deadline = setTimeout(() => client.destroy(), 6000);
  try {
    await new Promise((resolve) => {
      const req = client.request({ ':path': '/a' });
      req.setEncoding('utf8');
      req.on('data', (chunk) => rec.bodies.push(chunk));
      req.on('error', (err) => rec.errors.push(`req:${err.code || err.name}`));
      req.on('close', resolve);
      req.end();
      setTimeout(resolve, 6000).unref();
    });
    await new Promise((resolve) => setTimeout(resolve, 100).unref());
    capturing = false;
  } finally {
    clearTimeout(deadline);
    client.destroy();
    await closeServer(server);
    clientSide.end();
    serverSide.end();
  }
  return rec;
}

test('upstream: aligned padding keeps HEADERS and DATA on eight-byte boundaries', async () => {
  assert.strictEqual(http2.constants.PADDING_STRATEGY_ALIGNED, 1);
  assert.strictEqual(http2.constants.PADDING_STRATEGY_CALLBACK,
    http2.constants.PADDING_STRATEGY_ALIGNED);
  assert.strictEqual(h2lean.constants.PADDING_STRATEGY_ALIGNED,
    http2.constants.PADDING_STRATEGY_ALIGNED);
  assert.strictEqual(h2lean.constants.PADDING_STRATEGY_CALLBACK,
    http2.constants.PADDING_STRATEGY_ALIGNED);
  const native = await arm(http2);
  const ours = await arm(h2lean);
  assert.deepStrictEqual(native.errors, []);
  assert.deepStrictEqual(native.bodies, [BODY]);
  assert.deepStrictEqual(native.clientLengths, [9, 9, 48, 9, 1, 21, 1],
    'the write chunks were read off the running node v26.12.1 binary');
  assert.deepStrictEqual(native.serverLengths, [24, 9, 9, 32],
    'the write chunks were read off the running node v26.12.1 binary');
  assert.deepStrictEqual(native.clientFrames, [
    { type: 1, stream: 1, flags: 12, len: 39 },
    { type: 0, stream: 1, flags: 9, len: 23 }
  ], 'the padded frame lengths were read off the running node v26.12.1 binary');
  assert.deepStrictEqual(native.serverFrames, [
    { type: 1, stream: 1, flags: 13, len: 23 }
  ], 'the padded frame lengths were read off the running node v26.12.1 binary');
  for (const frame of [...native.clientFrames, ...native.serverFrames]) {
    assert.strictEqual((frame.len + 9) % 8, 0);
  }
  // KNOWN DIVERGENCE: h2lean pads the same frames to the same lengths, but its staged
  // writes arrive on the in-memory transport in different chunks.
  assert.deepStrictEqual(ours.errors, []);
  assert.deepStrictEqual(ours.bodies, [BODY]);
  assert.deepStrictEqual(ours.clientFrames, native.clientFrames);
  assert.deepStrictEqual(ours.serverFrames, native.serverFrames);
  assert.deepStrictEqual(ours.clientLengths, [9, 89]);
  assert.deepStrictEqual(ours.serverLengths, [33, 32, 9]);
});

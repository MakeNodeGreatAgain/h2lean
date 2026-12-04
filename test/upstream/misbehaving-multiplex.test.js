// Port of node's `test/parallel/test-http2-misbehaving-multiplex.js` at nodejs/node SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: two valid HEADERS requests (streams 1 and 3) are followed, from
// stream 3's 'close' handler, by a HEADERS frame that reuses the already-closed stream 1
// and one for stream 5. Upstream expects the reuse to destroy the session with an
// "already closed or invalid" protocol error and for stream 5 never to reach the server.
//
// Adaptations: common/http2's SettingsFrame/HeadersFrame and the internal NghttpError
// import are replaced by locally built HPACK/HEADERS octets and recorded error facts;
// common.mustCall/expectsError become plain assertions. Only the server is varied: the
// raw net client and the sequence of frames it writes are identical on both arms. A
// bounded deadline destroys the socket, closeServer() releases the listener and every
// emitter has an error sink, so no late error escapes the test body.
//
// Node values pinned (read off the running v26.12.1 binary): the stale upstream verdict
// does not reproduce. Node ignores the reused stream-1 HEADERS, opens stream 5, emits no
// session or stream error and sends no GOAWAY; server stream ids are [1, 3, 5] in that
// order. Measured 4/4 rounds. h2lean instead follows RFC 9113 5.1.1 and ends the session with
// GOAWAY(PROTOCOL_ERROR): the reused id opens no stream and stream 5 never reaches the server.
// This is a deliberate divergence from node (DIVERGENCES.md §24) -- node's silence contradicts
// the RFC's MUST and may be a bug that a later node version fixes.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const net = require('node:net');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

const MAGIC = Buffer.from('505249202a20485454502f322e300d0a0d0a534d0d0a0d0a', 'hex');
// :method GET, :scheme http, :path /, :authority localhost (static-table and indexed-name
// HPACK entries), so the request block needs no dynamic-table history.
const REQUEST = Buffer.from('82868441096c6f63616c686f7374', 'hex');

function frame(type, flags, stream, payload) {
  const body = payload || Buffer.alloc(0);
  const out = Buffer.alloc(9 + body.length);
  out.writeUIntBE(body.length, 0, 3);
  out[3] = type;
  out[4] = flags;
  out.writeUInt32BE(stream, 5);
  body.copy(out, 9);
  return out;
}

function parseGoaway(buf) {
  let offset = buf.length >= 24 && buf.subarray(0, 24).equals(MAGIC) ? 24 : 0;
  while (offset + 9 <= buf.length) {
    const len = buf.readUIntBE(offset, 3);
    if (offset + 9 + len > buf.length) {
      break;
    }
    if (buf[offset + 3] === 7 && len >= 8) {
      return {
        error: buf.readUInt32BE(offset + 13),
        last: buf.readUInt32BE(offset + 9) & 0x7fffffff
      };
    }
    offset += 9 + len;
  }
  return null;
}

function verdict(err) {
  return { name: err.name, code: err.code, message: err.message };
}

async function arm(serverLib) {
  const rec = { streamIds: [], sessionErrors: [], streamErrors: [], goaway: null };
  const server = serverLib.createServer();
  server.on('error', () => {});
  let done;
  const finished = new Promise((resolve) => {
    done = resolve;
  });
  server.on('session', (session) => {
    session.on('error', (err) => {
      rec.sessionErrors.push(verdict(err));
      done();
    });
    session.on('close', done);
  });
  server.on('stream', (stream) => {
    rec.streamIds.push(stream.id);
    stream.on('error', (err) => rec.streamErrors.push(verdict(err)));
    stream.on('close', () => {
      if (stream.id === 3) {
        client.write(frame(1, 0x05, 1, REQUEST));
        client.write(frame(1, 0x05, 5, REQUEST));
      } else if (stream.id === 5) {
        done();
      }
    });
    stream.respond();
    stream.end('ok');
  });
  const port = await listen(server);
  const client = net.connect(port, '127.0.0.1');
  const chunks = [];
  client.on('error', () => {});
  client.on('data', (chunk) => chunks.push(chunk));
  const deadline = setTimeout(() => {
    done();
    client.destroy();
  }, 1200);
  deadline.unref();
  try {
    await new Promise((resolve) => {
      client.on('connect', () => {
        client.write(MAGIC);
        client.write(frame(4, 0, 0));
        client.write(frame(4, 1, 0));
        client.write(frame(1, 0x05, 1, REQUEST));
        client.write(frame(1, 0x05, 3, REQUEST));
        resolve();
      });
    });
    await finished;
    await new Promise((resolve) => setTimeout(resolve, 50).unref());
    rec.goaway = parseGoaway(Buffer.concat(chunks));
  } finally {
    clearTimeout(deadline);
    client.destroy();
    await closeServer(server);
  }
  return rec;
}

test('upstream: a reused closed stream id during multiplexed requests', async () => {
  const native = await arm(http2);
  const ours = await arm(h2lean);
  assert.deepStrictEqual(native, {
    streamIds: [1, 3, 5],
    sessionErrors: [],
    streamErrors: [],
    goaway: null
  }, 'the verdict was read off the running node v26.12.1 binary');
  assert.deepStrictEqual(ours, {
    streamIds: [1, 3],
    sessionErrors: [{
      name: 'Error', code: 'ERR_HTTP2_SESSION_ERROR',
      message: 'HEADERS on an id below the highest one opened'
    }],
    streamErrors: [],
    goaway: { error: 1, last: 3 }
  }, 'h2lean: RFC 9113 5.1.1 refuses the reused id');
});

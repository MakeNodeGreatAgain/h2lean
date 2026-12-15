// A public server-session destroy() with a large body already in flight must still
// deliver its final GOAWAY. Measured against node v26.15.0 with a raw h2c client:
// GET /, 1 MiB response, destroy() called synchronously in the 'stream' handler
// leaves HEADERS, 4 DATA frames (65535 bytes) and GOAWAY(last=1, code=0), no RST.
// h2lean used to stage that GOAWAY behind the batch and drop it when _writePending
// purged the queue after _open went false. RFC 7540 6.8: endpoints SHOULD always
// send a GOAWAY before closing a connection.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const { SYNC_DESTROY_DROPS_QUEUED } = require('./node-version');
const net = require('node:net');
const http2 = require('node:http2');
const h2lean = require('../index');
const { listen, closeServer } = require('./diff-harness');

const PREFACE = Buffer.from('PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n');
const HEADERS_BLOCK = Buffer.concat([
  Buffer.from([0x82, 0x86, 0x84, 0x01, 9]), Buffer.from('localhost')
]);

function frame(type, flags, sid, payload = Buffer.alloc(0)) {
  const out = Buffer.allocUnsafe(9 + payload.length);
  out.writeUIntBE(payload.length, 0, 3);
  out[3] = type;
  out[4] = flags;
  out.writeUInt32BE(sid, 5);
  payload.copy(out, 9);
  return out;
}

// variant: { kind: 'sync'|'delay'|'endCb'|'writeCb', delay, size }
async function transcript(impl, variant) {
  const size = variant.size === undefined ? 1 << 20 : variant.size;
  let session = null;
  const server = impl.createServer();
  server.on('session', (s) => {
    session = s;
  });
  server.on('stream', (stream) => {
    stream.respond({ ':status': 200 });
    const body = Buffer.alloc(size, 0x61);
    const destroy = () => {
      try {
        session.destroy();
      } catch {
        // A session destroyed by the peer is already gone on one arm or the other;
        // the frames on the wire are what this test compares.
      }
    };
    if (variant.kind === 'endCb') {
      stream.end(body, destroy);
    } else if (variant.kind === 'writeCb') {
      stream.write(body, destroy);
      stream.end();
    } else {
      stream.end(body);
      if (variant.kind === 'sync') {
        destroy();
      } else {
        setTimeout(destroy, variant.delay);
      }
    }
  });
  server.on('error', () => {});

  const port = await listen(server);
  const sock = net.connect(port, '127.0.0.1');
  const seen = { headers: 0, dataFrames: 0, dataBytes: 0, goaways: [], resets: 0 };
  let buf = Buffer.alloc(0);
  let done = false;
  const result = new Promise((resolve) => {
    const finish = () => {
      if (done) {
        return;
      }
      done = true;
      clearTimeout(timer);
      resolve(seen);
    };
    const timer = setTimeout(finish, 500);
    sock.on('data', (chunk) => {
      buf = Buffer.concat([buf, chunk]);
      while (buf.length >= 9) {
        const len = buf.readUIntBE(0, 3);
        if (buf.length < 9 + len) {
          break;
        }
        const type = buf[3];
        const sid = buf.readUInt32BE(5) & 0x7fffffff;
        const payload = buf.subarray(9, 9 + len);
        if (type === 1) {
          seen.headers++;
        } else if (type === 0) {
          seen.dataFrames++;
          seen.dataBytes += len;
        } else if (type === 7) {
          seen.goaways.push(`last=${payload.readUInt32BE(0)} code=${payload.readUInt32BE(4)}`);
          // GOAWAY ends the connection: nothing follows it, so settle on the
          // terminal frame instead of waiting for the deadline.
          setTimeout(finish, 5);
        } else if (type === 3 && sid !== 0) {
          seen.resets++;
        }
        buf = buf.subarray(9 + len);
      }
    });
    sock.on('error', () => finish());
    sock.on('close', () => finish());
    sock.on('connect', () => {
      sock.write(PREFACE);
      sock.write(frame(4, 0, 0));
      sock.write(frame(1, 0x5, 1, HEADERS_BLOCK));
    });
  });
  try {
    return await result;
  } finally {
    sock.destroy();
    await closeServer(server);
  }
}

for (const variant of [
  { kind: 'sync' },
  { kind: 'delay', delay: 0 },
  { kind: 'delay', delay: 1 },
  { kind: 'delay', delay: 5 }
]) {
  test(`final GOAWAY survives destroy (${variant.kind}${variant.delay ?? ''})`, async () => {
    const node = await transcript(http2, variant);
    const FULL = {
      headers: 1, dataFrames: 4, dataBytes: 65535,
      goaways: ['last=1 code=0'], resets: 0
    };
    if (variant.kind === 'sync' && SYNC_DESTROY_DROPS_QUEUED) {
      // node 24.24.0's nghttp2 drops the queued HEADERS+DATA on a sync destroy inside the
      // in-flight batch and leaves only the GOAWAY (measured); 22 and 26 flush the queued
      // answer. h2lean keeps the 26 shape on every binary, so its expectation never moves.
      assert.deepStrictEqual(node, { ...FULL, headers: 0, dataFrames: 0, dataBytes: 0 });
      assert.deepStrictEqual(await transcript(h2lean, variant), FULL);
      return;
    }
    assert.deepStrictEqual(node, FULL);
    assert.deepStrictEqual(await transcript(h2lean, variant), node);
  });
}

for (const kind of ['endCb', 'writeCb']) {
  test(`destroy from the ${kind} callback sends one GOAWAY`, async () => {
    const variant = { kind, size: 1024 };
    const node = await transcript(http2, variant);
    assert.strictEqual(node.headers, 1);
    assert.strictEqual(node.dataBytes, 1024);
    assert.deepStrictEqual(node.goaways, ['last=1 code=0']);
    assert.strictEqual(node.resets, 0);
    const lean = await transcript(h2lean, variant);
    assert.strictEqual(lean.headers, 1);
    assert.strictEqual(lean.dataBytes, 1024);
    assert.deepStrictEqual(lean.goaways, ['last=1 code=0']);
    assert.strictEqual(lean.resets, 0);
  });
}

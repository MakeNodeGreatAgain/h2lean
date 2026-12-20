// An application that destroys the transport socket from its own
// 'secureConnection' listener must not have its HTTP/2 requests served. node
// v22.24.0/v24.24.0/v26.15.0 all refuse the frames buffered on that socket
// (measured live on each: 0 of n); h2lean used to attach a live session to it
// and process every buffered frame. Both arms pin node's measured verdict.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const { Duplex } = require('node:stream');
const http2 = require('node:http2');
const h2lean = require('../index');
const { Encoder } = require('../lib/hpack.js');
const certificates = require('./fixtures-tls');
const { listen, closeServer, request } = require('./diff-harness');

const PREFACE = Buffer.from('PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n');

function frame(type, flags, stream, payload) {
  const out = Buffer.allocUnsafe(9 + payload.length);
  out.writeUIntBE(payload.length, 0, 3);
  out[3] = type;
  out[4] = flags;
  out.writeUInt32BE(stream, 5);
  payload.copy(out, 9);
  return out;
}

function requests(n) {
  const enc = new Encoder(4096);
  const scratch = Buffer.alloc(4096);
  const parts = [PREFACE, frame(4, 0, 0, Buffer.alloc(0))];
  for (let i = 0; i < n; i++) {
    let off = 0;
    for (const [name, value] of [
      [':method', 'GET'], [':scheme', 'https'], [':path', '/'], [':authority', 'localhost']
    ]) {
      off = enc.write(scratch, off, name, value, false);
    }
    parts.push(frame(1, 0x5, 1 + 2 * i, scratch.subarray(0, off)));
  }
  return Buffer.concat(parts);
}

async function refused(serverLib, n) {
  let served = 0;
  const server = serverLib.createSecureServer({}, (req, res) => {
    served++;
    res.end('ok');
  });
  await listen(server);
  // The destroyed socket still holds the peer's frames: the refusal is at the
  // transport, before any protocol session may be attached to them.
  const socket = new Duplex({
    read() {},
    write(chunk, encoding, cb) {
      cb();
    }
  });
  socket.alpnProtocol = 'h2';
  socket.encrypted = true;
  Object.defineProperty(socket, 'destroyed', { value: true, configurable: true });
  server.emit('secureConnection', socket);
  socket.push(requests(n));
  await new Promise((resolve) => setTimeout(resolve, 100));
  await closeServer(server);
  return served;
}

// Node refuses the buffered frames at the transport on the pinned binaries
// (v22.24.0/v24.24.0/v26.15.0, one probe, n=2 and n=3): none served.
test('a destroyed secureConnection socket serves no requests', async () => {
  for (const n of [2, 3]) {
    assert.strictEqual(await refused(h2lean, n), 0);
    assert.strictEqual(await refused(http2, n), 0);
  }
});

test('a live TLS client still reaches a secure server session', async () => {
  const { key, cert } = certificates();
  const events = [];
  const server = h2lean.createSecureServer({ key, cert }, (req, res) => {
    events.push('request');
    res.end('ok');
  });
  server.on('session', () => {
    events.push('session');
  });
  const port = await listen(server);
  const client = http2.connect(`https://127.0.0.1:${port}`, { rejectUnauthorized: false });
  client.on('error', () => {});
  try {
    const res = await request(client, { ':path': '/' });
    assert.strictEqual(res.body, 'ok');
    assert.deepStrictEqual(events, ['session', 'request']);
  } finally {
    client.destroy();
    await closeServer(server);
  }
});

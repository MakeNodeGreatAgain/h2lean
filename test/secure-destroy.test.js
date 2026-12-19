// An application that destroys the transport socket from its own
// 'secureConnection' listener must not have its HTTP/2 requests served. node
// v26.15.0 delivers none of them; h2lean used to attach a live session to the
// destroyed socket and process every frame the peer had buffered on it. Host
// node v22.23.5/v24.23.0 still deliver the buffered frames there (measured
// live on both: n of n served), so the node arm's pinned value is per node
// version while h2lean pins the v26.15.0 verdict on every version (entry 54
// in DIVERGENCES.md).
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

// node v26.15.0 refuses the buffered frames at the transport; node
// v22.23.5/v24.23.0 serve every buffered request (measured live on both, one
// probe, one session: n of n).
const NODE_REFUSES = Number(process.versions.node.split('.')[0]) >= 26;

test('a destroyed secureConnection socket serves no requests', async () => {
  for (const n of [2, 3]) {
    // h2lean pins the v26.15.0 verdict on every node version; the host node's
    // own value is pinned per version (22/24 serve n of n, 26+ serves 0).
    assert.strictEqual(await refused(h2lean, n), 0);
    assert.strictEqual(await refused(http2, n), NODE_REFUSES ? 0 : n);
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

// A client that listens for 'response' gets a fresh rawHeaders array on every
// answer, even when the decoded block is a shape-cache hit: mutating one
// response's third event argument must not change a later response's fields.
// h2lean's shape cache holds one flat array per header shape, so a hit needs a
// copy for that argument. The copy is made only when a listener exists
// (lib/client/Http2ClientSession.js _processBlock), so a body-only client pays
// nothing. The raw server sends byte-identical HEADERS on every stream so the
// cache hit is guaranteed; the expectation is measured off a live v26.12.1 client.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const net = require('node:net');
const http2 = require('node:http2');
const h2lean = require('../../index');
const f = require('../../lib/frames');

function frame(type, flags, sid, payload) {
  const head = Buffer.alloc(f.HEADER_LEN);
  f.writeHeader(head, 0, payload.length, type, flags, sid);
  return Buffer.concat([head, payload]);
}

// :status 200 (indexed) plus one literal x-probe: v1 -- fixed bytes, so every
// answer is the same HPACK block at the same table state.
const name = Buffer.from('x-probe');
const value = Buffer.from('v1');
const BLOCK = Buffer.concat([
  Buffer.from([0x88, 0x00, name.length]), name, Buffer.from([value.length]), value
]);

function rawServer() {
  return new Promise((resolve) => {
    const sockets = [];
    const srv = net.createServer((sock) => {
      sockets.push(sock);
      sock.on('error', () => {});
      sock.write(frame(f.SETTINGS, 0, 0, Buffer.alloc(0)));
      let preface = false;
      sock.on('data', (d) => {
        if (!preface) {
          if (d.length < f.PREFACE_LEN) {
            return;
          }
          preface = true;
          d = d.subarray(f.PREFACE_LEN);
        }
        let off = 0;
        while (off + f.HEADER_LEN <= d.length) {
          const len = (d[off] << 16) | (d[off + 1] << 8) | d[off + 2];
          const type = d[off + 3];
          if (off + f.HEADER_LEN + len > d.length) {
            break;
          }
          const sid = d.readUInt32BE(off + 5) & 0x7fffffff;
          off += f.HEADER_LEN + len;
          if (type === f.HEADERS) {
            sock.write(frame(f.HEADERS, f.F_END_STREAM | f.F_END_HEADERS, sid, BLOCK));
          }
        }
      });
    });
    srv.listen(0, '127.0.0.1', () => resolve({ srv, sockets }));
  });
}

function withTimeout(promise, label) {
  let timer;
  const guard = new Promise((_, reject) => {
    timer = setTimeout(() => reject(new Error(`timeout: ${label}`)), 6000);
  });
  return Promise.race([promise, guard]).finally(() => clearTimeout(timer));
}

async function arm(lib) {
  const seen = [];
  const { srv, sockets } = await rawServer();
  let client;
  try {
    client = lib.connect(`http://127.0.0.1:${srv.address().port}`);
    client.on('error', () => {});
    for (let n = 1; n <= 3; n++) {
      await withTimeout(new Promise((resolve, reject) => {
        const req = client.request({ ':path': '/' });
        req.on('error', reject);
        req.on('response', (headers, flags, rawHeaders) => {
          if (!Array.isArray(rawHeaders)) {
            seen.push(`r${n}:NO-RAW`);
            return;
          }
          const i = rawHeaders.indexOf('x-probe');
          seen.push(`r${n}:${rawHeaders[i + 1]}`);
          rawHeaders[i + 1] = 'MUTATED';
        });
        req.resume();
        req.on('end', resolve);
      }), `ownership-${n}`);
    }
    return seen;
  } finally {
    if (client) {
      client.destroy();
    }
    for (const s of sockets) {
      s.destroy();
    }
    await new Promise((resolve) => srv.close(resolve));
  }
}

const NODE = ['r1:v1', 'r2:v1', 'r3:v1'];

test('upstream rawHeaders ownership: a shape hit gets its own array per response', async () => {
  const native = await arm(http2);
  const ours = await arm(h2lean);
  assert.deepStrictEqual(native, NODE);
  assert.deepStrictEqual(ours, NODE);
});

// A client upload whose stream window is smaller than one chunk: the first chunk is
// parked in _pending, the rest accumulate in the write queue while the transport is
// stalled on credit, and every queued write carries its own completion callback.
//
// The pairing is the property under test. A chunk and the callback that belongs to it
// travel through the queue together, so a WINDOW_UPDATE that releases one chunk at a
// time settles exactly one callback, in write order, and the bytes the peer receives
// are the bytes the application handed over. The peer here is a raw socket that
// advertises an eight-octet initial stream window and grants it back one frame at a
// time: a server that simply stopped reading would stall the upload for good, while
// a window measured in octets makes the queue depth deterministic.
//
// Not a differential: node's client keeps its write queue inside nghttp2, so there is
// no JS queue to compare against. The assertions pin the observable contract (callback
// order and the body on the wire), plus the getter that reads the queued bytes.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const net = require('node:net');
const { once } = require('node:events');
const h2lean = require('../../index');
const f = require('../../lib/frames');

function frame(type, flags, sid, payload) {
  const len = payload === null ? 0 : payload.length;
  const head = Buffer.allocUnsafe(f.HEADER_LEN);
  f.writeHeader(head, 0, len, type, flags, sid);
  return len === 0 ? head : Buffer.concat([head, payload]);
}

// A peer with a stream window of `window` octets. It answers the completed upload
// with :status 200, and grants the window back one observed DATA frame at a time.
async function stalledWindow(window, run) {
  const settings = Buffer.alloc(f.HEADER_LEN + 6);
  f.writeHeader(settings, 0, 6, f.SETTINGS, 0, 0);
  settings.writeUInt16BE(4, f.HEADER_LEN); // SETTINGS_INITIAL_WINDOW_SIZE
  settings.writeUInt32BE(window, f.HEADER_LEN + 2);

  const sockets = [];
  const body = [];
  let finish;
  let fail;
  const done = new Promise((resolve, reject) => {
    finish = resolve; fail = reject;
  });
  const srv = net.createServer((sock) => {
    sockets.push(sock);
    sock.on('error', () => {});
    sock.write(settings);
    let buf = Buffer.alloc(0);
    let preface = true;
    sock.on('data', (d) => {
      buf = Buffer.concat([buf, d]);
      if (preface) {
        if (buf.length < f.PREFACE_LEN) {
          return;
        }
        buf = buf.subarray(f.PREFACE_LEN);
        preface = false;
      }
      let off = 0;
      while (off + f.HEADER_LEN <= buf.length) {
        const len = (buf[off] << 16) | (buf[off + 1] << 8) | buf[off + 2];
        if (off + f.HEADER_LEN + len > buf.length) {
          break;
        }
        const type = buf[off + 3];
        const flags = buf[off + 4];
        const sid = buf.readUInt32BE(off + 5) & 0x7fffffff;
        const payload = buf.subarray(off + f.HEADER_LEN, off + f.HEADER_LEN + len);
        off += f.HEADER_LEN + len;
        if (type !== f.DATA || sid !== 1) {
          continue;
        }
        body.push(Buffer.from(payload));
        if ((flags & f.F_END_STREAM) !== 0) {
          sock.write(frame(f.HEADERS, f.F_END_HEADERS | f.F_END_STREAM, 1,
            Buffer.from([0x88])));
          finish();
        } else {
          const inc = Buffer.alloc(4);
          inc.writeUInt32BE(window, 0);
          setTimeout(() => {
            if (!sock.destroyed) {
              sock.write(frame(f.WINDOW_UPDATE, 0, 1, inc));
            }
          }, 5);
        }
      }
      buf = buf.subarray(off);
    });
  });
  await new Promise((resolve) => srv.listen(0, '127.0.0.1', resolve));
  const client = h2lean.connect(`http://127.0.0.1:${srv.address().port}`);
  client.on('error', () => {});
  const deadline = setTimeout(() => {
    fail(new Error('the client upload never reached the peer'));
    client.destroy();
  }, 5000);
  try {
    // The small window has to be applied before the request opens the stream.
    await once(client, 'remoteSettings');
    await run(client);
    await done;
  } finally {
    clearTimeout(deadline);
    client.destroy();
    for (const sock of sockets) {
      sock.destroy();
    }
    await new Promise((resolve) => srv.close(resolve));
  }
  return Buffer.concat(body);
}

test('backpressured writes settle each chunk\'s callback in order', async () => {
  const chunks = [0, 1, 2, 3, 4, 5].map((i) => Buffer.alloc(12, 0x61 + i));
  const fired = [];
  const body = await stalledWindow(8, async (client) => {
    const req = client.request({ ':method': 'POST', ':path': '/backpressure' },
      { endStream: false });
    const responseEnd = new Promise((resolve, reject) => {
      req.on('end', resolve);
      req.on('error', reject);
    });
    req.on('response', () => {});
    for (let i = 0; i < chunks.length; i++) {
      req.write(chunks[i], () => {
        fired.push(i);
      });
    }
    assert.strictEqual(req.writableLength, (chunks.length - 1) * chunks[0].length,
      'the queue must still hold the writes behind the parked first chunk');
    req.end();
    await responseEnd;
  });
  assert.deepStrictEqual(fired, [0, 1, 2, 3, 4, 5],
    'every write callback must fire once, in write order');
  assert.deepStrictEqual(body, Buffer.concat(chunks), 'the peer must receive every octet');
});

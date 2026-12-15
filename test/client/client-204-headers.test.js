// The response object node hands to a client's 'response' event drops a 204's
// content-length of 0. Measured on node v26.15.0 against a raw HTTP/2 peer:
// 204 with CL=0 (GET and HEAD) -> { ':status': 204 }, no content-length key;
// 204 without CL -> the same; 304 with CL=0 -> content-length '0' stays;
// 200 with CL=0 -> content-length '0' stays. A nonzero CL on a 204 is refused
// before 'response' (already pinned in client-content-length-short.test.js).
// nghttp2_http.c:348-362 returns NGHTTP2_ERR_REMOVE_HTTP_HEADER for the 204 case;
// node's OnHeaderCallback (node_http2.cc:1155-1179) never sees the removed field.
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
// ':status' as a literal with the indexed name (static 8), then 'content-length'
// as a literal with the indexed name (static 28).
function headers(status, cl) {
  const s = Buffer.from(status, 'latin1');
  const out = [Buffer.from([0x08, s.length]), s];
  if (cl !== undefined) {
    const v = Buffer.from(cl, 'latin1');
    out.push(Buffer.from([0x1f, 0x0d, v.length]), v);
  }
  return Buffer.concat(out);
}
async function run(impl, shape) {
  const srv = net.createServer((sock) => {
    sock.on('error', () => {});
    sock.write(frame(f.SETTINGS, 0, 0, Buffer.alloc(0)));
    let preface = false;
    let rest = Buffer.alloc(0);
    sock.on('data', (d) => {
      rest = Buffer.concat([rest, d]);
      if (!preface) {
        if (rest.length < f.PREFACE_LEN) {
          return;
        }
        preface = true;
        rest = rest.subarray(f.PREFACE_LEN);
      }
      while (rest.length >= f.HEADER_LEN) {
        const len = (rest[0] << 16) | (rest[1] << 8) | rest[2];
        if (rest.length < f.HEADER_LEN + len) {
          break;
        }
        const type = rest[3];
        const flags = rest[4];
        rest = rest.subarray(f.HEADER_LEN + len);
        if (type === f.SETTINGS && !(flags & f.F_ACK)) {
          sock.write(frame(f.SETTINGS, f.F_ACK, 0, Buffer.alloc(0)));
        }
        if (type === f.HEADERS) {
          sock.write(frame(f.HEADERS, f.F_END_HEADERS | f.F_END_STREAM, 1,
            headers(shape.status, shape.cl)));
        }
      }
    });
  });
  await new Promise((resolve) => srv.listen(0, '127.0.0.1', resolve));
  const sockets = [];
  // The raw server's socket list is captured by wrapping its connection event.
  srv.on('connection', (s) => sockets.push(s));
  try {
    const sess = impl.connect(`http://127.0.0.1:${srv.address().port}`);
    sess.on('error', () => {});
    const req = sess.request({ ':path': '/', ':method': shape.method || 'GET' });
    const got = await new Promise((resolve) => {
      // node's object also carries a sensitiveHeaders symbol; only the visible
      // field names are the subject of this pin.
      req.on('response', (h) => resolve(Object.fromEntries(Object.entries(h))));
      req.on('error', (e) => resolve({ error: e.code }));
      setTimeout(() => resolve({ timeout: true }), 600);
    });
    sess.destroy();
    return got;
  } finally {
    for (const s of sockets) {
      s.destroy();
    }
    srv.close();
  }
}
const shapes = {
  '204-cl0': { status: '204', cl: '0' },
  '204-no-cl': { status: '204' },
  'head-204-cl0': { status: '204', cl: '0', method: 'HEAD' },
  '304-cl0': { status: '304', cl: '0' },
  '200-cl0': { status: '200', cl: '0' }
};
const expected = {
  '204-cl0': { ':status': 204 },
  '204-no-cl': { ':status': 204 },
  'head-204-cl0': { ':status': 204 },
  '304-cl0': { ':status': 304, 'content-length': '0' },
  '200-cl0': { ':status': 200, 'content-length': '0' }
};
test('a 204 drops its zero content-length from the client response object', async () => {
  for (const [name, shape] of Object.entries(shapes)) {
    const native = await run(http2, shape);
    assert.deepStrictEqual(native, expected[name], `node ${name}`);
    const ours = await run(h2lean, shape);
    assert.deepStrictEqual(ours, native, `h2lean ${name}`);
  }
});

// The client's HEAD exemption from the response content-length check is decided from the
// method submitted at request() time, not from the caller's headers object later on.
// node v26.15.0, measured against this raw peer and a live node server:
//  * request({ ':method': 'HEAD' }) then headers[':method'] = 'GET' before the response:
//    'response', 'end', 'close 0', no RST_STREAM — the response is still treated as HEAD.
//  * request({ ':method': 'GET' }) then headers[':method'] = 'HEAD' before the response:
//    'error ERR_HTTP2_STREAM_ERROR', 'close 1', RST_STREAM(PROTOCOL_ERROR) — still GET.
// In node's request() (internal/http2/core.js:1873-1922) the header list is normalised
// once and submitted at that call; the caller's object is only retained for sentHeaders.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const net = require('node:net');
const http2 = require('node:http2');
const h2lean = require('../../index');
const f = require('../../lib/frames');
const { Decoder } = require('../../lib/hpack');

// ':status: 200' as an indexed name (static 8), 'content-length: 100' as a literal
// with the indexed name. Hardcoded HPACK octets keep the peer independent of either
// stack under test.
const RESPONSE = Buffer.from([
  0x08, 0x03, 0x32, 0x30, 0x30,
  0x1f, 0x0d, 0x03, 0x31, 0x30, 0x30
]);

function frame(type, flags, sid, payload) {
  const head = Buffer.alloc(f.HEADER_LEN);
  f.writeHeader(head, 0, payload.length, type, flags, sid);
  return Buffer.concat([head, payload]);
}

function rawServer() {
  return new Promise((resolve) => {
    const sockets = [];
    const wire = [];
    const srv = net.createServer((sock) => {
      sockets.push(sock);
      sock.on('error', () => {});
      sock.write(frame(f.SETTINGS, 0, 0, Buffer.alloc(0)));
      let gotPreface = false;
      let answered = false;
      let rest = Buffer.alloc(0);
      const decoder = new Decoder();
      sock.on('data', (d) => {
        rest = Buffer.concat([rest, d]);
        if (!gotPreface) {
          if (rest.length < f.PREFACE_LEN) {
            return;
          }
          gotPreface = true;
          rest = rest.subarray(f.PREFACE_LEN);
        }
        let off = 0;
        while (off + f.HEADER_LEN <= rest.length) {
          const len = (rest[off] << 16) | (rest[off + 1] << 8) | rest[off + 2];
          const type = rest[off + 3];
          if (off + f.HEADER_LEN + len > rest.length) {
            break;
          }
          const payload = rest.subarray(off + f.HEADER_LEN, off + f.HEADER_LEN + len);
          off += f.HEADER_LEN + len;
          if (type === f.RST_STREAM) {
            wire.push(`rst ${payload.readUInt32BE(0)}`);
          } else if (type === f.HEADERS) {
            const fields = [];
            decoder.decode(payload, 0, payload.length, fields);
            for (let i = 0; i < fields.length; i += 2) {
              if (fields[i] === ':method') {
                wire.push(`method ${fields[i + 1]}`);
              }
            }
            if (!answered) {
              answered = true;
              sock.write(frame(f.HEADERS, f.F_END_HEADERS | f.F_END_STREAM, 1, RESPONSE));
            }
          }
        }
        rest = rest.subarray(off);
      });
    });
    srv.listen(0, '127.0.0.1', () => resolve({ srv, sockets, wire }));
  });
}

async function run(impl, method, mutateTo) {
  const { srv, sockets, wire } = await rawServer();
  try {
    const events = [];
    const sess = impl.connect(`http://127.0.0.1:${srv.address().port}`);
    sess.on('error', () => {});
    const headers = { ':path': '/', ':method': method };
    const req = sess.request(headers);
    // Mutation lands before the raw peer has sent any response frames.
    headers[':method'] = mutateTo;
    req.on('response', () => events.push('response'));
    req.on('data', (c) => events.push(`data ${c.length}`));
    req.on('end', () => events.push('end'));
    req.on('error', (e) => events.push(`error ${e.code}`));
    let closed = false;
    req.on('close', () => {
      closed = true;
      events.push(`close ${req.rstCode}`);
    });
    req.end();
    await new Promise((resolve) => {
      const tick = setInterval(() => {
        if (closed) {
          clearInterval(tick);
          // let the RST_STREAM land on the raw socket before reading the wire log
          setTimeout(resolve, 30);
        }
      }, 5);
      setTimeout(() => {
        clearInterval(tick);
        resolve();
      }, 600);
    });
    events.push(...wire);
    const out = events.slice();
    sess.destroy();
    return out;
  } finally {
    for (const s of sockets) {
      s.destroy();
    }
    srv.close();
  }
}

// node's transcripts, pinned from the raw peer, not from h2lean's behaviour.
const shapes = {
  headToGet: { method: 'HEAD', mutateTo: 'GET',
    expected: ['response', 'end', 'close 0', 'method HEAD'] },
  getToHead: { method: 'GET', mutateTo: 'HEAD',
    expected: ['error ERR_HTTP2_STREAM_ERROR', 'close 1', 'method GET', 'rst 1'] }
};

test('HEAD response handling uses the request()-time method, not later mutations', async () => {
  for (const [name, shape] of Object.entries(shapes)) {
    const native = await run(http2, shape.method, shape.mutateTo);
    assert.deepStrictEqual(native, shape.expected, `node ${name}`);
    const ours = await run(h2lean, shape.method, shape.mutateTo);
    assert.deepStrictEqual(ours, native, `h2lean ${name}`);
  }
});

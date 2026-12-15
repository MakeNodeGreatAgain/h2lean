// A response body shorter than its content-length promise, tested on the client with a
// raw peer so the exact wire shape is under the test's control. node's verdict, measured
// v26.15.0 against both this raw peer and a live node server:
//  * END_STREAM on DATA after the short body: 'response' and the bytes arrive, then
//    ERR_HTTP2_STREAM_ERROR with NGHTTP2_PROTOCOL_ERROR and no 'end'; the client sends
//    RST_STREAM(PROTOCOL_ERROR) and its stream reports rstCode 1. The session stays up.
//  * END_STREAM on the response HEADERS with the promise unmet: no 'response' at all,
//    just error and close. The same per-stream code on the wire.
// A matching body ends cleanly on both stacks. The sending half is not checked by node
// (a node server happily sends the short answer), so the server role is not in scope here.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const net = require('node:net');
const http2 = require('node:http2');
const h2lean = require('../../index');
const f = require('../../lib/frames');

// :status 200 (static 8) then a literal 'content-length' (static 28) with a two-digit
// value. Hardcoded HPACK octets keep the peer independent of either stack under test.
function responseHeaders(value) {
  const v = Buffer.from(value, 'latin1');
  return Buffer.concat([Buffer.from([0x88, 0x1f, 0x0d, v.length]), v]);
}

function frame(type, flags, sid, payload) {
  const head = Buffer.alloc(f.HEADER_LEN);
  f.writeHeader(head, 0, payload.length, type, flags, sid);
  return Buffer.concat([head, payload]);
}

// answer() is the peer's whole response; rst codes the client sends back are recorded.
function answer(shape) {
  const h = frame(f.HEADERS, f.F_END_HEADERS | (shape.headersEnd ? f.F_END_STREAM : 0),
    1, responseHeaders(shape.cl));
  if (shape.headersEnd) {
    return [h];
  }
  const body = Buffer.from(shape.body, 'latin1');
  return [h, frame(f.DATA, f.F_END_STREAM, 1, body)];
}

function rawServer(frames) {
  return new Promise((resolve) => {
    const sockets = [];
    const rst = [];
    const srv = net.createServer((sock) => {
      sockets.push(sock);
      sock.on('error', () => {});
      sock.write(frame(f.SETTINGS, 0, 0, Buffer.alloc(0)));
      let gotPreface = false;
      let rest = Buffer.alloc(0);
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
          if (type === f.RST_STREAM) {
            rst.push(rest.readUInt32BE(off + f.HEADER_LEN));
          }
          off += f.HEADER_LEN + len;
          if (type === f.HEADERS) {
            for (const af of frames) {
              sock.write(af);
            }
          }
        }
        rest = rest.subarray(off);
      });
    });
    srv.listen(0, '127.0.0.1', () => resolve({ srv, sockets, rst }));
  });
}

async function run(impl, shape) {
  const { srv, sockets, rst } = await rawServer(answer(shape));
  try {
    const events = [];
    const sess = impl.connect(`http://127.0.0.1:${srv.address().port}`);
    sess.on('error', () => {});
    const req = sess.request({ ':path': '/' });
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
    sess.destroy();
    for (const code of rst) {
      events.push(`wire rst ${code}`);
    }
    return events;
  } finally {
    for (const s of sockets) {
      s.destroy();
    }
    srv.close();
  }
}

// node's measured transcripts, pinned from the raw peer, not from h2lean's behaviour.
const expected = {
  short: ['response', 'data 5', 'error ERR_HTTP2_STREAM_ERROR', 'close 1',
    'wire rst 1'],
  headersEnd: ['error ERR_HTTP2_STREAM_ERROR', 'close 1', 'wire rst 1'],
  match: ['response', 'data 5', 'end', 'close 0']
};

test('a short body is a per-stream protocol error on the client', async () => {
  for (const [name, shape] of Object.entries({
    short: { cl: '10', body: '12345' },
    headersEnd: { cl: '10', headersEnd: true },
    match: { cl: '5', body: '12345' }
  })) {
    const native = await run(http2, shape);
    assert.deepStrictEqual(native, expected[name], `node ${name}`);
    const ours = await run(h2lean, shape);
    assert.deepStrictEqual(ours, native, `h2lean ${name}`);
  }
});

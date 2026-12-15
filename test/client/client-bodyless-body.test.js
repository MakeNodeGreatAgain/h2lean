// A body on a response that carries none: 304 and 204 (and non-final 1xx) are bodyless in
// nghttp2_http.c expect_response_body(). node v26.15.0, measured against this raw peer:
//  * 304 with any DATA, 204 with content-length 0 or absent plus DATA: the stream first emits
//    'response', then ERR_HTTP2_ERROR "Protocol error" and close with rstCode 2; the session
//    errors and closes, the peer sees GOAWAY(INTERNAL_ERROR) and no RST_STREAM, and no 'data'
//    or 'end' reaches the app. The verdict lands on the first DATA frame, before END_STREAM.
//  * 204 with a nonzero content-length: nghttp2_http.c rejects the HEADERS block itself
//    (NGHTTP2_ERR_HTTP_HEADER), so there is no 'response'; the stream errors with
//    ERR_HTTP2_STREAM_ERROR and rstCode 1, RST_STREAM(PROTOCOL_ERROR) goes on the wire and the
//    session stays alive.
//  * A bodyless response with no DATA ends cleanly. The sending half is not checked by node,
//    so the server role is not in scope here.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const net = require('node:net');
const http2 = require('node:http2');
const h2lean = require('../../index');
const f = require('../../lib/frames');

// :status as a literal with the indexed name (static 8), content-length with indexed name 28.
// Hardcoded HPACK octets keep the peer independent of either stack under test.
function responseHeaders(status, cl) {
  const s = Buffer.from(status, 'latin1');
  const out = [Buffer.from([0x08, s.length]), s];
  if (cl !== undefined) {
    const v = Buffer.from(cl, 'latin1');
    out.push(Buffer.from([0x1f, 0x0d, v.length]), v);
  }
  return Buffer.concat(out);
}

function frame(type, flags, sid, payload) {
  const head = Buffer.alloc(f.HEADER_LEN);
  f.writeHeader(head, 0, payload.length, type, flags, sid);
  return Buffer.concat([head, payload]);
}

function answer(shape) {
  const headersEnd = shape.body === undefined;
  const out = [frame(f.HEADERS,
    f.F_END_HEADERS | (headersEnd ? f.F_END_STREAM : 0), 1,
    responseHeaders(shape.status || '200', shape.cl))];
  if (!headersEnd) {
    out.push(frame(f.DATA, shape.dataEnd === false ? 0 : f.F_END_STREAM, 1,
      Buffer.from(shape.body, 'latin1')));
  }
  return out;
}

function rawServer(frames) {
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
            wire.push(`rst ${rest.readUInt32BE(off + f.HEADER_LEN)}`);
          } else if (type === f.GOAWAY && len >= 8) {
            wire.push(`goaway ${rest.readUInt32BE(off + f.HEADER_LEN + 4)}`);
          }
          off += f.HEADER_LEN + len;
          if (type === f.HEADERS && !answered) {
            answered = true;
            for (const af of frames) {
              sock.write(af);
            }
          }
        }
        rest = rest.subarray(off);
      });
    });
    srv.listen(0, '127.0.0.1', () => resolve({ srv, sockets, wire }));
  });
}

async function run(impl, shape) {
  const { srv, sockets, wire } = await rawServer(answer(shape));
  try {
    const events = [];
    const sess = impl.connect(`http://127.0.0.1:${srv.address().port}`);
    sess.on('error', (e) => events.push(`session.error ${e.code}`));
    sess.on('close', () => events.push('session.close'));
    const req = sess.request({ ':path': '/', ':method': 'GET' });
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
          // let the session error and the terminal frames settle before the snapshot
          setTimeout(resolve, 40);
        }
      }, 5);
      setTimeout(() => {
        clearInterval(tick);
        resolve();
      }, 600);
    });
    events.push(`alive ${!sess.destroyed}`);
    for (const w of wire) {
      events.push(`wire ${w}`);
    }
    // Snapshot before teardown: the probe's own destroy() closes a surviving session a tick
    // later, and that event must not mutate the transcript already returned.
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
  notModifiedBody: { status: '304', cl: '5', body: 'hello' },
  notModifiedBodyNoEos: { status: '304', cl: '5', body: 'hello', dataEnd: false },
  notModifiedNoCl: { status: '304', body: 'hello' },
  noContentCl: { status: '204', cl: '5', body: 'hello' },
  noContentNoCl: { status: '204', body: 'hello' },
  notModifiedNoBody: { status: '304', cl: '5' }
};
const expected = {
  notModifiedBody: ['response', 'error ERR_HTTP2_ERROR', 'close 2',
    'session.error ERR_HTTP2_ERROR', 'session.close', 'alive false', 'wire goaway 2'],
  notModifiedBodyNoEos: ['response', 'error ERR_HTTP2_ERROR', 'close 2',
    'session.error ERR_HTTP2_ERROR', 'session.close', 'alive false', 'wire goaway 2'],
  notModifiedNoCl: ['response', 'error ERR_HTTP2_ERROR', 'close 2',
    'session.error ERR_HTTP2_ERROR', 'session.close', 'alive false', 'wire goaway 2'],
  noContentCl: ['error ERR_HTTP2_STREAM_ERROR', 'close 1', 'alive true', 'wire rst 1'],
  noContentNoCl: ['response', 'error ERR_HTTP2_ERROR', 'close 2',
    'session.error ERR_HTTP2_ERROR', 'session.close', 'alive false', 'wire goaway 2'],
  notModifiedNoBody: ['response', 'end', 'close 0', 'alive true']
};

test('a body on a bodyless response is refused on the client receive path', async () => {
  for (const [name, shape] of Object.entries(shapes)) {
    const native = await run(http2, shape);
    assert.deepStrictEqual(native, expected[name], `node ${name}`);
    const ours = await run(h2lean, shape);
    assert.deepStrictEqual(ours, native, `h2lean ${name}`);
  }
});

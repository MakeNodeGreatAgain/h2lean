// Inbound 1xx blocks node refuses in nghttp2, before it emits any stream event.
// http_response_on_header (nghttp2_http.c) rejects :status 101 outright; a 1xx block
// carrying END_STREAM fails nghttp2_http_on_remote_end_stream after
// on_response_headers marked the stream EXPECT_FINAL_RESPONSE. node's observable
// transcript in both cases is the same per-stream one, read off the live v26.15.0
// binary with the raw peer below: no headers/continue/response/end, then
// stream.error ERR_HTTP2_STREAM_ERROR "Stream closed with error code
// NGHTTP2_PROTOCOL_ERROR", stream.close rstCode=1, RST_STREAM(1) on the wire,
// session still up (no GOAWAY from the refusal).
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const net = require('node:net');
const http2 = require('node:http2');
const h2lean = require('../../index');
const f = require('../../lib/frames');

// HPACK: :status values as literals with indexed name 8; :status 200 as static 8.
const STATUS100 = Buffer.from([0x18, 3, 0x31, 0x30, 0x30]);
const STATUS101 = Buffer.from([0x18, 3, 0x31, 0x30, 0x31]);
const STATUS103 = Buffer.from([0x18, 3, 0x31, 0x30, 0x33]);
const STATUS200 = Buffer.from([0x88]);
function frame(type, flags, sid, payload) {
  const head = Buffer.alloc(f.HEADER_LEN);
  f.writeHeader(head, 0, payload.length, type, flags, sid);
  return Buffer.concat([head, payload]);
}
function info(statusBlock, end) {
  return frame(f.HEADERS, f.F_END_HEADERS | (end ? f.F_END_STREAM : 0), 1, statusBlock);
}
function info103(end) {
  const name = Buffer.from('link', 'latin1');
  const value = Buffer.from('</s.css>; rel=preload', 'latin1');
  const link = Buffer.concat([Buffer.from([0, name.length]), name,
    Buffer.from([value.length]), value]);
  return info(Buffer.concat([STATUS103, link]), end);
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
          const sid = rest.readUInt32BE(off + 5) & 0x7fffffff;
          const p = off + f.HEADER_LEN;
          if (type === f.RST_STREAM && len >= 4) {
            wire.push(`rst sid=${sid} code=${rest.readUInt32BE(p)}`);
          } else if (type === f.GOAWAY && len >= 8) {
            wire.push(`goaway code=${rest.readUInt32BE(p + 4)} last=${rest.readUInt32BE(p)}`);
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

async function run(impl, frames) {
  const { srv, sockets, wire } = await rawServer(frames);
  try {
    const events = [];
    const sess = impl.connect(`http://127.0.0.1:${srv.address().port}`);
    sess.on('error', (e) => events.push(`session.error ${e.code} ${JSON.stringify(e.message)}`));
    sess.on('close', () => events.push('session.close'));
    const req = sess.request({ ':path': '/', ':method': 'GET' });
    for (const ev of ['headers', 'continue', 'information', 'response', 'end']) {
      req.on(ev, (...args) => events.push(`${ev} argc=${args.length}`));
    }
    req.on('data', (d) => events.push(`data ${JSON.stringify(d.toString('latin1'))}`));
    req.on('error', (e) => events.push(`error ${e.code} ${JSON.stringify(e.message)}`));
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
          // let the terminal frames settle before the snapshot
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

// node v26.15.0, measured with the raw peer above (scenario d of the 1xx probe).
const refusal = [
  'error ERR_HTTP2_STREAM_ERROR "Stream closed with error code NGHTTP2_PROTOCOL_ERROR"',
  'close 1', 'alive true', 'wire rst sid=1 code=1'
];

test(':status 101 on client reception is refused before any event', async () => {
  const frames = [info(STATUS101, false), info(STATUS200, true)];
  assert.deepStrictEqual(await run(http2, frames), refusal, 'node');
  assert.deepStrictEqual(await run(h2lean, frames), refusal, 'h2lean');
});

// node v26.15.0, measured with the raw peer above (scenarios f and e' of the probe):
// an informational block carrying END_STREAM is refused with the same per-stream
// transcript, whether or not it carries other fields.
test('a 1xx block with END_STREAM is refused before any event', async () => {
  const shapes = [
    ['100', [info(STATUS100, true)]],
    ['103', [info103(true)]]
  ];
  for (const [name, frames] of shapes) {
    assert.deepStrictEqual(await run(http2, frames), refusal, `node ${name}`);
    assert.deepStrictEqual(await run(h2lean, frames), refusal, `h2lean ${name}`);
  }
});

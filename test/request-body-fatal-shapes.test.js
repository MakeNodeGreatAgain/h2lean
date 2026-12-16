// Raw-peer transcripts for three inbound request shapes, measured on node v26.15.0.
//  * a body shorter than its content-length: node reports ERR_HTTP2_STREAM_ERROR
//    "Stream closed with error code NGHTTP2_PROTOCOL_ERROR" before 'close';
//  * a body past the promise: GOAWAY(INTERNAL_ERROR) with no debug data and
//    NghttpError(-505) ERR_HTTP2_ERROR "Protocol error" on stream and session,
//    stream.error -> stream.close -> session.error;
//  * HEADERS|END_STREAM followed by DATA in the same write: only
//    GOAWAY(STREAM_CLOSED) with nghttp2_session.c:5325's debug string, no
//    RST_STREAM and no staged answer, with the same NghttpError on both objects.
// The session-level fatal reports the session error AFTER the stream events
// (node_http2.cc:2174-2184 throws it from SendPendingData, closeSession destroys the
// streams first): every transcript is pinned in order.
// Sources: nghttp2_http.c:521-530/537-548, nghttp2_session.c:5325/5342-5354,
// node_http2.cc:1050-1077/1227-1279/2174-2184, internal/http2/core.js:912-915/2621,
// internal/http2/util.js:873-880, internal/errors.js:1346.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const net = require('node:net');
const http2 = require('node:http2');
const h2lean = require('../index');
const f = require('../lib/frames');
function frame(type, flags, sid, payload) {
  const head = Buffer.alloc(f.HEADER_LEN);
  f.writeHeader(head, 0, payload.length, type, flags, sid);
  return Buffer.concat([head, payload]);
}
function litField(name, value) {
  const n = Buffer.from(name, 'latin1');
  const v = Buffer.from(value, 'latin1');
  return Buffer.concat([Buffer.from([0x00, n.length]), n, Buffer.from([v.length]), v]);
}
const REQ = Buffer.concat([
  Buffer.from([0x82, 0x86, 0x84]), litField(':authority', 'localhost')
]);
function describe(f0) {
  if (f0.type === f.GOAWAY && f0.payload.length >= 8) {
    const code = f0.payload.readUInt32BE(4);
    const debug = f0.payload.subarray(8).toString('latin1');
    return `goaway ${code}${debug ? ` debug=${JSON.stringify(debug)}` : ''}`;
  }
  if (f0.type === f.RST_STREAM && f0.payload.length >= 4) {
    return `rst ${f0.payload.readUInt32BE(0)}`;
  }
  return `frame ${f0.type} eos=${!!(f0.flags & f.F_END_STREAM)}`;
}
const CASES = {
  short: { cl: 5, headEos: false, frames: [frame(f.DATA, f.F_END_STREAM, 1, Buffer.from('hh'))] },
  overlong: {
    cl: 5,
    headEos: false,
    // The crossing frame in a later write: in one write node also resets the
    // stream before the fatal GOAWAY, a different transcript.
    delay: 120,
    frames: [frame(f.DATA, 0, 1, Buffer.from('hhhhh'))],
    later: [frame(f.DATA, 0, 1, Buffer.from('xy'))]
  },
  'headers-eos-data-cl': {
    cl: 5,
    headEos: true,
    frames: [frame(f.DATA, f.F_END_STREAM, 1, Buffer.from('hhhhh'))]
  },
  'headers-eos-data-nocl': {
    cl: null,
    headEos: true,
    frames: [frame(f.DATA, f.F_END_STREAM, 1, Buffer.from('hhhhh'))]
  }
};
let client;
function run(impl, c, cb) {
  const events = [];
  const wire = [];
  let done = false;
  const timers = [];
  const finish = () => {
    if (done) {
      return;
    }
    done = true;
    // Snapshot before teardown: destroying the client can add a session 'close'
    // on one stack but not the other, which is not part of these transcripts.
    const result = { events: events.slice(), wire: wire.slice() };
    timers.forEach(clearTimeout);
    try {
      client.destroy();
    } catch {
      // The deadline can fire before connect(), leaving no socket to close.
    }
    try {
      srv.close(() => cb(result));
    } catch {
      cb(result);
    }
  };
  timers.push(setTimeout(finish, 450));
  const srv = impl.createServer();
  srv.on('stream', (st, headers) => {
    events.push(`server.stream cl=${headers['content-length']}`);
    st.on('data', (d) => events.push(`stream.data ${d.length}`));
    st.on('end', () => events.push('stream.end'));
    st.on('aborted', () => events.push('stream.aborted'));
    st.on('error', (e) => events.push(`stream.error ${e.code}/${e.errno}/${e.message}`));
    st.on('close', () => events.push(`stream.close ${st.rstCode}`));
    st.respond({ ':status': 200 });
    st.end('ok');
    events.push('handler answered');
  });
  srv.on('session', (sess) => {
    sess.on('error', (e) => events.push(`session.error ${e.code}/${e.errno}/${e.message}`));
    sess.on('goaway', (code, last, debug) => events.push(`session.goaway ${code}/${JSON.stringify(debug)}`));
    sess.on('close', () => events.push('session.close'));
  });
  srv.listen(0, '127.0.0.1', () => {
    client = net.connect(srv.address().port, '127.0.0.1', () => {
      client.write(Buffer.concat([f.PREFACE, frame(f.SETTINGS, 0, 0, Buffer.alloc(0))]));
      let head = REQ;
      if (c.cl !== null) {
        head = Buffer.concat([head, litField('content-length', String(c.cl))]);
      }
      const first = frame(f.HEADERS, f.F_END_HEADERS | (c.headEos ? f.F_END_STREAM : 0), 1, head);
      if (c.delay === undefined) {
        client.write(Buffer.concat([first, ...c.frames]));
      } else {
        client.write(Buffer.concat([first, ...c.frames]));
        timers.push(setTimeout(() => {
          if (!client.destroyed) {
            for (const af of c.later) {
              client.write(af);
            }
          }
        }, c.delay));
      }
    });
    client.on('error', () => {});
    let acc = Buffer.alloc(0);
    client.on('data', (d) => {
      acc = Buffer.concat([acc, d]);
      while (acc.length >= f.HEADER_LEN) {
        const len = (acc[0] << 16) | (acc[1] << 8) | acc[2];
        if (acc.length < f.HEADER_LEN + len) {
          break;
        }
        const type = acc[3];
        const flags = acc[4];
        const payload = acc.subarray(f.HEADER_LEN, f.HEADER_LEN + len);
        acc = acc.subarray(f.HEADER_LEN + len);
        if (type === f.SETTINGS && !(flags & f.F_ACK)) {
          client.write(frame(f.SETTINGS, f.F_ACK, 0, Buffer.alloc(0)));
        }
        if (type === f.GOAWAY || type === f.RST_STREAM || type === f.HEADERS) {
          wire.push(describe({ type, flags, payload }));
        }
        if (type === f.GOAWAY) {
          setTimeout(finish, 30);
        }
      }
    });
  });
}
test('a short request body names the reset code in node\'s stream error', async () => {
  const node = await new Promise((res) => run(http2, CASES.short, res));
  assert.deepStrictEqual(node.events, [
    'server.stream cl=5', 'handler answered', 'stream.data 2',
    'stream.error ERR_HTTP2_STREAM_ERROR/undefined/Stream closed with error code NGHTTP2_PROTOCOL_ERROR',
    'stream.close 1'
  ]);
  assert.deepStrictEqual(node.wire, ['rst 1']);
  const ours = await new Promise((res) => run(h2lean, CASES.short, res));
  assert.deepStrictEqual(ours, node);
});
test('a body past content-length reports node\'s protocol error on both objects', async () => {
  const node = await new Promise((res) => run(http2, CASES.overlong, res));
  const error = 'ERR_HTTP2_ERROR/-505/Protocol error';
  assert.deepStrictEqual(node.wire, ['frame 1 eos=false', 'goaway 2']);
  // nghttp2_http.c:537-548 fails the stream first; node's session error is thrown from
  // finishSessionClose (closeSession -> stream.destroy(error) -> emitClose), after the
  // stream events. Measured v26.15.0.
  assert.deepStrictEqual(node.events, [
    'server.stream cl=5', 'handler answered', 'stream.data 5',
    `stream.error ${error}`, 'stream.close 2', `session.error ${error}`, 'session.close'
  ]);
  const ours = await new Promise((res) => run(h2lean, CASES.overlong, res));
  assert.deepStrictEqual(ours, node);
});
test('HEADERS|END_STREAM + DATA ends the session without a reset or staged answer', async () => {
  for (const name of ['headers-eos-data-cl', 'headers-eos-data-nocl']) {
    const node = await new Promise((res) => run(http2, CASES[name], res));
    assert.deepStrictEqual(node.wire,
      ['goaway 5 debug="DATA: stream in half-closed(remote)"'], name);
    const error = 'ERR_HTTP2_ERROR/-505/Protocol error';
    if (name === 'headers-eos-data-cl') {
      // The short promise refuses the stream before it reaches the application: no stream
      // events on either stack.
      assert.deepStrictEqual(node.events, [`session.error ${error}`, 'session.close'], name);
    } else {
      // nghttp2_session.c:5325 terminates with the stream open; node's stream gets its
      // error from the session destroy, between the readable EOF (END_STREAM on HEADERS)
      // and the close that destroy delivers (node_http2.cc:2174-2184, measured v26.15.0).
      assert.deepStrictEqual(node.events, [
        'server.stream cl=undefined', 'handler answered', 'stream.end',
        `stream.error ${error}`, 'stream.close 2', `session.error ${error}`, 'session.close'
      ], name);
    }
    const ours = await new Promise((res) => run(h2lean, CASES[name], res));
    assert.deepStrictEqual(ours, node, name);
  }
});

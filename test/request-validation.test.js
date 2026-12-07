// Inbound request validation (lib/server/Http2ServerSession.js _requestProblem).
//
// RFC 9113 8.1/8.2.2/8.3/8.5 says what a request must contain; it does not say what a
// server does about it. The matrix below was measured against a live node:http2 server
// (which runs nghttp2's lib/nghttp2_http.c) rather than written from the RFC, and it is
// asserted here twice: once against h2lean and once against node, so that a change in
// either shows up as a failing test instead of as a silent difference.
//
// Why this is a security file and not a correctness one: whatever sits in front of us
// translates these fields into HTTP/1.1 lines, and a field we read one way and a
// downstream reader reads another way is request smuggling. CVE-2020-8287 is exactly
// that class in Node.js (two copies of a header field, the first kept and the second
// ignored). The rules that carry it here: a repeated pseudo-header, an empty
// pseudo-header value, a second content-length, `te` other than "trailers",
// connection-specific fields, a relative :path, :path outside the check_path() character
// class, '@' in an authority, and a content-length past 2^53.
//
// The action matters as much as the rule: RST_STREAM(PROTOCOL_ERROR) and the application
// handler is never reached. A test that only checked "the request failed somehow" would
// still pass if the stream were served and the handler declined it -- which is the
// difference that lets a second reader exist at all.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const net = require('node:net');
const f = require('../lib/frames');
const h2lean = require('../index');
const http2 = require('node:http2');
const { listen, closeServer } = require('./diff-harness');
const { NODE_MAJOR } = require('./node-version');

function frame(type, flags, sid, payload) {
  const head = Buffer.alloc(f.HEADER_LEN);
  f.writeHeader(head, 0, payload.length, type, flags, sid);
  return Buffer.concat([head, payload]);
}
// readHeader fills module-level accessors instead of returning a record, so the client
// in this file reads the nine octets itself -- the same three lines as tools/probe-wire
function headOf(buf, off) {
  return { len: (buf[off] << 16) | (buf[off + 1] << 8) | buf[off + 2],
    type: buf[off + 3], flags: buf[off + 4], sid: buf.readUInt32BE(off + 5) & 0x7fffffff };
}
// literal field line without indexing, name not in the static table
function lit(name, value) {
  const n = Buffer.from(name, 'latin1');
  const v = Buffer.from(value, 'latin1');
  return Buffer.concat([Buffer.from([0x00, n.length]), n, Buffer.from([v.length]), v]);
}
const B = (...bytes) => Buffer.from(bytes, 'latin1');
const AUTH = lit(':authority', 'localhost');
// static table indices used below: 0x82 :method GET, 0x84 :path /, 0x86 :scheme http,
// 0x88 :status 200
const GOOD = Buffer.concat([B(0x82, 0x84, 0x86), AUTH]);

// expect: 'serve' -- the handler runs and a response comes back;
//         'rst'    -- RST_STREAM(PROTOCOL_ERROR) and no handler.
const CASES = [
  ['a complete request', GOOD, 'serve'],
  // RFC 9113 8.1: these three are what a request is
  ['missing :method', Buffer.concat([B(0x84, 0x86), AUTH]), 'rst'],
  ['missing :path', Buffer.concat([B(0x82, 0x86), AUTH]), 'rst'],
  ['missing :scheme', Buffer.concat([B(0x82, 0x84), AUTH]), 'rst'],
  // RFC 9113 8.3.1: :authority or host, one of them, is the target
  ['no :authority and no host', B(0x82, 0x84, 0x86), 'rst'],
  ['host in place of :authority',
    Buffer.concat([B(0x82, 0x84, 0x86), lit('host', 'localhost')]), 'serve'],
  // RFC 9113 8.3: at most one of each, and an empty value is not the same as none
  ['duplicate :method', Buffer.concat([B(0x82, 0x82, 0x84, 0x86), AUTH]), 'rst'],
  ['empty :method', Buffer.concat([lit(':method', ''), B(0x84, 0x86), AUTH]), 'rst'],
  ['empty :path', Buffer.concat([B(0x82, 0x86), AUTH, lit(':path', '')]), 'rst'],
  // The empty-value rule has to be tested where nothing else covers it: with a scheme that
  // is not http/https the leading-slash rule does not apply, so an empty :path would ride
  // through if `value.length === 0` were dropped.
  ['empty :path with a non-http scheme',
    Buffer.concat([B(0x82), lit(':scheme', 'aaa'), lit(':path', ''), AUTH]), 'rst'],
  // RFC 9113 8.1: pseudo-headers come before every regular field
  ['regular field before pseudo',
    Buffer.concat([lit('accept', '*/*'), B(0x82, 0x84, 0x86), AUTH]), 'rst'],
  // a server never receives :status, and never receives a pseudo it does not know
  [':status in a request', Buffer.concat([B(0x82, 0x84, 0x86, 0x88), AUTH]), 'rst'],
  ['unknown pseudo-header',
    Buffer.concat([B(0x82, 0x84, 0x86), AUTH, lit(':proto', '1')]), 'rst'],
  // RFC 9113 8.3.1: :path is an absolute path; 8.5: OPTIONS * is the one exception
  [':path without a leading slash',
    Buffer.concat([B(0x82, 0x86), AUTH, lit(':path', 'abc')]), 'rst'],
  ['OPTIONS * as the path',
    Buffer.concat([lit(':method', 'OPTIONS'), B(0x86), AUTH, lit(':path', '*')]), 'serve'],
  // RFC 9113 8.5: CONNECT carries an authority and neither :scheme nor :path
  ['CONNECT with :authority only',
    Buffer.concat([lit(':method', 'CONNECT'), AUTH]), 'serve'],
  ['CONNECT with :scheme',
    Buffer.concat([lit(':method', 'CONNECT'), B(0x86), AUTH]), 'rst'],
  ['CONNECT with :path',
    Buffer.concat([lit(':method', 'CONNECT'), B(0x84, 0x86), AUTH]), 'rst'],
  // RFC 8441 extended CONNECT needs the setting we advertise off. The request is complete
  // apart from that: with :scheme in it, the gate is the only rule refusing it, which is
  // what makes the gate testable rather than hidden behind a missing-field error.
  [':protocol without enableConnectProtocol',
    Buffer.concat([lit(':method', 'CONNECT'), lit(':protocol', 'websocket'), B(0x84, 0x86),
      AUTH]),
    'rst'],
  // RFC 9113 8.2.2: connection-specific fields must not be sent in HTTP/2 at all
  ['connection: close', Buffer.concat([GOOD, lit('connection', 'close')]), 'rst'],
  ['transfer-encoding: chunked',
    Buffer.concat([GOOD, lit('transfer-encoding', 'chunked')]), 'rst'],
  // RFC 9113 8.2.2: the TE exception allows no value but "trailers"
  ['te: chunked', Buffer.concat([GOOD, lit('te', 'chunked')]), 'rst'],
  ['te: trailers', Buffer.concat([GOOD, lit('te', 'trailers')]), 'serve'],
  // CVE-2020-8287: two copies of a field, read differently by two receivers
  ['duplicate content-length',
    Buffer.concat([GOOD, lit('content-length', '5'), lit('content-length', '5')]), 'rst'],
  ['content-length that is not a number',
    Buffer.concat([GOOD, lit('content-length', 'abc')]), 'rst'],
  // RFC 9113 8.2.1: names are lower case -- and an upper-case name is a hard error,
  // unlike a name with an illegal character in it, which only costs the field
  ['upper-case field name', Buffer.concat([GOOD, lit('Accept', '*/*')]), 'rst'],
  ['field name with a space', Buffer.concat([GOOD, lit('bad name', 'x')]), 'serve'],
  // The same rule for the VALUE: a character that may not appear in a field value
  // costs the field, and the stream lives. Measured on node, character by character
  // (out/probe-value-matrix.js): every control character but HTAB, and DEL.
  ['field value with a CR', Buffer.concat([GOOD, lit('x-a', '1\rb')]), 'serve'],
  ['field value with a NUL', Buffer.concat([GOOD, lit('x-a', '1\u0000b')]), 'serve'],
  ['field value with a DEL', Buffer.concat([GOOD, lit('x-a', '1\u007fb')]), 'serve'],
  ['field value with a TAB', Buffer.concat([GOOD, lit('x-a', '1\tb')]), 'serve'],
  // The RFC 9113 edges of check_header_value_rfc9113(): a value that begins or ends with
  // SP/HTAB costs the field, not the stream -- the same ignore-rule action as the class
  // above, measured on node (tools/probe-validation-parity.js value-*). An empty value has
  // no edges and is delivered (measured the same way).
  ['field value with a leading space', Buffer.concat([GOOD, lit('x-a', ' 1')]), 'serve'],
  ['field value with a trailing tab', Buffer.concat([GOOD, lit('x-a', '1\t')]), 'serve'],
  ['field value that is empty', Buffer.concat([GOOD, lit('x-a', '')]), 'serve'],
  // The order of two rules that can fire on one field: the te rule and the content-length
  // rule win over the value shape above, so a value that fails BOTH is the hard error
  // (measured on node: bench/micro/probe-value-order.js for the class,
  // tools/probe-validation-parity.js te-lead-ws / cl-lead-ws for the edges).
  // The RST verdict is node 24+ (nghttp2 1.70.0): 20.20.2 and 22.23.5 (1.61.0/1.69.0)
  // served both cases, so the node arm's want is gated below 24; h2lean follows 26 on
  // every major (AGENTS.md 1).
  ['te with a leading space', Buffer.concat([GOOD, lit('te', ' trailers')]), 'rst',
    { nodeServesBelow: 24 }],
  ['content-length with a leading space',
    Buffer.concat([GOOD, lit('content-length', ' 5')]), 'rst', { nodeServesBelow: 24 }],
  // the value shapes: RFC 9110 9 method token, RFC 3986 3.1 scheme, RFC 3986 3.2
  // authority. Measured on node, which refuses all three rather than normalising them.
  [':method containing a space',
    Buffer.concat([lit(':method', 'GE T'), B(0x84, 0x86), AUTH]), 'rst'],
  [':scheme starting with a digit',
    Buffer.concat([B(0x82, 0x84), AUTH, lit(':scheme', '1http')]), 'rst'],
  [':authority containing a slash',
    Buffer.concat([B(0x82, 0x84, 0x86), lit(':authority', 'a/b')]), 'rst'],
  // check_path() in nghttp2_helper.c takes 0x21-0x7e and 0x80-0xff; measured on node
  // (tools/probe-validation-parity.js): each of these is RST_STREAM(PROTOCOL_ERROR) before
  // the handler runs, and the CR LF case is the request-smuggling shape itself -- a
  // request line and a header line inside one field. High octets are in the class,
  // including 0x8d (measured on node: served).
  [':path with a space', Buffer.concat([B(0x82, 0x86), AUTH, lit(':path', '/a b')]), 'rst'],
  [':path with CR LF',
    Buffer.concat([B(0x82, 0x86), AUTH, lit(':path', '/a\r\nx: 1\r\n')]), 'rst'],
  [':path with 0x01', Buffer.concat([B(0x82, 0x86), AUTH, lit(':path', '/a\u0001b')]), 'rst'],
  [':path with DEL', Buffer.concat([B(0x82, 0x86), AUTH, lit(':path', '/a\u007fb')]), 'rst'],
  [':path with a high octet',
    Buffer.concat([B(0x82, 0x86), AUTH, lit(':path', '/a\u00e9b')]), 'serve'],
  [':path with 0x8d', Buffer.concat([B(0x82, 0x86), AUTH, lit(':path', '/a\u008db')]), 'serve'],
  // check_scheme() flags http/https with memieq(), i.e. case-insensitively, so the letter
  // case of the two schemes is what turns the absolute-path rule on. Measured on node
  // (tools/probe-validation-parity.js scheme-upper-*): the relative sibling is refused, the
  // absolute one served.
  [':scheme "HTTP" with a relative :path',
    Buffer.concat([lit(':method', 'GET'), lit(':path', 'relative'),
      lit(':scheme', 'HTTP'), AUTH]), 'rst'],
  [':scheme "HTTP" with an absolute :path',
    Buffer.concat([lit(':method', 'GET'), lit(':path', '/a'),
      lit(':scheme', 'HTTP'), AUTH]), 'serve'],
  // check_authority() in nghttp2_http.c is the helper's table without '@' -- userinfo is
  // an HTTP/1.1 shape. Measured on node: :authority with '@' is refused, and a host with
  // '@' is dropped (the field never reaches the handler) while the request is served --
  // pinned by the field-set test below. The refusal is node 22+ (nghttp2 1.69.0):
  // 20.20.2 (1.61.0) served the request, so the node arm's want is gated below 22;
  // h2lean follows 26 on every major (AGENTS.md 1).
  [':authority containing @',
    Buffer.concat([B(0x82, 0x84, 0x86), lit(':authority', 'user@example.com')]), 'rst',
    { nodeServesBelow: 22 }],
  // host runs through the pseudo-header rules in nghttp2 (the HOST flag of
  // http_request_on_header), where an empty value is the hard error rather than a dropped
  // field -- measured on node (tools/probe-validation-parity.js host-empty). Unlike an empty
  // value on any other regular field, which only costs the field.
  ['host with an empty value', Buffer.concat([GOOD, lit('host', '')]), 'rst'],
  // parse_uint() returns -1 past INT64_MAX and that is a hard error; 25 digits overflow
  // it on node, and everything past 2^53 is refused here (the 2^53 test below says why,
  // and where that is a divergence rather than a parity).
  ['content-length of 25 digits',
    Buffer.concat([GOOD, lit('content-length', '9'.repeat(25))]), 'rst']
];

// One connection, one request, and the verdict as a string: what the server answered and
// whether the application was reached.
async function drive(impl, block) {
  const srv = impl.createServer();
  const reached = [];
  // node and h2lean give the handler the same arguments here, so one listener serves
  // both -- which is the point of the comparison, not an accident of it
  srv.on('stream', (stream, headers) => {
    reached.push(Object.keys(headers).join(','));
    // a body as well, so that a served request is two frames and a refused one is one
    // RST; a headers-only response would be ambiguous against a reset after HEADERS
    stream.respond({ ':status': 200 });
    stream.end('ok');
  });
  srv.on('error', () => {}); // a reset stream surfaces here too
  const port = await listen(srv);

  const verdict = await new Promise((resolve) => {
    const out = [];
    const sock = net.connect(port, '127.0.0.1');
    let acc = Buffer.alloc(0);
    sock.on('error', () => {});
    sock.on('data', (d) => {
      acc = Buffer.concat([acc, d]);
      for (;;) {
        if (acc.length < f.HEADER_LEN) {
          return;
        }
        const h = headOf(acc, 0);
        if (acc.length < f.HEADER_LEN + h.len) {
          return;
        }
        const payload = acc.subarray(f.HEADER_LEN, f.HEADER_LEN + h.len);
        acc = acc.subarray(f.HEADER_LEN + h.len);
        if (h.type === f.SETTINGS && !(h.flags & f.F_ACK)) {
          sock.write(frame(f.SETTINGS, f.F_ACK, 0, B()));
          continue;
        }
        if (h.type === f.RST_STREAM) {
          // RFC 9113 6.4: the RST_STREAM payload is exactly the 4-octet error code.
          // An oversized frame is the illegal shape a strict peer must answer with
          // FRAME_SIZE_ERROR (h2lean's own client refuses it that way), so a bad
          // length fails the verdict rather than passing unnoticed -- both arms are
          // pinned to the legal shape through the same drive.
          out.push(h.len === 4 ? `rst:${payload.readUInt32BE(0)}` : 'rst-bad-len');
        } else if (h.type === f.GOAWAY) {
          out.push(`goaway:${payload.readUInt32BE(4)}`);
        } else if (h.type === f.HEADERS) {
          out.push('headers');
        } else if (h.type === f.DATA) {
          out.push('data');
        }
      }
    });
    sock.on('connect', () => {
      sock.write(Buffer.concat([f.PREFACE, frame(f.SETTINGS, 0, 0, B()),
        frame(f.HEADERS, f.F_END_HEADERS | f.F_END_STREAM, 1, block)]));
    });
    // long enough that a server which intends to answer has answered
    setTimeout(() => {
      sock.destroy(); resolve(out.length ? out.join('+') : 'nothing');
    }, 250);
  });
  await closeServer(srv);
  return { verdict, reached };
}

const expect = (v, reached) => (v === 'headers+data' && reached.length === 1 ? 'serve'
  : v === 'rst:1' && reached.length === 0 ? 'rst' : `unexpected:${v}:${reached.length}`);

for (const impl of [{ name: 'h2lean', mod: h2lean }, { name: 'node', mod: require('node:http2') }]) {
  test(`${impl.name}: ${CASES.length} inbound request cases answer as measured`, async () => {
    const fails = [];
    for (const [name, block, want, gate] of CASES) {
      // h2lean follows the 26 verdict on every major (AGENTS.md 1); the node arm's own
      // verdict moved with nghttp2 on the gated entries -- below the named major node
      // serves what 24+/22+ refuses (test/node-version.js records the measurement).
      const wantHere = impl.name === 'node' && gate && NODE_MAJOR < gate.nodeServesBelow
        ? 'serve' : want;
      const { verdict, reached } = await drive(impl.mod, block);
      const got = expect(verdict, reached);
      if (got !== wantHere) {
        fails.push(`${name}: wanted ${wantHere}, got ${got} (${verdict})`);
      }
    }
    assert.deepStrictEqual(fails, []);
  });
}

test('the two implementations hand the application the same fields', async () => {
  // 'bad name' is dropped rather than refused: node gives the handler no such key, and
  // neither may we. The same goes for a field whose VALUE carries a character that may
  // not appear in one: the field goes, the request is served. Everything else about the
  // request still has to arrive.
  const block = Buffer.concat([GOOD, lit('bad name', 'x'), lit('x-ok', '1'),
    lit('x-cr', '1\rb'), lit('x-lead', ' 1'), lit('x-trail', '1\t'),
    lit('host', 'user@example.com')]);
  const lite = await drive(h2lean, block);
  const node = await drive(require('node:http2'), block);
  assert.strictEqual(lite.reached[0], node.reached[0]);
  assert.ok(lite.reached[0].includes('x-ok'), 'the good field survives');
  assert.ok(!lite.reached[0].includes('bad name'), 'the illegal name is dropped');
  assert.ok(!lite.reached[0].includes('x-cr'), 'the illegal value costs the field');
  assert.ok(!lite.reached[0].includes('x-lead'),
    'a value with a leading space costs the field like any other illegal value shape');
  assert.ok(!lite.reached[0].includes('x-trail'),
    'a value with a trailing tab costs the field like any other illegal value shape');
  assert.ok(!lite.reached[0].includes('host'),
    "a host with '@' in it is dropped: the authority it names is not the one the " +
    ':authority names, and two readers must not disagree about the target');
});

test('a dropped field stays dropped when the shape is served from the cache', async () => {
  // The second request is the one that matters. The first decodes, drops the field and
  // stores what is left as the shape; the second is answered from that stored list
  // without decoding at all. If the entry kept the pre-drop list, the illegal name
  // would come back on every request after the first -- one request of testing that
  // would never show it.
  const srv = h2lean.createServer();
  const reached = [];
  srv.on('stream', (stream, headers) => {
    reached.push(Object.keys(headers));
    stream.respond({ ':status': 200 }, { endStream: true });
  });
  srv.on('error', () => {});
  const port = await listen(srv);

  const block = Buffer.concat([GOOD, lit('bad name', 'x'), lit('x-ok', '1')]);
  await new Promise((resolve) => {
    const sock = net.connect(port, '127.0.0.1');
    sock.on('data', () => {});
    sock.on('connect', () => {
      sock.write(Buffer.concat([f.PREFACE, frame(f.SETTINGS, 0, 0, B()),
        frame(f.HEADERS, f.F_END_HEADERS | f.F_END_STREAM, 1, block),
        frame(f.HEADERS, f.F_END_HEADERS | f.F_END_STREAM, 3, block),
        frame(f.HEADERS, f.F_END_HEADERS | f.F_END_STREAM, 5, block)]));
    });
    setTimeout(() => {
      sock.destroy(); resolve();
    }, 350);
  });
  await closeServer(srv);

  assert.strictEqual(reached.length, 3, 'all three requests were served');
  for (const keys of reached) {
    assert.ok(!keys.includes('bad name'), `the dropped field came back: ${keys.join(',')}`);
    assert.ok(keys.includes('x-ok'));
  }
});

test('a refused shape is refused again on the same connection', async () => {
  // The verdict is cached with the request shape (that is what keeps the check off the
  // per-request cost path). The cache must not turn a second copy of a bad request into
  // an accepted one, and a good shape must still serve after a bad one was cached.
  const srv = h2lean.createServer();
  const reached = [];
  srv.on('stream', (stream, headers) => {
    reached.push(headers[':path']);
    stream.respond({ ':status': 200 }, { endStream: true });
  });
  srv.on('error', () => {});
  const port = await listen(srv);

  const bad = Buffer.concat([B(0x84, 0x86), AUTH]); // no :method
  const res = await new Promise((resolve) => {
    const out = [];
    const sock = net.connect(port, '127.0.0.1');
    let acc = Buffer.alloc(0);
    sock.on('data', (d) => {
      acc = Buffer.concat([acc, d]);
      for (;;) {
        if (acc.length < f.HEADER_LEN) {
          return;
        }
        const h = headOf(acc, 0);
        if (acc.length < f.HEADER_LEN + h.len) {
          return;
        }
        const payload = acc.subarray(f.HEADER_LEN, f.HEADER_LEN + h.len);
        acc = acc.subarray(f.HEADER_LEN + h.len);
        if (h.type === f.SETTINGS && !(h.flags & f.F_ACK)) {
          sock.write(frame(f.SETTINGS, f.F_ACK, 0, B())); continue;
        }
        if (h.type === f.RST_STREAM) {
          out.push(`rst:${payload.readUInt32BE(0)}`);
        } else if (h.type === f.HEADERS) {
          out.push('headers');
        }
      }
    });
    // three streams: bad, good, bad again. Even ids are refused by the session before
    // validation, so the second bad request uses the next odd id.
    sock.on('connect', () => {
      sock.write(Buffer.concat([f.PREFACE, frame(f.SETTINGS, 0, 0, B()),
        frame(f.HEADERS, f.F_END_HEADERS | f.F_END_STREAM, 1, bad),
        frame(f.HEADERS, f.F_END_HEADERS | f.F_END_STREAM, 3, GOOD),
        frame(f.HEADERS, f.F_END_HEADERS | f.F_END_STREAM, 5, bad)]));
    });
    setTimeout(() => {
      sock.destroy(); resolve(out);
    }, 400);
  });
  await closeServer(srv);
  assert.deepStrictEqual(res, ['rst:1', 'headers', 'rst:1']);
  assert.deepStrictEqual(reached, ['/']);
});

test('a trailer block may not contain pseudo-headers', async () => {
  // RFC 9113 8.1: the fields after the header section are regular fields only. Checked
  // separately because the trailer block goes through the same decode and a different
  // branch of the validator (nothing is cached for it).
  const srv = h2lean.createServer();
  const reached = [];
  srv.on('stream', (stream, _headers) => {
    reached.push('stream');
    // the refusal is a stream error the application sees: node answers this block with
    // RST_STREAM(PROTOCOL_ERROR) on the wire and ERR_HTTP2_STREAM_ERROR on the stream
    // (measured, tools/probe-trailer-rst.js), so an 'error' listener is part of the shape
    stream.on('error', () => {});
    stream.on('trailers', () => reached.push('trailers'));
    stream.respond({ ':status': 200 });
    stream.end('body');
  });
  srv.on('error', () => {});
  const port = await listen(srv);

  const res = await new Promise((resolve) => {
    const out = [];
    const sock = net.connect(port, '127.0.0.1');
    let acc = Buffer.alloc(0);
    sock.on('data', (d) => {
      acc = Buffer.concat([acc, d]);
      for (;;) {
        if (acc.length < f.HEADER_LEN) {
          return;
        }
        const h = headOf(acc, 0);
        if (acc.length < f.HEADER_LEN + h.len) {
          return;
        }
        const payload = acc.subarray(f.HEADER_LEN, f.HEADER_LEN + h.len);
        acc = acc.subarray(f.HEADER_LEN + h.len);
        if (h.type === f.SETTINGS && !(h.flags & f.F_ACK)) {
          sock.write(frame(f.SETTINGS, f.F_ACK, 0, B())); continue;
        }
        if (h.type === f.RST_STREAM) {
          out.push(`rst:${payload.readUInt32BE(0)}`);
        } else if (h.type === f.HEADERS && (h.flags & f.F_END_HEADERS)) {
          out.push('headers');
        }
      }
    });
    sock.on('connect', () => {
      sock.write(Buffer.concat([f.PREFACE, frame(f.SETTINGS, 0, 0, B()),
        // request without END_STREAM, then a trailer block carrying :method
        frame(f.HEADERS, f.F_END_HEADERS, 1, GOOD),
        frame(f.DATA, 0, 1, Buffer.from('5')),
        frame(f.HEADERS, f.F_END_HEADERS | f.F_END_STREAM, 1, B(0x82))
      ]));
    });
    setTimeout(() => {
      sock.destroy(); resolve(out);
    }, 400);
  });
  await closeServer(srv);
  // node's measured wire for this refusal (tools/probe-trailer-rst.js) is the reset
  // alone: the response started by the handler was still queued when the trailer was
  // refused, so nghttp2 discards it. The refuse-time purge now makes h2lean agree.
  assert.deepStrictEqual(res, ['rst:1'], 'the trailers were refused and the queued answer discarded');
  assert.deepStrictEqual(reached, ['stream'], "no 'trailers' event for a bad block");
});

// A refused request is not a 'frameError'. node's onFrameError is the SEND-error path --
// core.js:675 says "Called by the native layer when an error has occurred sending a
// frame. This should be exceedingly rare." -- and it emits (type, code, id). Measured on
// a live node v26.12.1 server for the four refusals below (out/probe-frameerror.js): no
// 'frameError' on the stream or on the session in any of them, RST_STREAM(PROTOCOL_ERROR)
// on the wire, and ERR_HTTP2_STREAM_ERROR on the stream where a stream object exists at
// all. lib/server/Http2ServerSession.js _streamError used to emit one on the session with the id and the
// code swapped and DATA hardcoded as the type; the outbound refusals (_refuseSend, the
// PUSH_PROMISE bound) are the ones that own this event, and test/outbound-bound.test.js
// pins their (type, code, id) order.
const REFUSALS = [
  ['a trailer block carrying a pseudo-header', [
    frame(f.HEADERS, f.F_END_HEADERS, 1, GOOD),
    frame(f.DATA, 0, 1, B(0x35)),
    frame(f.HEADERS, f.F_END_HEADERS | f.F_END_STREAM, 1, B(0x82))
  ]],
  ['a trailer block without END_STREAM', [
    frame(f.HEADERS, f.F_END_HEADERS, 1, GOOD),
    frame(f.HEADERS, f.F_END_HEADERS, 1, lit('x-tail', '1'))
  ]],
  ['a connection-specific request field', [
    frame(f.HEADERS, f.F_END_HEADERS | f.F_END_STREAM, 1,
      Buffer.concat([GOOD, lit('connection', 'keep-alive')]))
  ]],
  ['an unknown request pseudo-header', [
    frame(f.HEADERS, f.F_END_HEADERS | f.F_END_STREAM, 1,
      Buffer.concat([GOOD, lit(':nonsense', '1')]))
  ]]
];

async function refusalTranscript(impl, frames) {
  const out = { verdict: 'nothing', streamError: null, frameError: null, sessionFrameError: null };
  const srv = impl.createServer();
  srv.on('error', () => {});
  srv.on('session', (sess) => {
    sess.on('error', () => {});
    sess.on('frameError', (type, code, id) => {
      out.sessionFrameError = `${type}/${code}/${id}`;
    });
  });
  srv.on('stream', (stream) => {
    stream.on('error', (e) => {
      out.streamError = e.code;
    });
    stream.on('frameError', (type, code, id) => {
      out.frameError = `${type}/${code}/${id}`;
    });
    stream.respond({ ':status': 200 }, { endStream: true });
  });
  const port = await listen(srv);
  const wire = await new Promise((resolve) => {
    const seen = [];
    const sock = net.connect(port, '127.0.0.1');
    let acc = Buffer.alloc(0);
    sock.on('error', () => {});
    sock.on('data', (d) => {
      acc = Buffer.concat([acc, d]);
      for (;;) {
        if (acc.length < f.HEADER_LEN) {
          return;
        }
        const h = headOf(acc, 0);
        if (acc.length < f.HEADER_LEN + h.len) {
          return;
        }
        const payload = acc.subarray(f.HEADER_LEN, f.HEADER_LEN + h.len);
        acc = acc.subarray(f.HEADER_LEN + h.len);
        if (h.type === f.SETTINGS && !(h.flags & f.F_ACK)) {
          sock.write(frame(f.SETTINGS, f.F_ACK, 0, B()));
        } else if (h.type === f.RST_STREAM) {
          seen.push(`rst:${payload.readUInt32BE(0)}`);
        } else if (h.type === f.GOAWAY) {
          seen.push(`goaway:${payload.readUInt32BE(4)}`);
        }
      }
    });
    sock.on('connect', () => {
      sock.write(Buffer.concat([f.PREFACE, frame(f.SETTINGS, 0, 0, B()), ...frames]));
    });
    setTimeout(() => {
      sock.destroy();
      resolve(seen.length ? seen.join('+') : 'nothing');
    }, 300);
  });
  await closeServer(srv);
  out.verdict = wire;
  return out;
}

test('an inbound refusal reports no frameError on the stream or the session', async () => {
  for (const [label, frames] of REFUSALS) {
    const native = await refusalTranscript(http2, frames);
    assert.strictEqual(native.verdict, 'rst:1', `node wire, ${label}`);
    assert.strictEqual(native.frameError, null, `node stream frameError, ${label}`);
    assert.strictEqual(native.sessionFrameError, null, `node session frameError, ${label}`);
    const ours = await refusalTranscript(h2lean, frames);
    assert.deepStrictEqual(ours, native, label);
  }
});

// The accept-time validator caches of lib/server/Http2ServerSession.js (VALID_METHODS, VALID_SCHEMES,
// VALID_AUTHORITIES, VALID_INBOUND_NAMES, OPTIMIZATION.md item 50). The verdict must
// not depend on whether the string was seen before: a cached string is a shortcut over
// the same predicate, and only strings that PASSED are ever remembered, so a refused or
// a dropped shape must stay refused and dropped on the second sighting, past the bound
// and past the length cap. Outcome pins, h2lean's own: node has no such caches, so
// nothing here is a claim about node.
// lit() above writes lengths in one octet, which HPACK only allows up to 127; the
// long-string cases need the real 7-bit-prefix integer encoding (RFC 7541 5.1, read
// from the same clause the library implements).
function hpackInt(out, pattern, bits, value) {
  const max = (1 << bits) - 1;
  if (value < max) {
    out.push(pattern | value);
    return;
  }
  out.push(pattern | max);
  let rest = value - max;
  while (rest >= 128) {
    out.push((rest % 128) + 128);
    rest = Math.floor(rest / 128);
  }
  out.push(rest);
}
function litLong(name, value) {
  const n = Buffer.from(name, 'latin1');
  const v = Buffer.from(value, 'latin1');
  const out = [0x00]; // literal without indexing, new name
  hpackInt(out, 0x00, 7, n.length);
  out.push(...n);
  hpackInt(out, 0x00, 7, v.length);
  out.push(...v);
  return Buffer.from(out);
}

async function wireOf(port, blocks, want) {
  return new Promise((resolve) => {
    const out = [];
    const sock = net.connect(port, '127.0.0.1');
    let acc = Buffer.alloc(0);
    sock.on('error', () => {});
    sock.on('data', (d) => {
      acc = Buffer.concat([acc, d]);
      for (;;) {
        if (acc.length < f.HEADER_LEN) {
          return;
        }
        const h = headOf(acc, 0);
        if (acc.length < f.HEADER_LEN + h.len) {
          return;
        }
        const payload = acc.subarray(f.HEADER_LEN, f.HEADER_LEN + h.len);
        acc = acc.subarray(f.HEADER_LEN + h.len);
        if (h.type === f.SETTINGS && !(h.flags & f.F_ACK)) {
          sock.write(frame(f.SETTINGS, f.F_ACK, 0, B()));
          continue;
        }
        if (h.type === f.RST_STREAM) {
          out.push(`rst:${payload.readUInt32BE(0)}`);
        } else if (h.type === f.HEADERS) {
          out.push('headers');
        }
        if (out.length === want) {
          sock.destroy();
          resolve(out);
          return;
        }
      }
    });
    sock.on('connect', () => {
      const preface = [f.PREFACE, frame(f.SETTINGS, 0, 0, B())];
      for (let i = 0; i < blocks.length; i++) {
        preface.push(frame(f.HEADERS, f.F_END_HEADERS | f.F_END_STREAM, 1 + 2 * i, blocks[i]));
      }
      sock.write(Buffer.concat(preface));
    });
    setTimeout(() => {
      sock.destroy(); resolve(out);
    }, 4000);
  });
}

test('inbound validation gives the same verdict from the cache as from the regex', async () => {
  const srv = h2lean.createServer();
  const reached = [];
  srv.on('stream', (stream, headers) => {
    reached.push(headers);
    stream.respond({ ':status': 200 }, { endStream: true });
  });
  srv.on('error', () => {});
  const port = await listen(srv);

  const LONG = 'x'.repeat(600); // past VALID_VALUE_MAX_LEN: validates, never remembered
  const longAuth = Buffer.concat([B(0x82, 0x84, 0x86), litLong(':authority', LONG)]);
  const badMethod = Buffer.concat([lit(':method', 'GE T'), B(0x84, 0x86), AUTH]);
  const wire = await wireOf(port, [
    GOOD, GOOD, // the hit path, twice
    badMethod, badMethod, // a refused string is never cached: refused twice
    Buffer.concat([GOOD, lit('Accept', '*/*')]), // upper-case name: refused, never cached
    Buffer.concat([GOOD, lit('bad name', 'x')]), // illegal character: dropped, never cached
    longAuth, longAuth // over the length cap, twice: served both times
  ], 8);
  await closeServer(srv);

  assert.deepStrictEqual(wire, ['headers', 'headers', 'rst:1', 'rst:1', 'rst:1',
    'headers', 'headers', 'headers']);
  assert.strictEqual(reached.length, 5);
  const dropped = reached[2];
  assert.ok(!('bad name' in dropped), 'the dropped field stayed dropped');
  assert.ok(':path' in dropped);
  assert.strictEqual(reached[3][':authority'], LONG, 'the long authority came through');
  assert.strictEqual(reached[4][':authority'], LONG,
    'and again, uncached: the cap changes nothing but the cost');
});

test('the inbound validator caches stay correct past their bound', async () => {
  // 1300 requests, each with a method, an authority and a field name nobody ever
  // repeated: VALID_METHODS, VALID_AUTHORITIES and VALID_INBOUND_NAMES each pass their
  // 1024-entry cap during the fill. Everything in the fill must still be served -- a
  // full cache stops remembering, it does not start refusing -- and after it the three
  // late shapes answer exactly as they did before: served, refused, dropped.
  const N = 1300;
  const srv = h2lean.createServer();
  const keys = [];
  srv.on('stream', (stream, headers) => {
    keys.push(Object.keys(headers));
    stream.respond({ ':status': 200 }, { endStream: true });
  });
  srv.on('error', () => {});
  const port = await listen(srv);

  const blocks = [];
  for (let i = 0; i < N; i++) {
    blocks.push(Buffer.concat([lit(':method', `M${i}`), B(0x84, 0x86),
      lit(':authority', `a${i}.example.com`), lit(`x-pad-${i}`, 'v')]));
  }
  blocks.push(GOOD); // late: a shape seen before, still served
  blocks.push(Buffer.concat([GOOD, lit(':authority', 'a b')])); // late: refused
  blocks.push(Buffer.concat([GOOD, lit('bad late', 'x')])); // late: dropped, served
  const wire = await wireOf(port, blocks, N + 3);
  await closeServer(srv);

  assert.strictEqual(wire.length, N + 3, 'every answer is on the wire');
  assert.strictEqual(wire.filter((v) => v === 'rst:1').length, 1,
    'one refusal in 1303 streams: the late bad authority');
  assert.strictEqual(keys.length, N + 2, 'the fill and the two late shapes were served');
  assert.ok(!keys[keys.length - 1].includes('bad late'),
    'a name past the bound is still dropped the same way');
});

// The 2^53 bound of the content-length promise (CL_53 in lib/server/Http2ServerSession.js): past it a JS
// number stops distinguishing unit steps and the octet accounting against the promise
// would go imprecise, so the field is refused. The promise rule (a HEADERS that both
// promises a body and ends the message is refused) would mask the field rule on an
// END_STREAM request, so these arrive with the stream left open. node counts in int64
// and serves everything up to INT64_MAX, so the anchors below are differential and the
// over-bound cases are the written-down divergence: node serves, h2lean refuses.
async function openStreamVerdict(impl, block) {
  const srv = impl.createServer();
  const reached = [];
  srv.on('stream', (stream) => {
    reached.push('stream');
    stream.respond({ ':status': 200 });
    stream.end('ok');
  });
  srv.on('error', () => {});
  const port = await listen(srv);
  const wire = await new Promise((resolve) => {
    const out = [];
    const sock = net.connect(port, '127.0.0.1');
    let acc = Buffer.alloc(0);
    sock.on('error', () => {});
    sock.on('data', (d) => {
      acc = Buffer.concat([acc, d]);
      for (;;) {
        if (acc.length < f.HEADER_LEN) {
          return;
        }
        const h = headOf(acc, 0);
        if (acc.length < f.HEADER_LEN + h.len) {
          return;
        }
        const payload = acc.subarray(f.HEADER_LEN, f.HEADER_LEN + h.len);
        acc = acc.subarray(f.HEADER_LEN + h.len);
        if (h.type === f.SETTINGS && !(h.flags & f.F_ACK)) {
          sock.write(frame(f.SETTINGS, f.F_ACK, 0, B()));
        } else if (h.type === f.RST_STREAM) {
          // RST(NO_ERROR) after the answer is teardown timing, not a verdict
          if (payload.readUInt32BE(0) !== 0 || !out.includes('headers')) {
            out.push(`rst:${payload.readUInt32BE(0)}`);
          }
        } else if (h.type === f.HEADERS) {
          out.push('headers');
        }
      }
    });
    sock.on('connect', () => {
      sock.write(Buffer.concat([f.PREFACE, frame(f.SETTINGS, 0, 0, B()),
        frame(f.HEADERS, f.F_END_HEADERS, 1, block)]));
    });
    setTimeout(() => {
      sock.destroy(); resolve(out.length ? out.join('+') : 'nothing');
    }, 250);
  });
  await closeServer(srv);
  return { wire, reached };
}

test('the content-length promise: served up to 2^53, refused past it', async () => {
  const anchors = [
    ['9007199254740991 (2^53-1)', lit('content-length', '9007199254740991')],
    ['9007199254740992 (2^53)', lit('content-length', '9007199254740992')],
    ['0-padded 1', lit('content-length', '0'.repeat(18) + '1')],
    ['sixteen zeros (value 0)', lit('content-length', '0'.repeat(16))],
    ['padded to 20 octets, value 1', lit('content-length', '0'.repeat(18) + '01')],
    ['padded 2^53', lit('content-length', '09007199254740992')]
  ];
  for (const [label, field] of anchors) {
    const lite = await openStreamVerdict(h2lean, Buffer.concat([GOOD, field]));
    const native = await openStreamVerdict(require('node:http2'), Buffer.concat([GOOD, field]));
    assert.strictEqual(lite.wire, 'headers', `h2lean serves ${label}`);
    assert.strictEqual(native.wire, 'headers', `node serves ${label}`);
    assert.strictEqual(lite.reached.length, 1, `${label}: the handler ran`);
  }
  const over = [
    ['9007199254740993 (2^53+1)', lit('content-length', '9007199254740993')],
    ['18 nines', lit('content-length', '9'.repeat(18))]
  ];
  for (const [label, field] of over) {
    const lite = await openStreamVerdict(h2lean, Buffer.concat([GOOD, field]));
    assert.strictEqual(lite.wire, 'rst:1', `h2lean refuses ${label}`);
    assert.strictEqual(lite.reached.length, 0, `${label}: the handler never ran`);
  }
});

test('KNOWN DIVERGENCE: node serves a content-length past 2^53, h2lean refuses it', async () => {
  // The other side of the coin the previous test pins: node's nghttp2 counts in int64
  // (parse_uint(), nghttp2_http.c) and serves everything up to INT64_MAX, measured on
  // node (tools/probe-validation-parity.js, cases cl-53+1 and cl-imprecise: served, the
  // field delivered). h2lean consumes the promise as a JS number and refuses past 2^53
  // (CL_53 in lib/server/Http2ServerSession.js), which is the honest behaviour for this stack, not a
  // parity claim -- this test records that the gap is understood, so a future change
  // does not close or widen it silently.
  const native = await openStreamVerdict(require('node:http2'),
    Buffer.concat([GOOD, lit('content-length', '9007199254740993')]));
  assert.strictEqual(native.wire, 'headers', 'node serves 2^53+1');
  assert.strictEqual(native.reached.length, 1, 'node: the handler ran');
});

test('KNOWN DIVERGENCE: node serves a mixed-case `te`, h2lean refuses it', async () => {
  // RFC 9113 8.2.2 spells the one value TE may carry in lower case, "trailers", and the
  // comparison here is exact. nghttp2's lstrieq() downcases the peer's octets
  // (nghttp2_http.c), so measured on node (tools/probe-validation-parity.js, cases
  // te-upper and te-mixed) "Trailers" and "TraIlErS" are served and delivered. RFC 9113
  // allows only the lower-case spelling, so h2lean keeps the strict reading: the field
  // is refused, not delivered. The verdicts differ by design; this test records it.
  const native = await openStreamVerdict(require('node:http2'),
    Buffer.concat([GOOD, lit('te', 'Trailers')]));
  assert.strictEqual(native.wire, 'headers', 'node serves te: Trailers');
  const lite = await openStreamVerdict(h2lean, Buffer.concat([GOOD, lit('te', 'Trailers')]));
  assert.strictEqual(lite.wire, 'rst:1', 'h2lean refuses te: Trailers');
  assert.strictEqual(lite.reached.length, 0, 'h2lean: the handler never ran');
});

// The :protocol value rule (RFC9113_VALUE_BAD_RE in lib/server/Http2ServerSession.js) and the RFC 8441 request
// shape it guards. Extended CONNECT needs the setting advertised; the differential
// driver builds both stacks with the same options. check_header_value_rfc9113() is the
// rule node runs (measured, tools/probe-validation-parity.js): interior SP/HTAB stays in
// the class, a leading or trailing one does not.
test('the :protocol value shape under extended CONNECT', async () => {
  const EC = { settings: { enableConnectProtocol: true } };
  const ecBlock = (value) => Buffer.concat([
    lit(':method', 'CONNECT'), lit(':protocol', value),
    lit(':scheme', 'https'), lit(':path', '/'), AUTH]);
  const cases = [['echo', 'headers'], ['we b', 'headers'], [' echo', 'rst:1'],
    ['', 'rst:1']];
  for (const impl of [{ name: 'h2lean', mod: h2lean },
    { name: 'node', mod: require('node:http2') }]) {
    const srv = impl.mod.createServer(EC);
    const reached = [];
    srv.on('stream', (stream) => {
      reached.push('stream');
      stream.respond({ ':status': 200 });
      stream.end('ok');
    });
    srv.on('error', () => {});
    const port = await listen(srv);
    for (const [value, want] of cases) {
      const wire = await new Promise((resolve) => {
        const out = [];
        const sock = net.connect(port, '127.0.0.1');
        let acc = Buffer.alloc(0);
        sock.on('error', () => {});
        sock.on('data', (d) => {
          acc = Buffer.concat([acc, d]);
          for (;;) {
            if (acc.length < f.HEADER_LEN) {
              return;
            }
            const h = headOf(acc, 0);
            if (acc.length < f.HEADER_LEN + h.len) {
              return;
            }
            acc = acc.subarray(f.HEADER_LEN + h.len);
            if (h.type === f.SETTINGS && !(h.flags & f.F_ACK)) {
              sock.write(frame(f.SETTINGS, f.F_ACK, 0, B()));
            } else if (h.type === f.RST_STREAM) {
              out.push('rst:1');
            } else if (h.type === f.HEADERS) {
              out.push('headers');
            }
          }
        });
        sock.on('connect', () => {
          sock.write(Buffer.concat([f.PREFACE, frame(f.SETTINGS, 0, 0, B()),
            frame(f.HEADERS, f.F_END_HEADERS | f.F_END_STREAM, 1, ecBlock(value))]));
        });
        setTimeout(() => {
          sock.destroy(); resolve(out.length ? out.join('+') : 'nothing');
        }, 250);
      });
      assert.strictEqual(wire, want, `${impl.name}: :protocol ${JSON.stringify(value)}`);
    }
    assert.strictEqual(reached.length, 2, `${impl.name}: served cases reached the handler`);
    await closeServer(srv);
  }
});

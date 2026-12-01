// What node:http2 and what h2lean do with the request fields whose rules were read out of
// node's vendored nghttp2 (deps/nghttp2/lib/nghttp2_http.c, nghttp2_helper.c) and never
// measured here: the :path character class, an empty :path and :protocol, '@' in an
// authority, a content-length past INT64_MAX, leading/trailing whitespace in a value, a
// mixed-case `te`, a mixed-case `:scheme`.
//
// Each case sends exactly ONE field, so the answer is read two ways: the frame transcript
// (was the stream refused?) and the body the handler writes back (which fields reached the
// application?). Two stacks that both answer 200 but hand over a different field set is the
// desync class, and the body is the only place that shows it.
'use strict';
const net = require('node:net');
const f = require('../lib/frames');
const h2lean = require('../index');
const nodeHttp2 = require('node:http2');
const { listen } = require('../test/diff-harness');

const CODES = { 0: 'NO_ERROR', 1: 'PROTOCOL_ERROR', 2: 'INTERNAL_ERROR', 3: 'FLOW_CONTROL_ERROR',
  5: 'STREAM_CLOSED', 6: 'FRAME_SIZE_ERROR', 7: 'REFUSED_STREAM', 8: 'CANCEL',
  9: 'COMPRESSION_ERROR', 11: 'ENHANCE_YOUR_CALM' };
const code = (n) => CODES[n] !== undefined ? `${n}:${CODES[n]}` : String(n);
// the octets that must not appear in a path or a value, built rather than written as an
// escape so this file never contains a raw control byte
const CH = String.fromCharCode;

function frame(type, flags, sid, payload) {
  const head = Buffer.alloc(f.HEADER_LEN);
  f.writeHeader(head, 0, payload.length, type, flags, sid);
  return Buffer.concat([head, payload]);
}

// RFC 7541 5.1 with an explicit prefix width: a one-octet length prefix would announce a
// 30-octet value as 30 & 0x7f and the server would then answer on the probe's bug, not its own.
function intN(prefix, bits, n) {
  const max = (1 << bits) - 1;
  if (n < max) {
    return Buffer.from([prefix | n]);
  }
  const bytes = [prefix | max];
  n -= max;
  while (n >= 0x80) {
    bytes.push((n & 0x7f) | 0x80); n >>= 7;
  }
  bytes.push(n);
  return Buffer.from(bytes);
}

// A literal field line, never indexed, no Huffman. Name index 0 means "a string literal
// follows" (RFC 7541 6.2.2), which is the only way to put an arbitrary pseudo-header value on
// the wire without passing one of the two stacks' own outbound validation first.
function litField(name, value) {
  const n = Buffer.from(name, 'latin1'), v = Buffer.from(value, 'latin1');
  return Buffer.concat([
    Buffer.from([0x00]), intN(0x00, 7, n.length), n, intN(0x00, 7, v.length), v
  ]);
}

const EOH = f.F_END_HEADERS, EOS = f.F_END_STREAM;
const req = (block) => frame(f.HEADERS, EOH | EOS, 1, block);
// A request HEADERS that opens the stream and leaves it open: a field rule then answers on
// its own, where an END_STREAM would trip the message-level promise rule (a HEADERS that
// both promises a body and ends the message is refused before the field rule can speak).
const reqNoEnd = (block) => frame(f.HEADERS, EOH, 1, block);

// The request pseudo-headers, every one of them a literal, so a case replaces exactly one.
// A null value drops the field: extended CONNECT has to arrive without :path and :scheme.
function pseudo(over) {
  const all = Object.assign({ ':method': 'GET', ':path': '/', ':scheme': 'http',
    ':authority': 'localhost' }, over);
  return Buffer.concat(Object.keys(all).filter((k) => all[k] !== null)
    .map((k) => litField(k, all[k])));
}
// the pseudo block plus exactly one regular field line
function withField(over, name, value) {
  return Buffer.concat([pseudo(over), litField(name, value)]);
}

const EC = { settings: { enableConnectProtocol: true } };

// [label, server settings, frames to send]. 'anchor' marks a case the rules already agree on:
// it is here to show that the harness itself reads both stacks the same way.
const cases = [
  // ---- :path. nghttp2_check_path() takes 0x21-0x7e and 0x80-0xff, so a space, a control
  // octet or DEL upstream is NGHTTP2_ERR_HTTP_HEADER: the stream dies before the application
  // hears about it. A high-bit octet is in the class, which is why path-high is an anchor.
  ['path-space      :path "/a b"', undefined, [req(pseudo({ ':path': '/a b' }))]],
  ['path-ctl        :path with 0x01', undefined,
    [req(pseudo({ ':path': '/a' + CH(1) + 'b' }))]],
  ['path-crlf       :path with CR LF', undefined,
    [req(pseudo({ ':path': '/a' + CH(13, 10) + 'x: 1' + CH(13, 10) }))]],
  ['path-del        :path with 0x7f', undefined,
    [req(pseudo({ ':path': '/a' + CH(127) + 'b' }))]],
  ['path-high       :path with 0xe9      anchor', undefined,
    [req(pseudo({ ':path': '/a' + CH(0xe9) + 'b' }))]],
  // 0x8d: the printed VALID_PATH_CHARS source skips from 0x8c to 0x8e -- whether the gap is
  // real or a print artifact is exactly what this case decides on the live binary.
  ['path-8d         :path with 0x8d', undefined,
    [req(pseudo({ ':path': '/a' + CH(0x8d) + 'b' }))]],
  ['path-empty      :path ""', undefined, [req(pseudo({ ':path': '' }))]],
  ['path-rel        :path "relative"    anchor', undefined,
    [req(pseudo({ ':path': 'relative' }))]],
  // check_scheme() flags "http"/"https" with memieq(), i.e. case-insensitively, and the flag
  // is what makes the absolute-path rule apply. The absolute-path sibling pins the other
  // half: with the flag on, an absolute :path stays served under the upper-case scheme.
  ['scheme-upper    :scheme "HTTP" + relative :path', undefined,
    [req(pseudo({ ':scheme': 'HTTP', ':path': 'relative' }))]],
  ['scheme-upper-abs :scheme "HTTP" + absolute :path', undefined,
    [req(pseudo({ ':scheme': 'HTTP', ':path': '/a' }))]],
  // ---- authority. The table in nghttp2_http.c is the helper's without '@'; ours has it.
  ['authority-at    :authority "user@example.com"', undefined,
    [req(pseudo({ ':authority': 'user@example.com' }))]],
  ['authority-empty :authority ""', undefined, [req(pseudo({ ':authority': '' }))]],
  ['authority-grammar :authority "localhost:70000"  anchor', undefined,
    [req(pseudo({ ':authority': 'localhost:70000' }))]],
  ['host-at         host: user@example.com', undefined,
    [req(withField({}, 'host', 'user@example.com'))]],
  // ---- content-length. parse_uint() is digits and nothing else, and returns -1 past
  // INT64_MAX; 18 nines is inside INT64_MAX but past 2^53, where a JS number stops being exact.
  // These arrive WITHOUT END_STREAM: a HEADERS that both promises a body and ends the message
  // is refused by the messaging rule before the field rule can speak, and the verdicts would
  // be confounded. An open stream lets the handler answer, so "ANSWERED" means the field passed.
  ['cl-overflow     content-length 25 digits', undefined,
    [reqNoEnd(withField({}, 'content-length', '9'.repeat(25)))]],
  ['cl-imprecise    content-length 18 digits', undefined,
    [reqNoEnd(withField({}, 'content-length', '9'.repeat(18)))]],
  ['cl-53-1         content-length 9007199254740991  anchor', undefined,
    [reqNoEnd(withField({}, 'content-length', '9007199254740991'))]],
  ['cl-53           content-length 9007199254740992  anchor', undefined,
    [reqNoEnd(withField({}, 'content-length', '9007199254740992'))]],
  ['cl-53+1         content-length 9007199254740993', undefined,
    [reqNoEnd(withField({}, 'content-length', '9007199254740993'))]],
  ['cl-pad          content-length 0000000000000000001 (value 1)', undefined,
    [reqNoEnd(withField({}, 'content-length', '0'.repeat(18) + '1'))]],
  // The padded forms around the 16-octet boundary: a length of exactly 16 that is all
  // zeros (value 0) and a longer one whose value is still 1 -- both are served by
  // parse_uint() and both are the shapes a naive length cutoff refuses.
  ['cl-zeros-16     content-length 0000000000000000 (value 0)', undefined,
    [reqNoEnd(withField({}, 'content-length', '0'.repeat(16)))]],
  ['cl-pad-20       content-length 00000000000000000001 (value 1)', undefined,
    [reqNoEnd(withField({}, 'content-length', '0'.repeat(18) + '01'))]],
  // check_pseudo_header() refuses an empty value even for host, which is a regular field:
  // check_authority("") passes (zero bytes) and the HOST flag check fails -> hard error.
  // The regular-value rule (rfc9113) would deliver an empty value on any other name.
  ['host-empty      host with an empty value', undefined,
    [req(withField({}, 'host', ''))]],
  // ---- value whitespace. nghttp2_check_header_value_rfc9113() refuses a value that begins
  // or ends with SP or HTAB for a regular field, which means the field disappears and the
  // stream lives. Whether node has that rule on is exactly what this measures.
  ['value-lead-sp   x-foo: " bar"', undefined, [req(withField({}, 'x-foo', ' bar'))]],
  ['value-trail-sp  x-foo: "bar "', undefined, [req(withField({}, 'x-foo', 'bar '))]],
  ['value-lead-htab x-foo: "\\tbar"', undefined,
    [req(withField({}, 'x-foo', CH(9) + 'bar'))]],
  ['value-trail-htab x-foo: "bar\\t"', undefined,
    [req(withField({}, 'x-foo', 'bar' + CH(9)))]],
  ['value-empty     x-foo with an empty value', undefined,
    [req(withField({}, 'x-foo', ''))]],
  ['value-8d        x-foo with 0x8d', undefined,
    [req(withField({}, 'x-foo', 'a' + CH(0x8d) + 'b'))]],
  ['value-ok        x-foo: "bar"        anchor', undefined,
    [req(withField({}, 'x-foo', 'bar'))]],
  // The order question: an edge failure and a te/content-length rule can fire on the same
  // field. Whatever node answers here decides where the edge check sits relative to them.
  ['te-lead-ws      te: " trailers"', undefined, [req(withField({}, 'te', ' trailers'))]],
  ['te-trail-ws     te: "trailers "', undefined, [req(withField({}, 'te', 'trailers '))]],
  ['cl-lead-ws      content-length " 5"', undefined,
    [reqNoEnd(withField({}, 'content-length', ' 5'))]],
  // ---- te. lstrieq("trailers") downcases the peer's octets, so a mixed case is accepted
  // upstream; the exact-lowercase comparison here is not the same predicate.
  ['te-upper        te: Trailers', undefined, [req(withField({}, 'te', 'Trailers'))]],
  ['te-mixed        te: TraIlErS', undefined, [req(withField({}, 'te', 'TraIlErS'))]],
  ['te-exact        te: trailers     anchor', undefined,
    [req(withField({}, 'te', 'trailers'))]],
  // ---- :protocol (RFC 8441 extended CONNECT: :method CONNECT plus :protocol, and --
  // unlike a plain CONNECT -- :scheme and :path are required, which is what the two
  // stacks measured here refuse a block without them for).
  ['proto-empty     :protocol ""', EC,
    [req(pseudo({ ':method': 'CONNECT', ':scheme': 'https', ':path': '/', ':protocol': '' }))]],
  ['proto-ok        :protocol "echo"   anchor', EC,
    [req(pseudo({ ':method': 'CONNECT', ':scheme': 'https', ':path': '/',
      ':protocol': 'echo' }))]],
  // The value rule for :protocol is the regular-value one (check_header_value_rfc9113):
  // interior SP/HTAB is in the class, a leading or trailing one is not.
  ['proto-space     :protocol "we b"', EC,
    [req(pseudo({ ':method': 'CONNECT', ':scheme': 'https', ':path': '/', ':protocol': 'we b' }))]],
  ['proto-lead-ws   :protocol " echo"', EC,
    [req(pseudo({ ':method': 'CONNECT', ':scheme': 'https', ':path': '/',
      ':protocol': ' echo' }))]],
  // A name with a space in it: the ignore-rule both stacks implement, so this is the harness
  // anchor -- the body must show the field on neither side.
  ['name-space      "bad name:" dropped  anchor', undefined,
    [req(withField({}, 'bad name', 'x'))]]
];

function drive(port, frames) {
  return new Promise((resolve) => {
    const seen = [];
    let body = '', acc = Buffer.alloc(0), started = false;
    const sock = net.connect(port, '127.0.0.1');
    sock.on('error', (e) => seen.push('sock:' + e.code));
    // the manner of the close is part of the verdict: GOAWAY+FIN and GOAWAY+ECONNRESET are
    // different answers, and only the second one is visible here
    sock.on('end', () => seen.push('FIN'));
    sock.on('data', (d) => {
      acc = Buffer.concat([acc, d]);
      for (;;) {
        if (acc.length < f.HEADER_LEN) {
          return;
        }
        const len = (acc[0] << 16) | (acc[1] << 8) | acc[2];
        if (acc.length < f.HEADER_LEN + len) {
          return;
        }
        const type = acc[3], flags = acc[4];
        let payload = acc.subarray(f.HEADER_LEN, f.HEADER_LEN + len);
        acc = acc.subarray(f.HEADER_LEN + len);
        if (type === f.SETTINGS && !(flags & f.F_ACK)) {
          sock.write(frame(f.SETTINGS, f.F_ACK, 0, Buffer.alloc(0)));
          if (!started) {
            started = true;
            for (const b of frames) {
              sock.write(b);
            }
          }
        } else if (type === f.HEADERS) {
          seen.push('ANSWERED');
        } else if (type === f.DATA) {
          if (flags & 8 /* PADDED */) {
            payload = payload.subarray(1, payload.length - payload[0]);
          }
          body += payload.toString('latin1');
        } else if (type === f.GOAWAY) {
          seen.push('GOAWAY(' + code(payload.readUInt32BE(4)) + ')');
        } else if (type === f.RST_STREAM) {
          const c = payload.readUInt32BE(0);
          // RST(NO_ERROR) after an answer is teardown timing, not a verdict
          if (c !== 0 || seen.length === 0) {
            seen.push('RST(' + code(c) + ')');
          }
        } else if (type !== f.SETTINGS) {
          seen.push('type' + type);
        }
      }
    });
    sock.on('connect', () => {
      sock.write(Buffer.concat([f.PREFACE, frame(f.SETTINGS, 0, 0, Buffer.alloc(0))]));
    });
    setTimeout(() => {
      sock.destroy();
      resolve((seen.join(' ') || 'nothing') + (body === '' ? '' : ' {' + body + '}'));
    }, 600);
  });
}

(async () => {
  const only = process.argv[2];
  const pick = process.env.CASE;
  let differ = 0;
  for (const [label, settings, frames] of cases) {
    if (pick !== undefined && !label.startsWith(pick)) {
      continue;
    }
    const got = {};
    for (const [name, impl] of [['node', nodeHttp2], ['h2lean', h2lean]]) {
      if (only !== undefined && only !== name) {
        got[name] = '-';
        continue;
      }
      const srv = impl.createServer(settings);
      srv.on('stream', (stream, headers) => {
        stream.on('error', () => {});
        // what reached the application, keys sorted so that an arrival-order difference cannot
        // be read as a verdict -- headers come from the event, not the stream property, which
        // is empty at event time on both stacks
        const h = headers || {};
        const text = Object.keys(h).sort().map((k) => k + '=' + JSON.stringify(h[k])).join(' ');
        stream.respond({ ':status': 200 });
        stream.end(text);
      });
      srv.on('error', () => {});
      const port = await listen(srv);
      got[name] = await drive(port, frames);
      srv.close();
    }
    const same = got.node === got.h2lean;
    if (!same && only === undefined) {
      differ++;
    }
    console.log((same ? '  = ' : '  ! ') + label);
    console.log('      node  : ' + got.node);
    console.log('      h2lean: ' + got.h2lean);
  }
  console.log('differing cases: ' + differ);
})();

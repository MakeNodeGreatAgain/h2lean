// Focused differential port of the HTTP/2 `maxHeaderListPairs` client option at
// nodejs/node SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a. There is no single
// upstream parallel test for this option; the scenario is assembled from its
// handling in the bundled internal/http2/util.js and pinned to a live node binary.
//
// Upstream scenario restated: a client with maxHeaderListPairs: 4 speaks to a peer
// that answers with a response header block. The option bounds the number of
// decoded fields in one block, pseudo-headers included, so a block of five
// fields is refused while one of four is accepted. The other blocks check the
// boundary cases: the pseudo-header alone counts as one field, informational
// (1xx) blocks and the later response are checked independently, trailer blocks
// are checked the same way, and the default cap is 128.
//
// Adaptations: no upstream `common` helpers are available, so every outcome is a
// recorded fact rather than a mustCall; the peer is a raw net socket on both
// arms, because the header blocks must be built field by field and a real node
// server would apply its own framing; loopback replaces `localhost`; the client
// library is the only varied arm. Every client is destroyed and every server
// closed in a finally block, the one wait is behind a bounded deadline, and no
// timer is left ref'd. Generated `date` headers play no part in the comparison.
//
// Node values pinned (read off the running v26.12.1 binary with scratch probes
// out/probe-fix-client-maxpairs*.js, out/probe-fix-client-defaultpairs.js and
// out/probe-fix-client-pairwire.js): with cap 4, a block of four fields (including
// :status) produces response 200, and one of five fields produces
// ERR_HTTP2_STREAM_ERROR "Stream closed with error code NGHTTP2_ENHANCE_YOUR_CALM",
// stream.rstCode 11 and RST_STREAM(11) on the wire, with no session error and no
// GOAWAY caused by the refusal. One :status-only block passes with cap 1, so
// pseudo-headers count. Two four-field blocks, the first informational (100),
// both pass with cap 4, so 1xx blocks do not accumulate. Five trailer fields are
// refused the same way as five response fields. The default cap is 128: 128
// fields pass and 129 are refused. maxSessionMemory at 64..1024 did not change
// any of these verdicts in the probe shape, so no memory-derived verdict is
// pinned here.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const net = require('node:net');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { closeServer } = require('../diff-harness');

const PREFACE = Buffer.from('PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n');
const PAIR_ERROR = {
  code: 'ERR_HTTP2_STREAM_ERROR',
  message: 'Stream closed with error code NGHTTP2_ENHANCE_YOUR_CALM'
};

function frame(type, flags, sid, payload) {
  const p = payload || Buffer.alloc(0);
  const b = Buffer.allocUnsafe(9 + p.length);
  b.writeUIntBE(p.length, 0, 3);
  b[3] = type;
  b[4] = flags;
  b.writeUInt32BE(sid, 5);
  p.copy(b, 9);
  return b;
}

// Literal header field without indexing, new name; every fixture name and value
// is shorter than 128 octets, so the 7-bit length prefixes need one byte each.
function encodeBlock(fields) {
  const parts = [];
  for (const [name, value] of fields) {
    const n = Buffer.from(name);
    const v = Buffer.from(value);
    parts.push(Buffer.from([0x00, n.length]), n, Buffer.from([v.length]), v);
  }
  return Buffer.concat(parts);
}

const status = (v) => [':status', String(v)];
const field = (i) => [`x-${i}`, `v${i}`];
const fields = (n) => Array.from({ length: n }, (_, i) => field(i + 1));

// The raw peer completes the handshake, then sends each configured block as one
// HEADERS frame; only the last carries END_STREAM. It answers a PING so a client
// that sends one does not skew the transcript with a cancellation.
function peer(blocks, onReset) {
  const server = net.createServer((sock) => {
    let buf = Buffer.alloc(0);
    let prelude = false;
    let sent = false;
    sock.on('error', () => {});
    sock.on('data', (chunk) => {
      buf = Buffer.concat([buf, chunk]);
      if (!prelude && buf.length >= PREFACE.length + 9) {
        buf = buf.subarray(PREFACE.length);
        prelude = true;
      }
      while (buf.length >= 9) {
        const len = buf.readUIntBE(0, 3);
        if (buf.length < 9 + len) {
          return;
        }
        const type = buf[3];
        const flags = buf[4];
        const payload = buf.subarray(9, 9 + len);
        buf = buf.subarray(9 + len);
        if (type === 3 && payload.length >= 4) {
          onReset(payload.readUInt32BE(0));
        } else if (type === 4 && (flags & 1) === 0) {
          sock.write(frame(4, 0, 0, Buffer.alloc(0)));
          sock.write(frame(4, 1, 0, Buffer.alloc(0)));
        } else if (type === 6 && (flags & 1) === 0) {
          sock.write(frame(6, 1, 0, Buffer.alloc(0)));
        } else if (type === 1 && !sent) {
          sent = true;
          for (let i = 0; i < blocks.length; i++) {
            const end = i === blocks.length - 1 ? 1 : 0;
            sock.write(frame(1, 4 | end, 1, encodeBlock(blocks[i])));
          }
        }
      }
    });
  });
  return server;
}

async function arm(clientLib, options, blocks) {
  const facts = {
    responses: [], informational: [], errors: [], sessionErrors: [],
    rstCode: null, wireResets: []
  };
  const server = peer(blocks, (code) => facts.wireResets.push(code));
  server.on('error', () => {});
  await new Promise((resolve, reject) => {
    server.listen(0, '127.0.0.1', resolve);
    server.once('error', reject);
  });
  const port = server.address().port;
  const client = clientLib.connect(`http://127.0.0.1:${port}`, options);
  const ctl = {};
  const done = new Promise((r) => {
    ctl.resolve = r;
  });
  const deadline = setTimeout(() => {
    facts.timeout = true;
    ctl.resolve();
  }, 6000);
  try {
    client.on('error', (err) => facts.sessionErrors.push(err.code || err.message));
    client.on('connect', () => {
      const req = client.request();
      req.on('error', (err) => {
        facts.errors.push({ code: err.code, message: err.message });
      });
      req.on('headers', (h) => facts.informational.push(h[':status']));
      req.on('response', (h) => facts.responses.push(h[':status']));
      req.on('close', () => {
        facts.rstCode = req.rstCode;
        // The reset is written before the stream closes here, but the peer reads
        // it on its own turn of the loop; a short bounded wait makes the wire
        // fact stable on both arms instead of a race with the teardown.
        setTimeout(ctl.resolve, 40).unref();
      });
      req.resume();
    });
    await done;
    return facts;
  } finally {
    clearTimeout(deadline);
    client.destroy();
    await closeServer(server);
  }
}

async function compare(name, options, blocks, expected) {
  const native = await arm(http2, options, blocks);
  const ours = await arm(h2lean, options, blocks);
  assert.deepStrictEqual(native, expected, `${name}: pinned to the running node binary`);
  assert.deepStrictEqual(ours, expected, `${name}: h2lean matches node`);
}

test('maxHeaderListPairs: four fields pass and five are refused per stream', async () => {
  const expected = {
    responses: [200], informational: [], errors: [], sessionErrors: [],
    rstCode: 0, wireResets: []
  };
  await compare('four fields', { maxHeaderListPairs: 4 }, [[status(200), ...fields(3)]], expected);
  await compare('five fields', { maxHeaderListPairs: 4 }, [[status(200), ...fields(4)]], {
    responses: [], informational: [], errors: [PAIR_ERROR], sessionErrors: [],
    rstCode: 11, wireResets: [11]
  });
});

test('maxHeaderListPairs: pseudo-headers count, 1xx blocks do not accumulate', async () => {
  await compare('status only with cap 1', { maxHeaderListPairs: 1 }, [[status(200)]], {
    responses: [200], informational: [], errors: [], sessionErrors: [],
    rstCode: 0, wireResets: []
  });
  await compare('status plus one with cap 1', { maxHeaderListPairs: 1 },
    [[status(200), field(1)]], {
      responses: [], informational: [], errors: [PAIR_ERROR], sessionErrors: [],
      rstCode: 11, wireResets: [11]
    });
  await compare('informational then response', { maxHeaderListPairs: 4 },
    [[status(100), ...fields(3)], [status(200), ...fields(3)]], {
      responses: [200], informational: [100], errors: [], sessionErrors: [],
      rstCode: 0, wireResets: []
    });
});

test('maxHeaderListPairs: trailers are checked as their own block', async () => {
  await compare('five trailer fields', { maxHeaderListPairs: 4 },
    [[status(200)], fields(5)], {
      responses: [200], informational: [], errors: [PAIR_ERROR], sessionErrors: [],
      rstCode: 11, wireResets: [11]
    });
});

test('maxHeaderListPairs: the default cap is 128 fields', async () => {
  await compare('128 fields', {}, [[status(200), ...fields(127)]], {
    responses: [200], informational: [], errors: [], sessionErrors: [],
    rstCode: 0, wireResets: []
  });
  await compare('129 fields', {}, [[status(200), ...fields(128)]], {
    responses: [], informational: [], errors: [PAIR_ERROR], sessionErrors: [],
    rstCode: 11, wireResets: [11]
  });
});

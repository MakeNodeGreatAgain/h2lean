// paddingStrategy: node's C++ switch (node_http2.cc OnSelectPadding) only acts
// on 0 (NONE), 1 (ALIGNED) and 2 (MAX); other numbers fall through to NONE.
// The wire shape was measured against a live node 26.12.1 server and client:
// ALIGNED rounds the whole frame (payload + 9-octet header) up to a multiple
// of eight, MAX uses a 255-octet pad, and both put a pad-length octet in front
// of the payload. The compat response's empty end() DATA is padded too, so an
// extra padded DATA frame appears ahead of the END_STREAM one. Frames are
// compared by type, flags and length on both stacks; the HEADERS pad-length
// octet is not compared because h2lean's HPACK block is one octet longer than
// node's (an existing, separately pinned difference).
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const net = require('node:net');
const f = require('../lib/frames');
const h2lean = require('../index');
const { listen, closeServer, nodeHttp2: http2 } = require('./diff-harness');

// Capture the server-to-client frame stream by putting a TCP proxy between the
// two. The proxy forwards bytes verbatim, so the application sees a normal
// HTTP/2 connection; only the copy is parsed.
async function captureServer(impl, strategy, bodyLen) {
  const srv = impl.createServer({ paddingStrategy: strategy }, (req, res) => {
    req.resume();
    res.end('x'.repeat(bodyLen));
  });
  srv.on('error', () => {});
  const sport = await listen(srv);
  const log = [];
  let buf = Buffer.alloc(0);
  const proxy = net.createServer((sock) => {
    const up = net.connect(sport, '127.0.0.1');
    up.on('data', (d) => {
      sock.write(d);
      buf = Buffer.concat([buf, d]);
      for (;;) {
        if (buf.length < f.HEADER_LEN) {
          return;
        }
        const len = buf.readUIntBE(0, 3);
        if (buf.length < f.HEADER_LEN + len) {
          return;
        }
        const type = buf[3], flags = buf[4];
        const payload = buf.subarray(f.HEADER_LEN, f.HEADER_LEN + len);
        if (type === f.DATA || type === f.HEADERS) {
          log.push({ type, flags, len, padlen: len ? payload[0] : -1 });
        }
        buf = buf.subarray(f.HEADER_LEN + len);
      }
    });
    sock.on('data', (d) => up.write(d));
    sock.on('error', () => {});
    up.on('error', () => {});
    sock.on('close', () => up.destroy());
    up.on('close', () => sock.destroy());
  });
  const pport = await listen(proxy);
  const client = http2.connect(`http://127.0.0.1:${pport}`);
  client.on('error', () => {});
  await new Promise((resolve) => {
    let done = false;
    const finish = () => {
      if (done) {
        return;
      }
      done = true;
      setTimeout(() => {
        client.destroy();
        proxy.close();
        closeServer(srv).then(resolve);
      }, 30);
    };
    const req = client.request({ ':path': '/' });
    req.on('error', () => {});
    req.on('data', () => {});
    req.on('end', finish);
    req.end();
    setTimeout(finish, 500);
  });
  return log;
}

// Compare only what is expected to agree: frame lengths and flags always, and
// the pad-length octet on DATA (where the payload is the application's own
// bytes, so the two stacks encode it identically).
function assertSameFrames(nodeLog, leanLog) {
  assert.deepStrictEqual(leanLog.map((x) => [x.type, x.flags]),
    nodeLog.map((x) => [x.type, x.flags]));
  // The HEADERS payload is one octet longer in h2lean's HPACK encoding (an
  // existing difference, pinned elsewhere); DATA is the application's own
  // bytes and must agree exactly, including pad length.
  assert.deepStrictEqual(leanLog.filter((x) => x.type === f.DATA).map((x) => x.len),
    nodeLog.filter((x) => x.type === f.DATA).map((x) => x.len));
  assert.deepStrictEqual(leanLog.filter((x) => x.type === f.DATA).map((x) => x.padlen),
    nodeLog.filter((x) => x.type === f.DATA).map((x) => x.padlen));
  assert.strictEqual(leanLog.length, nodeLog.length);
}

for (const [strategy, padded] of [[0, false], [1, true], [2, true], [16, false]]) {
  test(`paddingStrategy ${strategy}: server wire shape`, async () => {
    const nodeLog = await captureServer(http2, strategy, 3000);
    const leanLog = await captureServer(h2lean, strategy, 3000);
    assertSameFrames(nodeLog, leanLog);
    assert.ok(nodeLog.length > 0);
    if (padded) {
      assert.ok(nodeLog.every((x) => !!(x.flags & f.F_PADDED)));
      if (strategy === 1) {
        // ALIGNED rounds the whole frame, header included, to eight octets.
        assert.ok(nodeLog.every((x) => (x.len + f.HEADER_LEN) % 8 === 0));
      }
    } else {
      assert.ok(nodeLog.every((x) => !(x.flags & f.F_PADDED)));
    }
  });
}

test('paddingStrategy 1 keeps the three-DATA compat end() shape', async () => {
  const nodeLog = await captureServer(http2, 1, 6);
  const leanLog = await captureServer(h2lean, 1, 6);
  assertSameFrames(nodeLog, leanLog);
  assert.strictEqual(nodeLog.filter((x) => x.type === f.DATA).length, 3);
});

test('paddingStrategy 2 pads to the 255-octet maximum', async () => {
  const nodeLog = await captureServer(http2, 2, 6);
  const leanLog = await captureServer(h2lean, 2, 6);
  assertSameFrames(nodeLog, leanLog);
  assert.ok(nodeLog.every((x) => x.padlen === 255 || x.type === f.HEADERS));
});

// The client writes HEADERS and DATA through the same padding rule. Capture
// the client-to-server frames the same way, stripping the 24-octet preface,
// and pin the shape against node on both strategy 1 and the no-op 16.
async function captureClient(impl, strategy) {
  const srv = http2.createServer((req, res) => {
    req.resume();
    res.end('ok');
  });
  srv.on('error', () => {});
  const sport = await listen(srv);
  const log = [];
  let buf = Buffer.alloc(0);
  let preface = false;
  const proxy = net.createServer((sock) => {
    const up = net.connect(sport, '127.0.0.1');
    sock.on('data', (d) => {
      if (!preface) {
        preface = true;
        d = d.subarray(f.PREFACE_LEN);
      }
      up.write(d);
      buf = Buffer.concat([buf, d]);
      for (;;) {
        if (buf.length < f.HEADER_LEN) {
          return;
        }
        const len = buf.readUIntBE(0, 3);
        if (buf.length < f.HEADER_LEN + len) {
          return;
        }
        const type = buf[3], flags = buf[4];
        const payload = buf.subarray(f.HEADER_LEN, f.HEADER_LEN + len);
        if (type === f.DATA || type === f.HEADERS) {
          log.push({ type, flags, len, padlen: len ? payload[0] : -1 });
        }
        buf = buf.subarray(f.HEADER_LEN + len);
      }
    });
    up.on('data', (d) => sock.write(d));
    sock.on('error', () => {});
    up.on('error', () => {});
    sock.on('close', () => up.destroy());
    up.on('close', () => sock.destroy());
  });
  const pport = await listen(proxy);
  const client = impl.connect(`http://127.0.0.1:${pport}`, { paddingStrategy: strategy });
  client.on('error', () => {});
  await new Promise((resolve) => {
    let done = false;
    const finish = () => {
      if (done) {
        return;
      }
      done = true;
      setTimeout(() => {
        client.destroy();
        proxy.close();
        closeServer(srv).then(resolve);
      }, 30);
    };
    // request() defaults to endStream:true on both stacks, so ask for a body
    // explicitly to get a DATA frame as well as the padded HEADERS.
    const req = client.request({ ':path': '/' }, { endStream: false });
    req.on('error', () => {});
    req.on('response', () => {});
    req.on('data', () => {});
    req.on('end', finish);
    req.write('x'.repeat(100));
    setTimeout(() => req.end(), 30);
    setTimeout(finish, 500);
  });
  return log;
}

for (const strategy of [1, 2, 16]) {
  test(`paddingStrategy ${strategy}: client wire shape`, async () => {
    const nodeLog = await captureClient(http2, strategy);
    const leanLog = await captureClient(h2lean, strategy);
    assertSameFrames(nodeLog, leanLog);
    assert.ok(nodeLog.some((x) => x.type === f.DATA));
    if (strategy === 16) {
      assert.ok(nodeLog.every((x) => !(x.flags & f.F_PADDED)));
    } else {
      assert.ok(nodeLog.every((x) => !!(x.flags & f.F_PADDED)));
    }
  });
}

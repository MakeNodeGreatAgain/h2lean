// True full-duplex HTTP/2 traffic: both halves of one stream carry DATA at the same
// time, with the client holding its request body open until the response has already
// delivered bytes. The earlier compat POST tests (test/compat.test.js,
// test/backpressure.test.js) all read the body before answering, and the Duplex
// surface tests (test/duplex-surface.test.js, test/client/client-stream-surface.test.js)
// only exercise the object shape. Every scenario here is differential against
// node v26.15.0: the expected transcripts are read off a live node:http2 server.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const { once } = require('node:events');
const http2 = require('node:http2');
const h2lean = require('../index');
const { listen, closeServer, connect } = require('./diff-harness');

const CHUNK = 4096;
const PARTS = 6;
const DEADLINE = 5000;

// A byte-count waiter driven by 'data' events, with a bounded deadline so a stalled
// credit or an answer that only arrives after END_STREAM fails instead of hanging.
function makeWaiter(stream, log, label) {
  let got = '';
  let wake = null;
  let timer = null;
  stream.setEncoding('latin1');
  stream.on('data', (d) => {
    got += d;
    if (wake !== null) {
      const fn = wake;
      wake = null;
      clearTimeout(timer);
      timer = null;
      fn();
    }
  });
  return {
    get text() {
      return got;
    },
    async bytes(n, requestEnded) {
      while (got.length < n) {
        await new Promise((resolve, reject) => {
          timer = setTimeout(() => {
            wake = null;
            reject(new Error(`deadline waiting for ${n} bytes, got ${got.length}`));
          }, DEADLINE);
          wake = resolve;
        });
      }
      log.push(`${label} read ${got.length} requestEnded=${requestEnded}`);
    }
  };
}

const part = (i) => String.fromCharCode(0x61 + i).repeat(CHUNK);

// Compat (req, res): the handler echoes each chunk as soon as it arrives, before
// 'end' on req. The client sends the next chunk only after the echo for the previous
// one, so every response byte on the transcript is pinned to an open request body.
async function duplexCompat(impl, t) {
  const log = [];
  const srv = impl.createServer((req, res) => {
    req.setEncoding('latin1');
    req.on('data', (d) => {
      log.push(`server read ${d.length}`);
      res.write(d.toUpperCase());
    });
    req.on('end', () => {
      log.push('server end');
      res.end();
    });
  });
  t.after(() => closeServer(srv));
  const port = await listen(srv);
  const client = connect(port);
  t.after(() => client.destroy());

  const req = client.request({ ':method': 'POST', ':path': '/duplex' });
  req.on('error', () => {});
  const w = makeWaiter(req, log, 'client');
  for (let i = 0; i < PARTS; i++) {
    req.write(part(i));
    log.push(`client write ${i + 1}`);
    await w.bytes((i + 1) * CHUNK, req.writableEnded);
  }
  req.end();
  await once(req, 'end');
  log.push('client end');
  return {
    log,
    body: w.text,
    expected: 'ABCDEF'.split('').map((c) => c.repeat(CHUNK)).join('')
  };
}

test('compat (req,res): request and response bodies progress simultaneously', async (t) => {
  const node = await duplexCompat(http2, t);
  // Pinned off a live node v26.15.0 server: six echoes arrive while the request
  // body is still open, each followed by the server's read of the next chunk.
  assert.strictEqual(node.body, node.expected, 'node echoed every part in order');
  assert.strictEqual(node.log.filter((e) => e.endsWith('requestEnded=false')).length,
    PARTS, 'node answered every part before END_STREAM');
  assert.strictEqual(node.log[0], 'client write 1');
  assert.strictEqual(node.log[node.log.length - 1], 'client end');

  const ours = await duplexCompat(h2lean, t);
  assert.strictEqual(ours.body, ours.expected, 'h2lean echoed every part in order');
  assert.deepStrictEqual(ours.log, node.log,
    `full-duplex transcript diverges from node:\n${ours.log.join(' | ')}`);
});

// Low-level stream API: same interleaving, with a per-chunk prefix that makes any
// lost or duplicated DATA visible in the body itself.
async function duplexStream(impl, t) {
  const log = [];
  const srv = impl.createServer();
  srv.on('stream', (stream) => {
    stream.setEncoding('latin1');
    stream.respond({ ':status': 200 });
    stream.on('data', (d) => {
      log.push(`server read ${d.length}`);
      stream.write('#' + d.toUpperCase());
    });
    stream.on('end', () => {
      log.push('server end');
      stream.end();
    });
  });
  t.after(() => closeServer(srv));
  const port = await listen(srv);
  const client = connect(port);
  t.after(() => client.destroy());

  const req = client.request({ ':method': 'POST', ':path': '/duplex' });
  req.on('error', () => {});
  const w = makeWaiter(req, log, 'client');
  for (let i = 0; i < PARTS; i++) {
    req.write(part(i));
    log.push(`client write ${i + 1}`);
    await w.bytes((i + 1) * (CHUNK + 1), req.writableEnded);
  }
  req.end();
  await once(req, 'end');
  log.push('client end');
  return {
    log,
    body: w.text,
    expected: 'ABCDEF'.split('').map((c) => '#' + c.repeat(CHUNK)).join('')
  };
}

test('stream API: bidirectional DATA flows on one open stream', async (t) => {
  const node = await duplexStream(http2, t);
  assert.strictEqual(node.body, node.expected, 'node echoed every part');
  assert.strictEqual(node.log.filter((e) => e.endsWith('requestEnded=false')).length,
    PARTS, 'node answered every part before END_STREAM');

  const ours = await duplexStream(h2lean, t);
  assert.strictEqual(ours.body, ours.expected, 'h2lean echoed every part');
  assert.deepStrictEqual(ours.log, node.log,
    `bidirectional stream transcript diverges from node:\n${ours.log.join(' | ')}`);
});

// Two simultaneous full-duplex streams on one session: neither request body ends
// before both have received response bytes on both streams.
async function probeMultiplexed(impl, t) {
  const log = [];
  const srv = impl.createServer();
  srv.on('stream', (stream, headers) => {
    const tag = headers[':path'];
    stream.setEncoding('latin1');
    stream.respond({ ':status': 200 });
    stream.on('data', (d) => {
      stream.write(`[${tag}]` + d.toUpperCase());
    });
    stream.on('end', () => stream.end());
  });
  t.after(() => closeServer(srv));
  const port = await listen(srv);
  const client = connect(port);
  t.after(() => client.destroy());

  const paths = ['/one', '/two'];
  const reqs = paths.map((path) => {
    const req = client.request({ ':method': 'POST', ':path': path });
    req.on('error', () => {});
    return { path, req, w: makeWaiter(req, log, path) };
  });
  for (let i = 0; i < PARTS; i++) {
    for (const s of reqs) {
      s.req.write(part(i));
      await s.w.bytes((i + 1) * (CHUNK + 5), s.req.writableEnded);
    }
  }
  await Promise.all(reqs.map(async (s) => {
    s.req.end();
    await once(s.req, 'end');
  }));
  return {
    log,
    result: reqs.map((s) => ({
      path: s.path,
      body: s.w.text,
      expected: 'ABCDEF'.split('').map((c) => `[${s.path}]` + c.repeat(CHUNK)).join('')
    }))
  };
}

test('two concurrent streams exchange bodies in both directions without mixing', async (t) => {
  const { result: node, log: nodeLog } = await probeMultiplexed(http2, t);
  for (const s of node) {
    assert.strictEqual(s.body, s.expected, `node ${s.path} body intact`);
  }
  assert.strictEqual(nodeLog.filter((e) => e.endsWith('requestEnded=false')).length,
    PARTS * 2, 'node answered both streams before either request ended');

  const { result: ours } = await probeMultiplexed(h2lean, t);
  assert.deepStrictEqual(ours, node, 'multiplexed full-duplex bodies match node');
});

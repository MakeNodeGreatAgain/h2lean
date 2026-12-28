// Content memo for unfrozen outbound header maps (one cell per session).
// The wire is the contract: a reused map must always emit its current content,
// the generated date and HPACK table changes must re-encode, and the memo must
// stay one fixed cell. Differential arms use node:http2 v26.15.0.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const net = require('node:net');
const h2lean = require('../index');
const { Encoder, Decoder } = require('../lib/hpack');
const { listen, connect, closeServer, request } = require('./diff-harness');

// One raw HEADERS payload per request on one connection, so the HPACK table
// advances across responses exactly as node's peer decoder sees it.
function rawWireHeads(port, paths) {
  const frame = (type, flags, payload, id = 0) => {
    const b = Buffer.allocUnsafe(9 + payload.length);
    b.writeUIntBE(payload.length, 0, 3);
    b[3] = type;
    b[4] = flags;
    b.writeUInt32BE(id, 5);
    payload.copy(b, 9);
    return b;
  };
  const enc = new Encoder();
  const out = Buffer.allocUnsafe(256);
  const requests = paths.map((path, i) => {
    let off = 0;
    for (const [k, v] of [[':method', 'GET'], [':scheme', 'http'],
      [':authority', '127.0.0.1:' + port], [':path', path]]) {
      off = enc.write(out, off, k, v, false);
    }
    return frame(1, 5, out.subarray(0, off), 1 + 2 * i);
  });
  return new Promise((resolve, reject) => {
    const sock = net.connect(port, '127.0.0.1');
    let buf = Buffer.alloc(0);
    const blocks = [];
    const timer = setTimeout(() => {
      sock.destroy();
      reject(new Error('rawWireHeads timeout'));
    }, 5000);
    sock.on('error', reject);
    sock.on('connect', () => {
      sock.write(Buffer.concat([
        Buffer.from('PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n'),
        frame(4, 0, Buffer.alloc(0)),
        ...requests
      ]));
    });
    sock.on('data', (chunk) => {
      buf = Buffer.concat([buf, chunk]);
      while (buf.length >= 9) {
        const len = buf.readUIntBE(0, 3);
        if (buf.length < 9 + len) {
          break;
        }
        const type = buf[3];
        const id = buf.readUInt32BE(5) & 0x7fffffff;
        const payload = buf.subarray(9, 9 + len);
        buf = buf.subarray(9 + len);
        if (type === 4) {
          sock.write(frame(4, 1, Buffer.alloc(0)));
        } else if (type === 1 && id % 2 === 1) {
          blocks.push(payload.toString('hex'));
          if (blocks.length === paths.length) {
            clearTimeout(timer);
            sock.end();
            resolve(blocks);
            return;
          }
        }
      }
    });
  });
}

async function serialRequests(impl, handler, count, opts = {}) {
  const map = { ':status': 200, 'content-type': 'text/plain', 'x-a': '0' };
  const server = impl.createServer((req, res) => {
    handler(map, req, res);
  });
  server.on('stream', (s) => s.on('error', () => {}));
  const port = await listen(server);
  const client = connect(port);
  const out = [];
  try {
    for (let i = 0; i < count; i++) {
      const answer = await request(client, { ':path': '/' + i });
      out.push(opts.date ? answer.headers.date : answer.headers['x-a']);
    }
  } finally {
    client.destroy();
    await closeServer(server);
  }
  return out;
}

test('a mutated unfrozen map reaches the wire on every response, like node', async () => {
  const handler = (map, req, res) => {
    map['x-a'] = 'v' + req.url.slice(1);
    res.stream.respond(map, { sendDate: false });
    res.stream.end('ok');
  };
  const expected = ['v0', 'v1', 'v2', 'v3', 'v4'];
  assert.deepStrictEqual(await serialRequests(http2, handler, 5), expected);
  assert.deepStrictEqual(await serialRequests(h2lean, handler, 5), expected);
});

test('generated date re-encodes across a second boundary', async () => {
  const map = { ':status': 200, 'content-type': 'text/plain' };
  const servers = [];
  const clients = [];
  try {
    for (const impl of [http2, h2lean]) {
      const server = impl.createServer((req, res) => {
        res.stream.respond(map);
        res.stream.end('ok');
      });
      server.on('stream', (s) => s.on('error', () => {}));
      const port = await listen(server);
      servers.push(server);
      clients.push(connect(port));
    }
    // Settle the memo cell and the HPACK table on both arms first.
    for (let i = 0; i < 4; i++) {
      for (const client of clients) {
        await request(client, { ':path': '/settle' });
      }
    }
    const before = [];
    for (const client of clients) {
      before.push((await request(client, { ':path': '/before' })).headers.date);
    }
    await new Promise((r) => setTimeout(r, 1100));
    const after = [];
    for (const client of clients) {
      after.push((await request(client, { ':path': '/after' })).headers.date);
    }
    assert.ok(Date.parse(after[0]) > Date.parse(before[0]), 'node date advanced');
    assert.ok(Date.parse(after[1]) > Date.parse(before[1]), 'h2lean date advanced');
    // One arm can cross the boundary between its request and the other's; at most 1 s apart.
    assert.ok(Math.abs(Date.parse(after[0]) - Date.parse(after[1])) <= 1000);
  } finally {
    for (const client of clients) {
      client.destroy();
    }
    for (const server of servers) {
      await closeServer(server);
    }
  }
});

test('HPACK epoch change re-encodes from the cached parse result', async () => {
  const server = h2lean.createServer((req, res) => {
    const map = { ':status': 200, 'content-type': 'text/plain', 'x-epoch': 'warm' };
    res.stream.respond(map, { sendDate: false });
    res.stream.end('ok');
  });
  server.on('stream', (s) => s.on('error', () => {}));
  const port = await listen(server);
  try {
    const blocks = await rawWireHeads(port, ['/1', '/2', '/3', '/4', '/5']);
    assert.notStrictEqual(blocks[0], blocks[2]);
    assert.strictEqual(blocks[2], blocks[3]);
    assert.strictEqual(blocks[3], blocks[4]);
    const dec = new Decoder(4096);
    for (const hex of blocks) {
      const buf = Buffer.from(hex, 'hex');
      const out = [];
      dec.decode(buf, 0, buf.length, out);
      assert.deepStrictEqual(out, [':status', '200', 'content-type', 'text/plain',
        'x-epoch', 'warm']);
    }
  } finally {
    await closeServer(server);
  }
});

test('the memo stays one fixed cell and disables comparison after repeated misses', async () => {
  const server = h2lean.createServer();
  server.on('stream', (s) => s.on('error', () => {}));
  const map = { ':status': 200, 'content-type': 'text/plain', 'x-req': '0' };
  server.on('request', (req, res) => {
    map['x-req'] = req.url.slice(1);
    res.stream.respond(map, { sendDate: false });
    res.stream.end('ok');
  });
  const port = await listen(server);
  const client = connect(port);
  try {
    for (let i = 0; i < 20; i++) {
      await request(client, { ':path': '/' + i });
    }
    const [session] = server.sessions;
    const m = session._memo;
    assert.deepStrictEqual(Object.keys(m).sort(), [
      'bound', 'bytes', 'date', 'disabled', 'epoch', 'hit', 'info', 'keys',
      'misses', 'onceCount', 'parsed', 'pending', 'probeKeys', 'probeValues',
      'request', 'sendDate', 'src', 'stamp', 'status', 'strict', 'trailer', 'values'
    ]);
    assert.strictEqual(m.disabled, true);
    assert.ok(m.misses >= 4);
    assert.ok(m.keys.length <= 4);
    assert.strictEqual(m.keys.length, m.values.length);
    assert.strictEqual(session._blocks.get(map), undefined);
  } finally {
    client.destroy();
    await closeServer(server);
  }
});

test('a repeated unfrozen map actually commits and replays: parsed, bytes, zero misses', async () => {
  const server = h2lean.createServer();
  server.on('stream', (s) => s.on('error', () => {}));
  const map = { 'content-type': 'text/plain', 'x-a': '1' };
  server.on('request', (req, res) => {
    res.stream.respond(map, { sendDate: false });
    res.stream.end('ok');
  });
  const port = await listen(server);
  const client = connect(port);
  try {
    for (let i = 0; i < 5; i++) {
      await request(client, { ':path': '/' });
    }
    const [session] = server.sessions;
    const m = session._memo;
    // The cell must hold the committed content and settled bytes: a regression that
    // leaves the commit unreachable (lookup hands the cell out on a miss, the caller
    // gates on .hit) re-runs parse()+encode() every response and shows up as a full
    // disable after MEMO_MISS_LIMIT instead of a replay.
    assert.strictEqual(m.disabled, false);
    assert.strictEqual(m.misses, 0);
    assert.notStrictEqual(m.parsed, null);
    assert.notStrictEqual(m.bytes, null);
    assert.deepStrictEqual(m.keys, ['content-type', 'x-a']);
    assert.deepStrictEqual(m.values, ['text/plain', '1']);
    assert.strictEqual(m.hit, true);
  } finally {
    client.destroy();
    await closeServer(server);
  }
});

test('frozen identity path and unfrozen memo path emit identical HEADERS bytes', async () => {
  const bodies = {
    frozen: (res) => {
      res.sendDate = false;
      res.writeHead(200, Object.freeze({ 'content-type': 'text/plain', 'x-a': '1' }));
      res.end();
    },
    memo: (res) => {
      res.sendDate = false;
      res.writeHead(200, { 'content-type': 'text/plain', 'x-a': '1' });
      res.end();
    }
  };
  const blocks = {};
  for (const [name, handler] of Object.entries(bodies)) {
    const server = h2lean.createServer((req, res) => handler(res, res.stream));
    server.on('stream', (s) => s.on('error', () => {}));
    const port = await listen(server);
    try {
      [blocks[name]] = [await rawWireHeads(port, ['/1', '/2', '/3', '/4'])];
    } finally {
      await closeServer(server);
    }
  }
  assert.strictEqual(blocks.frozen.length, 4);
  assert.deepStrictEqual(blocks.memo, blocks.frozen);
  assert.strictEqual(blocks.frozen[2], blocks.frozen[3]);
});

test('array-valued headers skip the memo and still reach the wire', async () => {
  const handler = (map, req, res) => {
    map['x-a'] = ['a', 'v' + req.url.slice(1)];
    res.stream.respond(map, { sendDate: false });
    res.stream.end('ok');
  };
  const expected = ['a, v0', 'a, v1', 'a, v2', 'a, v3'];
  assert.deepStrictEqual(await serialRequests(http2, handler, 4), expected);
  let session;
  const map = { ':status': 200, 'x-a': ['a', 'v0'] };
  const server = h2lean.createServer((req, res) => {
    map['x-a'] = ['a', 'v' + req.url.slice(1)];
    res.stream.respond(map, { sendDate: false });
    res.stream.end('ok');
  });
  server.on('session', (s) => {
    session = s;
  });
  server.on('stream', (s) => s.on('error', () => {}));
  const port = await listen(server);
  const client = connect(port);
  const out = [];
  try {
    for (let i = 0; i < 4; i++) {
      out.push((await request(client, { ':path': '/' + i })).headers['x-a']);
    }
  } finally {
    client.destroy();
    await closeServer(server);
  }
  assert.deepStrictEqual(out, expected);
  assert.strictEqual(session._memo.parsed, null);
  assert.strictEqual(session._memo.disabled, false);
});

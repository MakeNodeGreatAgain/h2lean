// Frozen objects passed to ServerResponse.writeHead(): the public (req, res) map must
// stay node-identical while the wire uses a frozen view so the identity block cache can
// hit on repeat responses. node v26.15.0 measurements pinned below:
//   * after writeHead(200, Object.freeze({'content-type':'text/plain','x-a':'1'})):
//     getHeader('X-A') and getHeader('x-a') both '1', getHeaders() and getHeaderNames()
//     carry normalized names plus ':status': 200 (number), no 'date'; unfrozen behaves alike.
//   * a write to node's private Symbol(headers) map after writeHead does not reach the wire.
//   * the same frozen object reused with 200 then 500 on one connection emits 200 then 500.
//   * frozen and unfrozen arguments emit byte-identical HEADERS blocks.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const net = require('node:net');
const h2lean = require('../index');
const { Encoder, Decoder } = require('../lib/hpack');
const { listen, closeServer } = require('./diff-harness');

// Differential validation matrix. Each case is a frozen object; verdicts were read off a
// live node v26.15.0 compat server and checked against h2lean on the same script.
const VALIDATION = {
  spaceName: [{ 'bad name': '1' }, 'ERR_INVALID_HTTP_TOKEN', { ':status': 200 }],
  emptyName: [{ '': '1' }, 'ERR_INVALID_HTTP_TOKEN', { ':status': 200 }],
  colonUnknown: [{ ':weird': '1' }, 'ERR_HTTP2_INVALID_PSEUDOHEADER', { ':status': 200 }],
  pseudoStatus: [{ ':status': '404' }, 'ERR_HTTP2_PSEUDOHEADER_NOT_ALLOWED', { ':status': 200 }],
  pseudoMethod: [{ ':method': 'GET' }, 'ERR_HTTP2_PSEUDOHEADER_NOT_ALLOWED', { ':status': 200 }],
  nullValue: [{ 'x-a': null }, 'ERR_HTTP2_INVALID_HEADER_VALUE', { ':status': 200 }],
  undefinedValue: [{ 'x-a': undefined }, 'ERR_HTTP2_INVALID_HEADER_VALUE', { ':status': 200 }],
  objectValue: [{ 'x-a': {} }, 'ok', { ':status': 200, 'x-a': '[object Object]' }],
  upperName: [{ 'X-A': '1' }, 'ok', { ':status': 200, 'x-a': '1' }],
  repeatedCase: [{ 'X-A': '1', 'x-a': '2' }, 'ok', { ':status': 200, 'x-a': '2' }],
  arrayValue: [{ 'x-a': ['1', '2'] }, 'ok', { ':status': 200, 'x-a': '1, 2' }],
  emptyArray: [{ 'x-a': [] }, 'ok', { ':status': 200 }],
  numberValue: [{ 'x-a': 7 }, 'ok', { ':status': 200, 'x-a': '7' }]
};

// node's response headers and getHeaders() carry a null prototype and a sensitiveHeaders
// symbol; h2lean uses a null prototype without the symbol. Normalise both to plain objects.
const plain = (obj) => JSON.parse(JSON.stringify(obj));

async function oneExchange(impl, handler) {
  const facts = {};
  const server = impl.createServer((req, res) => {
    handler(req, res, facts);
  });
  const port = await listen(server);
  const client = http2.connect(`http://127.0.0.1:${port}`);
  client.on('error', () => {});
  try {
    await new Promise((resolve, reject) => {
      const req = client.request({ ':path': '/x' });
      let headers;
      req.on('response', (h) => {
        headers = h;
      });
      req.on('error', reject);
      req.resume();
      req.on('end', () => {
        delete headers.date;
        facts.wire = plain(headers);
        resolve();
      });
      req.end();
    });
  } finally {
    client.destroy();
    await closeServer(server);
  }
  return facts;
}

test('frozen writeHead validation matches node for every guarded shape', async () => {
  for (const [name, [fields, verdict, wire]] of Object.entries(VALIDATION)) {
    const frozen = Object.freeze(fields);
    const run = (impl) => oneExchange(impl, (req, res, facts) => {
      try {
        res.writeHead(200, frozen);
        facts.verdict = 'ok';
      } catch (err) {
        facts.verdict = err.code || err.name;
      }
      res.end('ok');
    });
    const expected = { verdict, wire };
    assert.deepStrictEqual(await run(http2), expected, `node ${name}`);
    assert.deepStrictEqual(await run(h2lean), expected, `h2lean ${name}`);
    assert.deepStrictEqual(Object.keys(frozen), Object.keys(fields), `app object ${name}`);
  }
});

test('frozen writeHead public getters and private-map mutation match node', async () => {
  const frozen = Object.freeze({ 'content-type': 'text/plain', 'X-A': '1' });
  const run = (impl) => oneExchange(impl, (req, res, facts) => {
    res.writeHead(200, frozen);
    facts.upper = res.getHeader('X-A');
    facts.lower = res.getHeader('x-a');
    facts.names = res.getHeaderNames();
    facts.headers = plain(res.getHeaders());
    facts.hasStatus = res.hasHeader(':status');
    facts.status = res.getHeader(':status');
    facts.statusCode = res.statusCode;
    facts.hasDate = Object.hasOwn(res.getHeaders(), 'date');
    // node keeps its copy under Symbol(headers); h2lean's is res._headers.
    let map = res._headers;
    if (map === undefined) {
      for (const sym of Object.getOwnPropertySymbols(res)) {
        const candidate = res[sym];
        if (candidate && typeof candidate === 'object' && 'x-a' in candidate) {
          map = candidate;
        }
      }
    }
    map['x-added'] = 'late';
    map['x-a'] = 'mutated';
    res.end('ok');
  });
  const expected = {
    upper: '1', lower: '1', names: ['content-type', 'x-a', ':status'],
    headers: { 'content-type': 'text/plain', 'x-a': '1', ':status': 200 },
    hasStatus: true, status: 200, statusCode: 200, hasDate: false,
    wire: { ':status': 200, 'content-type': 'text/plain', 'x-a': '1' }
  };
  assert.deepStrictEqual(await run(http2), expected);
  assert.deepStrictEqual(await run(h2lean), expected);
});

test('one frozen object reused with 200, 500, 201 on one session', async () => {
  const frozen = Object.freeze({ 'content-type': 'text/plain', 'x-a': '1' });
  const statuses = [200, 500, 201, 200];
  const run = (impl) => {
    const server = impl.createServer((req, res) => {
      res.writeHead(Number(req.url.slice(1)), frozen);
      res.end('ok');
    });
    return (async () => {
      const port = await listen(server);
      const client = http2.connect(`http://127.0.0.1:${port}`);
      client.on('error', () => {});
      const out = [];
      try {
        for (const status of statuses) {
          out.push(await new Promise((resolve, reject) => {
            const req = client.request({ ':path': '/' + status });
            let headers;
            req.on('response', (h) => {
              headers = h;
            });
            req.on('error', reject);
            req.resume();
            req.on('end', () => {
              delete headers.date;
              resolve([headers[':status'], headers['x-a']]);
            });
            req.end();
          }));
        }
      } finally {
        client.destroy();
        await closeServer(server);
      }
      return out;
    })();
  };
  const expected = [[200, '1'], [500, '1'], [201, '1'], [200, '1']];
  assert.deepStrictEqual(await run(http2), expected);
  assert.deepStrictEqual(await run(h2lean), expected);
  assert.deepStrictEqual(Object.keys(frozen), ['content-type', 'x-a']);
});

test('pre-set headers before writeHead do not reuse a frozen view', async () => {
  const frozen = Object.freeze({ 'x-a': '1' });
  const run = (impl) => oneExchange(impl, (req, res, facts) => {
    res.setHeader('x-pre', 'p');
    res.writeHead(200, frozen);
    res.end('ok');
    facts.names = res.getHeaderNames();
  });
  const expected = {
    names: ['x-pre', 'x-a', ':status'],
    wire: { ':status': 200, 'x-pre': 'p', 'x-a': '1' }
  };
  assert.deepStrictEqual(await run(http2), expected);
  assert.deepStrictEqual(await run(h2lean), expected);
});

// One raw HEADERS block off a fresh connection per shape. sendDate is off so the date
// second cannot straddle between the four samples; the generated date is covered above.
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

const SHAPES = {
  compatFrozen: (res) => {
    res.sendDate = false;
    res.writeHead(200, Object.freeze({ 'content-type': 'text/plain', 'x-a': '1' }));
    res.end();
  },
  compatUnfrozen: (res) => {
    res.sendDate = false;
    res.writeHead(200, { 'content-type': 'text/plain', 'x-a': '1' });
    res.end();
  },
  streamFrozen: (res, stream) => {
    stream.respond(Object.freeze({ ':status': 200, 'content-type': 'text/plain', 'x-a': '1' }),
      { endStream: true, sendDate: false });
  },
  streamUnfrozen: (res, stream) => {
    stream.respond({ ':status': 200, 'content-type': 'text/plain', 'x-a': '1' },
      { endStream: true, sendDate: false });
  }
};

test('HEADERS block byte-identical across compat and stream, frozen and unfrozen', async () => {
  const blocks = {};
  for (const [name, handler] of Object.entries(SHAPES)) {
    const server = h2lean.createServer((req, res) => handler(res, res.stream));
    server.on('stream', (stream) => {
      stream.on('error', () => {});
    });
    const port = await listen(server);
    try {
      [blocks[name]] = await rawWireHeads(port, ['/x']);
    } finally {
      await closeServer(server);
    }
  }
  const reference = blocks.compatUnfrozen;
  assert.ok(reference.length > 0);
  for (const [name, hex] of Object.entries(blocks)) {
    assert.strictEqual(hex, reference, `${name} == compatUnfrozen`);
  }
});

test('second frozen writeHead on one session hits the block cache', async () => {
  const frozen = Object.freeze({ 'content-type': 'text/plain', 'x-a': '1' });
  const server = h2lean.createServer((req, res) => {
    res.sendDate = false;
    res.writeHead(200, frozen);
    res.end();
  });
  server.on('stream', (stream) => {
    stream.on('error', () => {});
  });
  const port = await listen(server);
  try {
    // Four streams on one connection/HPACK table: the first two insert into the dynamic
    // table; the third settles and caches, and the fourth must replay those same bytes.
    const blocks = await rawWireHeads(port,
      ['/frozen', '/frozen', '/frozen', '/frozen']);
    assert.strictEqual(blocks[2], blocks[3]);
    assert.notStrictEqual(blocks[0], blocks[3]);
    // Decode the whole sequence with one peer decoder to confirm the cached block still
    // resolves to the same fields against the warmed dynamic table.
    const dec = new Decoder(4096);
    for (const hex of blocks) {
      const buf = Buffer.from(hex, 'hex');
      const out = [];
      dec.decode(buf, 0, buf.length, out);
      assert.deepStrictEqual(out, [':status', '200', 'content-type', 'text/plain',
        'x-a', '1']);
    }
  } finally {
    await closeServer(server);
  }
});

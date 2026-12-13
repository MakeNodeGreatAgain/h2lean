// Measurement of the inbound repeated-field delivery on a live node:http2 binary,
// in both directions, using a hand-built HPACK block: the content-encoding join
// boundary pinned in test/upstream/content-encoding.test.js and cited from
// lib/headers.js. node:http2 only.
//   fnm exec --using=v26.15.0 node tools/probe-ce-join.js [rounds]
'use strict';
const net = require('node:net');
const http2 = require('node:http2');
const f = require('../lib/frames');

const ROUNDS = Number(process.argv[2] || 3);
const REQ_PSEUDO = Buffer.from([
  0x82, 0x84, 0x86, 0x01, 9, ...Buffer.from('localhost', 'latin1')
]);
const RES_PSEUDO = Buffer.from([0x88]); // :status 200

function literal(name, value) {
  const n = Buffer.from(name, 'latin1');
  const v = Buffer.from(value, 'latin1');
  return Buffer.concat([Buffer.from([0, n.length]), n,
    Buffer.from([v.length]), v]);
}
function frame(type, flags, sid, payload) {
  const head = Buffer.alloc(f.HEADER_LEN);
  f.writeHeader(head, 0, payload.length, type, flags, sid);
  return Buffer.concat([head, payload]);
}
function pairs(rawHeaders, name) {
  if (!Array.isArray(rawHeaders)) {
    return `NO-RAW:${rawHeaders}`;
  }
  const out = [];
  for (let i = 0; i < rawHeaders.length; i += 2) {
    if (rawHeaders[i] === name) {
      out.push(rawHeaders[i + 1]);
    }
  }
  return out;
}
function show(value) {
  return JSON.stringify(value === undefined ? '<undefined>' : value);
}
function deadline(promise, ms, label) {
  let timer;
  const guard = new Promise((_, reject) => {
    timer = setTimeout(() => reject(new Error(`timeout: ${label}`)), ms);
  });
  return Promise.race([promise, guard]).finally(() => clearTimeout(timer));
}
const cases = [
  ['ce2', 'content-encoding', ['gzip', 'br']],
  ['ce3', 'content-encoding', ['gzip', 'br', 'deflate']],
  ['ce-empty-second', 'content-encoding', ['gzip', '']],
  ['ce-empty-first', 'content-encoding', ['', 'gzip']],
  ['age2', 'age', ['1', '2']],
  ['xmulti2', 'x-multi', ['first', 'second']]
];

// Request direction: hand-built HEADERS to a live node:http2 server.
async function requestRound(impl, options, name, values) {
  const block = Buffer.concat([REQ_PSEUDO,
    ...values.map((v) => literal(name, v))]);
  let record;
  const done = new Promise((resolve) => {
    let sock;
    const finish = (r) => {
      record = r;
      clearTimeout(timer);
      if (sock) {
        sock.destroy();
      }
      if (srv) {
        srv.close();
      }
      resolve();
    };
    const timer = setTimeout(() => finish('TIMEOUT'), 1500);
    const srv = impl.createServer(options);
    srv.on('error', () => finish('SERVER-ERROR'));
    srv.on('stream', (stream, headers, flags, raw) => {
      const r = `${show(headers[name])}|${JSON.stringify(pairs(raw, name))}`;
      stream.on('error', () => {});
      stream.respond({ ':status': 200 });
      stream.end('ok');
      finish(r);
    });
    srv.listen(0, '127.0.0.1', () => {
      sock = net.connect(srv.address().port, '127.0.0.1', () => {
        sock.write(Buffer.concat([f.PREFACE,
          frame(f.SETTINGS, 0, 0, Buffer.alloc(0)),
          frame(f.HEADERS, f.F_END_HEADERS | f.F_END_STREAM, 1, block)]));
      });
      sock.on('error', () => finish('SOCKET-ERROR'));
    });
  });
  await done;
  return record;
}

// Response direction: hand-built HEADERS from a raw peer to a live node:http2 client.
async function responseRound(impl, options, name, values) {
  const block = Buffer.concat([RES_PSEUDO,
    ...values.map((v) => literal(name, v))]);
  let record;
  await deadline(new Promise((resolve) => {
    let client;
    let finished = false;
    const finish = (r) => {
      if (finished) {
        return;
      }
      finished = true;
      record = r;
      clearTimeout(timer);
      if (client) {
        client.destroy();
      }
      if (raw) {
        raw.close();
      }
      resolve();
    };
    const timer = setTimeout(() => finish('TIMEOUT'), 1500);
    const raw = net.createServer((sock) => {
      let buf = Buffer.alloc(0);
      let pre = f.PREFACE.length;
      let responded = false;
      sock.on('error', () => finish('SOCKET-ERROR'));
      // A node client waits for the peer's SETTINGS before it sends HEADERS.
      sock.write(frame(f.SETTINGS, 0, 0, Buffer.alloc(0)));
      sock.on('data', (chunk) => {
        if (pre > 0) {
          const drop = Math.min(pre, chunk.length);
          chunk = chunk.subarray(drop);
          pre -= drop;
        }
        buf = Buffer.concat([buf, chunk]);
        while (buf.length >= f.HEADER_LEN) {
          const len = (buf[0] << 16) | (buf[1] << 8) | buf[2];
          if (buf.length < f.HEADER_LEN + len) {
            break;
          }
          const type = buf[3];
          buf = buf.subarray(f.HEADER_LEN + len);
          if (type === f.HEADERS && !responded) {
            responded = true;
            sock.write(frame(f.HEADERS, f.F_END_HEADERS | f.F_END_STREAM, 1, block));
          }
        }
      });
    });
    raw.listen(0, '127.0.0.1', () => {
      client = impl.connect(`http://127.0.0.1:${raw.address().port}`, options);
      client.on('error', (err) => finish(`CLIENT-ERROR:${err.code || err.message}`));
      const req = client.request({ ':path': '/' });
      req.on('error', (err) => finish(`REQ-ERROR:${err.code || err.message}`));
      req.on('response', (headers, flags, hdrs) => {
        finish(`${show(headers[name])}|${JSON.stringify(pairs(hdrs, name))}`);
      });
      req.resume();
    });
  }), 1600, 'response-round').catch((err) => {
    record = err.message;
  });
  return record;
}

async function main() {
  const out = { node: process.version, rounds: ROUNDS, modes: {} };
  for (const [mode, options] of [['default', {}],
    ['true', { strictSingleValueFields: true }],
    ['false', { strictSingleValueFields: false }]]) {
    for (const direction of ['request', 'response']) {
      const results = {};
      for (const [tag, name, values] of cases) {
        const seen = [];
        for (let r = 0; r < ROUNDS; r++) {
          const fn = direction === 'request' ? requestRound : responseRound;
          seen.push(await fn(http2, options, name, values));
        }
        results[tag] = seen;
      }
      out.modes[`${mode}/${direction}`] = results;
    }
  }
  process.stdout.write(JSON.stringify(out, null, 1) + '\n');
}
main().catch((err) => {
  console.error(err);
  process.exit(1);
});

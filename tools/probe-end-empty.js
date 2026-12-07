// Scratch probe: variants of an empty end() on a never-responded server stream.
'use strict';
const net = require('node:net');
const http2 = require('node:http2');
const h2lean = require('../index');
const f = require('../lib/frames');

const REQ_NO_ES = Buffer.from([0x82, 0x84, 0x86, 0x01, 9, ...Buffer.from('localhost', 'latin1')]);
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

const CASES = [
  ['end()', (s) => s.end(), false],
  ["end('')", (s) => s.end(''), false],
  ['end(empty buffer)', (s) => s.end(Buffer.alloc(0)), false],
  ['end(null)', (s) => s.end(null), false],
  ['end() ES on HEADERS', (s) => s.end(), true]
];

async function run(impl, name, [label, app, es]) {
  const srv = impl.createServer();
  let ref = null;
  const events = [];
  srv.on('stream', (stream) => {
    ref = stream;
    stream.on('finish', () => events.push('finish'));
    stream.on('close', () => events.push('close'));
    stream.on('aborted', () => events.push('aborted'));
    stream.on('error', (e) => events.push('error:' + e.code));
    app(stream);
  });
  srv.on('error', () => {});
  await new Promise((r) => srv.listen(0, '127.0.0.1', r));
  const seen = [];
  const sock = net.connect(srv.address().port, '127.0.0.1');
  sock.on('error', () => {});
  sock.on('data', (d) => {
    for (let off = 0; off + f.HEADER_LEN <= d.length;) {
      const len = (d[off] << 16) | (d[off + 1] << 8) | d[off + 2];
      const type = d[off + 3], flags = d[off + 4];
      if (off + f.HEADER_LEN + len > d.length) {
        break;
      }
      if (type !== f.SETTINGS || !(flags & f.F_ACK)) {
        seen.push(`${f.FRAME_NAMES ? f.FRAME_NAMES[type] : type}/${flags}`);
      }
      off += f.HEADER_LEN + len;
    }
  });
  await new Promise((r) => sock.on('connect', r));
  sock.write(Buffer.concat([f.PREFACE, (() => {
    const b = Buffer.alloc(f.HEADER_LEN);
    f.writeHeader(b, 0, 0, f.SETTINGS, 0, 0);
    return b;
  })()]));
  await sleep(50);
  sock.write((() => {
    const b = Buffer.alloc(f.HEADER_LEN + REQ_NO_ES.length);
    f.writeHeader(b, 0, REQ_NO_ES.length, f.HEADERS,
      f.F_END_HEADERS | (es ? f.F_END_STREAM : 0), 1);
    REQ_NO_ES.copy(b, f.HEADER_LEN);
    return b;
  })());
  await sleep(200);
  const state = ref ? `hs=${ref.headersSent} closed=${ref.closed} destroyed=${ref.destroyed} rst=${ref.rstCode}` : 'no-stream';
  const before = events.join(',') || '-';
  sock.destroy();
  await sleep(50);
  srv.close();
  await sleep(20);
  console.log(`${name} ${label.padEnd(22)} wire=${seen.join(' ') || '(nothing)'} state=${state} events=${before} ->after=${events.join(',') || '-'}`);
}

(async () => {
  for (const c of CASES) {
    await run(http2, 'node  ', c);
    await run(h2lean, 'h2lean', c);
  }
})();

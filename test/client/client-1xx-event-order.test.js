// Informational HEADERS on the client receive path: node v26.15.0 emits a bare
// 'continue' before the application's 'headers' listener, even though the engine
// emits 'headers' first. ClientHttp2Stream registers handleHeaderContinue on
// 'headers' in its constructor (internal/http2/core.js:3383,3387-3390), so that
// internal listener emits 'continue' inside the 'headers' dispatch, ahead of any
// listener the application added afterwards. The 'headers' event itself keeps
// :status (a number), the raw HEADERS flags and the flat decoded field list
// (`emit(stream, event, obj, flags, headers)`, core.js:453-482).
//
// The raw peer below pins five shapes against both stacks: one 100, two 100s,
// the 100 + DATA session refusal from the bodyless-response rule, and two where
// a CONTINUATION finishes the 100 block. node reports the OR of the block's
// frames (END_STREAM only from the opening HEADERS), so a HEADERS(0) +
// CONTINUATION(END_HEADERS) block reports flags=4, and a padded HEADERS reports
// 12; the stream used to get the opening frame's flags (0 and 8).
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const net = require('node:net');
const http2 = require('node:http2');
const h2lean = require('../../index');
const f = require('../../lib/frames');

// HPACK: :status 100 as a literal with indexed name 8, :status 200 as static 8.
const STATUS100 = Buffer.from([0x18, 3, 0x31, 0x30, 0x30]);
const STATUS200 = Buffer.from([0x88]);

function headerBlock(status) {
  return status === 100 ? STATUS100 : STATUS200;
}

function frame(type, flags, sid, payload) {
  const head = Buffer.alloc(f.HEADER_LEN);
  f.writeHeader(head, 0, payload.length, type, flags, sid);
  return Buffer.concat([head, payload]);
}

function info(status, end) {
  return frame(f.HEADERS, f.F_END_HEADERS | (end ? f.F_END_STREAM : 0), 1,
    headerBlock(status));
}

const shapes = {
  one: [info(100, false), info(200, true)],
  twice: [info(100, false), info(100, false), info(200, true)],
  data: [info(100, false),
    frame(f.DATA, f.F_END_STREAM, 1, Buffer.from('hello', 'latin1')),
    info(200, true)],
  // HEADERS carries no END_HEADERS; the CONTINUATION finishes the 100 block.
  split: [
    frame(f.HEADERS, 0, 1, Buffer.alloc(0)),
    frame(f.CONTINUATION, f.F_END_HEADERS, 1, headerBlock(100)),
    info(200, true)
  ],
  splitPadded: [
    frame(f.HEADERS, f.F_PADDED, 1, Buffer.from([0])),
    frame(f.CONTINUATION, f.F_END_HEADERS, 1, headerBlock(100)),
    info(200, true)
  ]
};

function rawServer(frames) {
  return new Promise((resolve) => {
    const sockets = [];
    const wire = [];
    const srv = net.createServer((sock) => {
      sockets.push(sock);
      sock.on('error', () => {});
      sock.write(frame(f.SETTINGS, 0, 0, Buffer.alloc(0)));
      let gotPreface = false;
      let answered = false;
      let rest = Buffer.alloc(0);
      sock.on('data', (d) => {
        rest = Buffer.concat([rest, d]);
        if (!gotPreface) {
          if (rest.length < f.PREFACE_LEN) {
            return;
          }
          gotPreface = true;
          rest = rest.subarray(f.PREFACE_LEN);
        }
        let off = 0;
        while (off + f.HEADER_LEN <= rest.length) {
          const len = (rest[off] << 16) | (rest[off + 1] << 8) | rest[off + 2];
          const type = rest[off + 3];
          if (off + f.HEADER_LEN + len > rest.length) {
            break;
          }
          if (type === f.RST_STREAM) {
            wire.push(`rst ${rest.readUInt32BE(off + f.HEADER_LEN)}`);
          } else if (type === f.GOAWAY && len >= 8) {
            wire.push(`goaway ${rest.readUInt32BE(off + f.HEADER_LEN + 4)}`);
          }
          off += f.HEADER_LEN + len;
          if (type === f.HEADERS && !answered) {
            answered = true;
            for (const af of frames) {
              sock.write(af);
            }
          }
        }
        rest = rest.subarray(off);
      });
    });
    srv.listen(0, '127.0.0.1', () => resolve({ srv, sockets, wire }));
  });
}

function headerFact(name, args) {
  return `${name} argc=${args.length} ` +
    JSON.stringify({ obj: { ...args[0] }, flags: args[1], raw: args[2] });
}

async function run(impl, frames) {
  const { srv, sockets, wire } = await rawServer(frames);
  try {
    const events = [];
    const sess = impl.connect(`http://127.0.0.1:${srv.address().port}`);
    sess.on('error', (e) => events.push(`session.error ${e.code}`));
    sess.on('close', () => events.push('session.close'));
    const req = sess.request({ ':path': '/', ':method': 'GET' });
    req.on('continue', (...args) => events.push(`continue argc=${args.length}`));
    req.on('headers', (...args) => events.push(headerFact('headers', args)));
    req.on('response', (...args) => events.push(headerFact('response', args)));
    req.on('end', () => events.push('end'));
    req.on('error', (e) => events.push(`error ${e.code}`));
    let closed = false;
    req.on('close', () => {
      closed = true;
      events.push(`close ${req.rstCode}`);
    });
    req.end();
    await new Promise((resolve) => {
      const tick = setInterval(() => {
        if (closed) {
          clearInterval(tick);
          // let the session error and the terminal frames settle before the snapshot
          setTimeout(resolve, 40);
        }
      }, 5);
      setTimeout(() => {
        clearInterval(tick);
        resolve();
      }, 600);
    });
    events.push(`alive ${!sess.destroyed}`);
    for (const w of wire) {
      events.push(`wire ${w}`);
    }
    const out = events.slice();
    sess.destroy();
    return out;
  } finally {
    for (const s of sockets) {
      s.destroy();
    }
    srv.close();
  }
}

// node's transcripts, read off the live binary with the raw peer above.
const expected = {
  one: [
    'continue argc=0',
    'headers argc=3 {"obj":{":status":100},"flags":4,"raw":[":status","100"]}',
    'response argc=3 {"obj":{":status":200},"flags":5,"raw":[":status","200"]}',
    'end', 'close 0', 'alive true'
  ],
  twice: [
    'continue argc=0',
    'headers argc=3 {"obj":{":status":100},"flags":4,"raw":[":status","100"]}',
    'continue argc=0',
    'headers argc=3 {"obj":{":status":100},"flags":4,"raw":[":status","100"]}',
    'response argc=3 {"obj":{":status":200},"flags":5,"raw":[":status","200"]}',
    'end', 'close 0', 'alive true'
  ],
  data: [
    'continue argc=0',
    'headers argc=3 {"obj":{":status":100},"flags":4,"raw":[":status","100"]}',
    'error ERR_HTTP2_ERROR', 'close 2', 'session.error ERR_HTTP2_ERROR',
    'session.close', 'alive false', 'wire goaway 2'
  ],
  split: [
    'continue argc=0',
    'headers argc=3 {"obj":{":status":100},"flags":4,"raw":[":status","100"]}',
    'response argc=3 {"obj":{":status":200},"flags":5,"raw":[":status","200"]}',
    'end', 'close 0', 'alive true'
  ],
  splitPadded: [
    'continue argc=0',
    'headers argc=3 {"obj":{":status":100},"flags":12,"raw":[":status","100"]}',
    'response argc=3 {"obj":{":status":200},"flags":5,"raw":[":status","200"]}',
    'end', 'close 0', 'alive true'
  ]
};

test('1xx informational events keep node\'s order and argument shape', async () => {
  for (const [name, frames] of Object.entries(shapes)) {
    const native = await run(http2, frames);
    assert.deepStrictEqual(native, expected[name], `node ${name}`);
    const ours = await run(h2lean, frames);
    assert.deepStrictEqual(ours, native, `h2lean ${name}`);
  }
});

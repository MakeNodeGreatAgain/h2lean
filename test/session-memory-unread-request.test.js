// Unread inbound DATA charges maxSessionMemory (DIVERGENCES.md 49). node's documented
// contract counts "inbound DATA frames retained by undrained streams" toward the limit
// and rejects new streams while it is exceeded; measured node keeps reading and accepts
// beyond even its advertised window instead (v26.15.0, tools/probe-mem-matrix.js), so
// there is no node arm here: these tests pin h2lean's own budget. The charge is exact
// white-box: wire octets enter at _deliverData and leave at every consumption shape,
// so a missed decrement (stream closed, stream read, queue drained) would hold the
// budget down and refuse every later stream on the connection.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const net = require('node:net');
const f = require('../lib/frames');
const h2lean = require('../index');
const { listen, closeServer } = require('./diff-harness');

// The connection's own first SETTINGS plus this block: GET /, :scheme http from
// the static table, then :authority as a literal with an indexed name.
const REQ = Buffer.from([0x82, 0x84, 0x86, 0x01, 9,
  ...Buffer.from('localhost', 'latin1')]);
const CAP_MB = 3; // h2lean's limit is decimal: 3 000 000 octets
const UPLOAD = 3.5 * 1024 * 1024; // 3 670 016: crosses the 3 000 000 limit while unread
const UNDER = 2.5 * 1024 * 1024; // 2 621 440: stays under it
const WIN = 8 * 1024 * 1024; // both advertised windows: room for the whole upload
const CHUNK = 16384;

function frame(type, flags, sid, payload) {
  const head = Buffer.alloc(f.HEADER_LEN);
  f.writeHeader(head, 0, payload.length, type, flags, sid);
  return Buffer.concat([head, payload]);
}

function wait(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

// A raw peer whose server answers every stream but reads nothing on its own.
// probe(sid) sends HEADERS on that id; the transcript records every RST_STREAM and
// the HEADERS the server answers with. recover(fn) runs fn(streams) between probes
// (the consumption or close step under test).
async function unreadSession(t, octets) {
  return new Promise((resolve, reject) => {
    (async () => {
      const srv = h2lean.createServer({
        maxSessionMemory: CAP_MB,
        settings: { initialWindowSize: WIN }
      });
      const streams = [];
      let session = null;
      srv.on('error', reject);
      srv.on('session', (s) => {
        session = s;
        s.setLocalWindowSize(WIN);
      });
      srv.on('stream', (stream) => {
        streams.push(stream);
        // The response stays open: an ended response resets a request the application
        // never read with RST_STREAM(NO_ERROR) (node's documented behaviour), which
        // would close the queue and return the charge before the test looks at it.
        stream.respond({ ':status': 200 });
      });
      t.after(() => closeServer(srv));
      const port = await listen(srv);

      const sock = net.connect(port, '127.0.0.1');
      t.after(() => sock.destroy());
      sock.on('error', () => {});

      const seen = { rst: [], headers: [] };
      let pending = Buffer.alloc(0);
      sock.on('data', (chunk) => {
        pending = Buffer.concat([pending, chunk]);
        for (;;) {
          if (pending.length < f.HEADER_LEN) {
            return;
          }
          const len = (pending[0] << 16) | (pending[1] << 8) | pending[2];
          if (pending.length < f.HEADER_LEN + len) {
            return;
          }
          const type = pending[3];
          const flags = pending[4];
          const sid = pending.readUInt32BE(5) & 0x7fffffff;
          const payload = pending.subarray(f.HEADER_LEN, f.HEADER_LEN + len);
          pending = pending.subarray(f.HEADER_LEN + len);
          if (type === f.SETTINGS && !(flags & f.F_ACK)) {
          // ACK the server's SETTINGS: until the ACK lands both stacks seed a stream's
          // receive window at the 65535 default, not the advertised 8 MiB.
            sock.write(frame(f.SETTINGS, f.F_ACK, 0, Buffer.alloc(0)));
          } else if (type === f.HEADERS) {
            seen.headers.push(sid);
          } else if (type === f.RST_STREAM) {
            seen.rst.push({ sid, code: payload.readUInt32BE(0) });
          }
        }
      });

      await new Promise((resolve) => sock.once('connect', resolve));
      sock.write(Buffer.concat([f.PREFACE, frame(f.SETTINGS, 0, 0, Buffer.alloc(0))]));
      await wait(200); // the ACK goes out from the data handler above

      sock.write(frame(f.HEADERS, f.F_END_HEADERS, 1, REQ));
      await wait(120);
      const parts = [];
      for (let n = 0; n < octets; n += CHUNK) {
        const size = Math.min(CHUNK, octets - n);
        parts.push(frame(f.DATA, 0, 1, Buffer.alloc(size, 0x61)));
      }
      sock.write(Buffer.concat(parts));
      await wait(250);

      resolve({
        session,
        streams,
        seen,
        probe: (sid) => sock.write(frame(f.HEADERS, f.F_END_HEADERS, sid, REQ)),
        recover: (fn) => fn(streams)
      });
    })().catch(reject);
  });
}

test('unread DATA crosses maxSessionMemory and the next stream is refused until the application reads', async (t) => {
  const state = await unreadSession(t, UPLOAD);
  const { session, seen, probe, recover } = state;

  // The unread charge is exact: every upload octet is queued and charged.
  assert.strictEqual(session._unreadBytes, 3.5 * 1024 * 1024,
    `the unread charge drifted, got ${session._unreadBytes}`);

  probe(3);
  await wait(250);
  assert.deepStrictEqual(seen.rst, [{ sid: 3, code: f.ENHANCE_YOUR_CALM }],
    `the over-budget stream creation is refused, got ${JSON.stringify(seen.rst)}`);
  assert.deepStrictEqual(seen.headers, [1], 'the refused stream is not served');

  // The application finally reads: the charge leaves, so the next stream on the same
  // connection is served.
  recover((streams) => {
    streams[0].on('data', () => {});
  });
  await wait(350);
  assert.strictEqual(session._unreadBytes, 0,
    `reading returned the whole charge, got ${session._unreadBytes}`);
  probe(5);
  await wait(250);
  assert.deepStrictEqual(seen.headers, [1, 5], 'the stream is served after the read');
  assert.deepStrictEqual(seen.rst, [{ sid: 3, code: f.ENHANCE_YOUR_CALM }],
    'no refusal followed the recovery');
});

test('a stream closed with unread data returns its whole charge', async (t) => {
  const state = await unreadSession(t, UPLOAD);
  const { session, seen, probe, recover } = state;

  recover((streams) => {
    // Cancel instead of reading: the queue dies with the stream, the charge must
    // leave with it or the connection stays over budget forever.
    streams[0].close();
  });
  await wait(350);
  assert.strictEqual(session._unreadBytes, 0,
    `the close returned the charge, got ${session._unreadBytes}`);
  probe(3);
  await wait(250);
  assert.deepStrictEqual(seen.headers, [1, 3], 'the next stream is served after the close');
  assert.ok(!seen.rst.some((r) => r.code === f.ENHANCE_YOUR_CALM),
    `no refusal after the close, got ${JSON.stringify(seen.rst)}`);
});

test('an upload under the budget refuses nothing', async (t) => {
  const state = await unreadSession(t, UNDER);
  const { session, seen, probe } = state;

  assert.strictEqual(session._unreadBytes, 2.5 * 1024 * 1024,
    `the under-budget charge is still exact, got ${session._unreadBytes}`);
  probe(3);
  await wait(250);
  assert.deepStrictEqual(seen.headers, [1, 3], 'the under-budget stream is served');
  assert.ok(!seen.rst.some((r) => r.code === f.ENHANCE_YOUR_CALM),
    `no refusal under the budget, got ${JSON.stringify(seen.rst)}`);
});

// Rapid reset on the CLIENT side (CVE-2023-44487): a hostile server answers each request
// with RST_STREAM(CANCEL), making the client allocate and tear down a stream for one 13-octet
// frame. The server budget is measured against node in test/rst-flood.test.js; node's client
// has NO budget at all -- a raw peer sending 3 000 resets in ~16 ms gets no GOAWAY, no error
// and no close from node v26.15.0. h2lean's client uses the same bucket as its server
// (lib/Http2Session.js _chargeRst, RST_BURST/RST_RATE) and closes with the same fatal as the
// server path: GOAWAY(INTERNAL_ERROR) on the wire and ERR_HTTP2_ERROR on the session. That
// difference is a decision, recorded in DIVERGENCES.md 43; RFC 7540 6.4 sets no reset rate.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const net = require('node:net');
const http2 = require('node:http2');
const h2lean = require('../../index');
const f = require('../../lib/frames');
const { closeServer } = require('../diff-harness');

const INTERNAL_ERROR = 2;
const BUDGET = 1000; // nghttp2's NGHTTP2_DEFAULT_STREAM_RESET_BURST, as on the server
const CANCEL = Buffer.from([0, 0, 0, 8]);
const OK_200 = Buffer.from([0x88]); // :status: 200
const REQ = { ':method': 'GET', ':path': '/x', ':scheme': 'http', ':authority': 'localhost' };

function frame(type, flags, sid, payload) {
  const head = Buffer.alloc(f.HEADER_LEN);
  f.writeHeader(head, 0, payload.length, type, flags, sid);
  return Buffer.concat([head, payload]);
}

const delay = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

// A raw peer that sends one CANCEL per client stream as soon as HEADERS for all of them
// arrived, and records the GOAWAY the client answered with. With `answerAfter` it also
// answers the next request normally, so the test can tell a live session from a quiet one.
function rapidPeer(count, answerAfter) {
  return new Promise((resolve) => {
    const sockets = [];
    const got = { headers: 0, goaway: [] };
    const srv = net.createServer((sock) => {
      sockets.push(sock);
      sock.on('error', () => {});
      sock.write(frame(f.SETTINGS, 0, 0, Buffer.alloc(0)));
      let buf = Buffer.alloc(0);
      let preface = false;
      let sent = false;
      sock.on('data', (d) => {
        buf = Buffer.concat([buf, d]);
        if (!preface) {
          if (buf.length < f.PREFACE_LEN) {
            return;
          }
          buf = buf.subarray(f.PREFACE_LEN);
          preface = true;
        }
        while (buf.length >= f.HEADER_LEN) {
          const len = (buf[0] << 16) | (buf[1] << 8) | buf[2];
          if (buf.length < f.HEADER_LEN + len) {
            break;
          }
          const type = buf[3];
          const sid = buf.readUInt32BE(f.HEADER_LEN - 4) & 0x7fffffff;
          const payload = buf.subarray(f.HEADER_LEN, f.HEADER_LEN + len);
          buf = buf.subarray(f.HEADER_LEN + len);
          if (type === f.GOAWAY) {
            got.goaway.push({ last: payload.readUInt32BE(0), code: payload.readUInt32BE(4),
              debug: payload.subarray(8).toString('latin1') });
          } else if (type === f.HEADERS) {
            got.headers++;
            if (answerAfter && sid > count * 2 - 1) {
              sock.write(frame(f.HEADERS, f.F_END_HEADERS | f.F_END_STREAM, sid, OK_200));
            }
          }
        }
        if (!sent && got.headers >= count) {
          sent = true;
          const parts = [];
          for (let i = 0; i < count; i++) {
            parts.push(frame(f.RST_STREAM, 0, i * 2 + 1, CANCEL));
          }
          sock.write(Buffer.concat(parts));
        }
      });
      // A client that ignores the resets still has the socket when the deadline looks.
      setTimeout(() => sock.destroy(), 1500);
    });
    srv.listen(0, '127.0.0.1', () => resolve({ srv, sockets, got }));
  });
}

async function run(impl, count, opts) {
  const { srv, sockets, got } = await rapidPeer(count, opts.answerAfter === true);
  const events = [];
  let sess;
  try {
    sess = impl.connect(`http://127.0.0.1:${srv.address().port}`);
    sess.on('goaway', (code) => events.push(`goaway:${code}`));
    sess.on('error', (e) => events.push(`error:${e.code}`));
    sess.on('close', () => events.push('close'));
    for (let i = 0; i < count; i++) {
      const req = sess.request(REQ);
      req.on('error', () => {});
      req.resume();
    }
    let after = null;
    if (opts.answerAfter) {
      await delay(150);
      after = await new Promise((resolve) => {
        const req = sess.request({ ...REQ, ':path': '/after' });
        req.on('error', (e) => resolve(`error:${e.code}`));
        req.on('response', (headers) => resolve(`response:${headers[':status']}`));
        req.resume();
        setTimeout(() => resolve('timeout'), 600);
      });
    } else if (opts.expectFatal) {
      await new Promise((resolve) => sess.once('close', resolve));
      await delay(20); // let the client's GOAWAY cross to the raw peer
    } else {
      await delay(250);
    }
    // Snapshot before the finally tears the session down: destroy() can emit 'close'
    // synchronously into the same array after the caller's return was evaluated.
    return { events: events.slice(), after, goaway: got.goaway.slice(), headers: got.headers };
  } finally {
    if (sess !== undefined) {
      sess.destroy();
    }
    for (const sock of sockets) {
      sock.destroy();
    }
    await closeServer(srv);
  }
}

test('a full bucket of inbound resets leaves the session usable on both stacks', async () => {
  for (const impl of [h2lean, http2]) {
    const r = await run(impl, BUDGET, { answerAfter: true });
    assert.strictEqual(r.headers, BUDGET + 1, 'not every reset stream reached the client');
    assert.deepStrictEqual(r.events, [], `${impl === http2 ? 'node' : 'h2lean'} reacted to a legal burst`);
    assert.strictEqual(r.after, 'response:200', 'a request after the burst was not answered');
  }
});

test('past the budget h2lean closes as the server path does; node does not react', async () => {
  const loud = await run(h2lean, BUDGET + 200, { expectFatal: true });
  assert.ok(loud.events.some((e) => e.startsWith('error:ERR_HTTP2_ERROR')),
    `the session error is not node's fatal class: ${loud.events}`);
  assert.ok(loud.events.includes('close'), `no session close: ${loud.events}`);
  assert.deepStrictEqual(loud.goaway, [{ last: 0, code: INTERNAL_ERROR,
    debug: 'RST_STREAM: too many resets in a short period' }],
  'the GOAWAY on the wire is not the same fatal the server path sends');

  const quiet = await run(http2, BUDGET + 200, {});
  assert.deepStrictEqual(quiet.events, [], `node reacted to the same burst: ${quiet.events}`);
  assert.deepStrictEqual(quiet.goaway, [], 'node answered the burst with a GOAWAY');
});

test('resets this client sends are not charged against the bucket', async () => {
  // A client cancelling its own requests (load shedding, rejecting a push) sends RST_STREAM;
  // those frames leave through rstStream(), never enter _onRst, and must not spend the budget.
  const sockets = [];
  const got = { resets: 0, answered: false };
  const srv = net.createServer((sock) => {
    sockets.push(sock);
    sock.on('error', () => {});
    sock.write(frame(f.SETTINGS, 0, 0, Buffer.alloc(0)));
    let buf = Buffer.alloc(0);
    let preface = false;
    sock.on('data', (d) => {
      buf = Buffer.concat([buf, d]);
      if (!preface) {
        if (buf.length < f.PREFACE_LEN) {
          return;
        }
        buf = buf.subarray(f.PREFACE_LEN);
        preface = true;
      }
      while (buf.length >= f.HEADER_LEN) {
        const len = (buf[0] << 16) | (buf[1] << 8) | buf[2];
        if (buf.length < f.HEADER_LEN + len) {
          break;
        }
        const type = buf[3];
        const sid = buf.readUInt32BE(f.HEADER_LEN - 4) & 0x7fffffff;
        buf = buf.subarray(f.HEADER_LEN + len);
        if (type === f.RST_STREAM) {
          got.resets++;
        } else if (type === f.HEADERS && sid > BUDGET * 2 + 1) {
          got.answered = true;
          sock.write(frame(f.HEADERS, f.F_END_HEADERS | f.F_END_STREAM, sid, OK_200));
        }
      }
    });
    setTimeout(() => sock.destroy(), 1500);
  });
  await new Promise((resolve) => srv.listen(0, '127.0.0.1', resolve));
  const events = [];
  let sess;
  try {
    sess = h2lean.connect(`http://127.0.0.1:${srv.address().port}`);
    sess.on('goaway', (code) => events.push(`goaway:${code}`));
    sess.on('error', (e) => events.push(`error:${e.code}`));
    // Requests made before 'connect' are only queued; abandoning one then sends no frame
    // at all. Wait for the first flight, then cancel the open streams.
    await new Promise((resolve) => sess.once('connect', resolve));
    const reqs = [];
    for (let i = 0; i < BUDGET + 200; i++) {
      const req = sess.request(REQ);
      req.on('error', () => {});
      reqs.push(req);
    }
    await delay(20);
    for (const req of reqs) {
      req.destroy();
    }
    const status = await new Promise((resolve) => {
      const req = sess.request({ ...REQ, ':path': '/ok' });
      req.on('error', (e) => resolve(`error:${e.code}`));
      req.on('response', (headers) => resolve(headers[':status']));
      req.resume();
      setTimeout(() => resolve('timeout'), 800);
    });
    assert.ok(got.resets >= BUDGET, `only ${got.resets} outbound resets reached the peer`);
    assert.strictEqual(status, 200, 'a request after our own resets was not answered');
    assert.deepStrictEqual(events, [], `outbound resets tripped the bucket: ${events}`);
    assert.ok(got.answered);
  } finally {
    if (sess !== undefined) {
      sess.destroy();
    }
    for (const sock of sockets) {
      sock.destroy();
    }
    await closeServer(srv);
  }
});

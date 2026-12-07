// A compat request that pauses and then reads in small steps must forward the
// pause to the underlying stream: node's compat layer subscribes to the
// request's 'pause'/'resume' events and calls stream.pause()/stream.resume()
// (internal/http2/compat.js:168, 337-338), which readStop()/readStart() the
// stream. Measured against a live node v26.14.0 server with the raw client
// below (scenario source: tools/probe-partial-credit.js): the pause itself is
// synchronous on both stacks -- req.stream.isPaused() is true in the handler
// that just called req.pause() -- and credit already granted before the pause
// may still let the peer finish the current window before the first read. So
// the pin is the forwarded state and the bounded credit, not "no bytes arrive
// while paused". Stream grants stay in half-window steps; the connection grant
// may be larger than node's, which is recorded in DIVERGENCES.md entry 10.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const net = require('node:net');
const http2 = require('node:http2');
const h2lean = require('../index');
const f = require('../lib/frames');
const { listen, closeServer } = require('./diff-harness');

const PREFACE = Buffer.from('PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n');
const REQ = Buffer.from([0x83, 0x86, 0x84, 0x41, 0x09,
  0x6c, 0x6f, 0x63, 0x61, 0x6c, 0x68, 0x6f, 0x73, 0x74]);
const CHUNK = 2048;
const READ_SIZE = 1024;
const READS = 8;
const GAP = 25;
const BODY = 262144;

function frame(type, flags, sid, payload) {
  const out = Buffer.alloc(9 + payload.length);
  f.writeHeader(out, 0, payload.length, type, flags, sid);
  payload.copy(out, 9);
  return out;
}

async function arm(impl) {
  const facts = {
    errors: [], wu: [], pauseSent: null, firstReadSent: null,
    endSent: null, reads: 0, pausedStream: null, resumedStream: null,
    dataWhilePaused: 0
  };
  const server = impl.createServer();
  server.on('error', (err) => facts.errors.push(`server:${err.code || err.message}`));
  server.on('request', (req, res) => {
    req.on('error', () => {});
    let total = 0;
    let paused = false;
    let started = false;
    let reading = false;
    const step = () => {
      reading = true;
      req.read(READ_SIZE);
      reading = false;
      facts.reads++;
      if (facts.reads === 1) {
        facts.firstReadSent = sent;
      }
      if (facts.reads < READS) {
        setTimeout(step, GAP);
      } else {
        facts.endSent = sent;
        // Both stacks forward the request's 'resume' to the stream; h2lean's
        // stream starts consuming on its next tick, node's on resume().
        paused = false;
        req.resume();
        setImmediate(() => {
          facts.resumedStream = req.stream.isPaused();
          res.end('ok');
        });
      }
    };
    req.on('data', (chunk) => {
      total += chunk.length;
      if (paused && !reading) {
        facts.dataWhilePaused++;
      }
      if (!started && total >= 2 * CHUNK) {
        started = true;
        paused = true;
        req.pause();
        facts.pauseSent = sent;
        facts.pausedStream = req.stream.isPaused();
        setTimeout(step, GAP);
      }
    });
  });

  let sent = 0;
  let streamWindow = 65535;
  let connWindow = 65535;
  let acc = Buffer.alloc(0);
  let done;
  const finished = new Promise((resolve) => {
    done = resolve;
  });
  const timer = setTimeout(done, 400);
  const sock = net.connect(await listen(server), '127.0.0.1');
  sock.on('error', (err) => facts.errors.push(`socket:${err.code || err.message}`));

  const push = () => {
    while (sent < BODY && Math.min(streamWindow, connWindow) >= CHUNK) {
      sock.write(frame(f.DATA, 0, 1, Buffer.alloc(CHUNK, 0x61)));
      sent += CHUNK;
      streamWindow -= CHUNK;
      connWindow -= CHUNK;
    }
  };
  sock.on('connect', () => {
    sock.write(Buffer.concat([PREFACE, frame(f.SETTINGS, 0, 0, Buffer.alloc(0))]));
  });
  sock.on('data', (chunk) => {
    acc = Buffer.concat([acc, chunk]);
    for (;;) {
      if (acc.length < f.HEADER_LEN) {
        return;
      }
      f.readHeader(acc, 0);
      const len = f.FH_LEN;
      if (acc.length < f.HEADER_LEN + len) {
        return;
      }
      const type = f.FH_TYPE, flags = f.FH_FLAGS, sid = f.FH_SID;
      const payload = acc.subarray(f.HEADER_LEN, f.HEADER_LEN + len);
      acc = acc.subarray(f.HEADER_LEN + len);
      if (type === f.SETTINGS && !(flags & f.F_ACK)) {
        sock.write(frame(f.SETTINGS, f.F_ACK, 0, Buffer.alloc(0)));
        sock.write(frame(f.HEADERS, f.F_END_HEADERS, 1, REQ));
        push();
      } else if (type === f.WINDOW_UPDATE) {
        const inc = payload.readUInt32BE(0);
        facts.wu.push({ sid, inc });
        if (sid === 0) {
          connWindow += inc;
        } else {
          streamWindow += inc;
        }
        push();
      } else if ((type === f.HEADERS || type === f.DATA) && flags & f.F_END_STREAM) {
        done();
      }
    }
  });
  await finished;
  clearTimeout(timer);
  sock.destroy();
  await closeServer(server);
  return facts;
}

for (const [who, impl] of [['node', http2], ['h2lean', h2lean]]) {
  test(`compat pause forwards to the stream: ${who}`, async () => {
    const facts = await arm(impl);
    assert.deepStrictEqual(facts.errors, []);
    assert.strictEqual(facts.reads, READS);
    assert.ok(facts.pauseSent > 0, `the body reached the handler before the pause: ${facts.pauseSent}`);
    assert.strictEqual(facts.pausedStream, true,
      `${who}: req.pause() did not pause req.stream`);
    assert.strictEqual(facts.dataWhilePaused, 0,
      `${who}: ${facts.dataWhilePaused} body events reached the handler while paused`);
    assert.strictEqual(facts.resumedStream, false,
      `${who}: req.resume() did not resume req.stream`);
    // The grant made at the pause lets the peer finish the pre-pause window;
    // both stacks then stop until the application reads. The bound is two
    // windows: more than that would mean credit kept flowing while paused.
    const extra = facts.firstReadSent - facts.pauseSent;
    assert.ok(extra > 0 && extra <= 2 * 65535,
      `${who}: ${extra} body bytes arrived between the pause and the first read`);
    assert.ok(facts.endSent > facts.firstReadSent,
      `${who}: reading did not resume the body`);
    const stream = facts.wu.filter((e) => e.sid === 1).map((e) => e.inc);
    const conn = facts.wu.filter((e) => e.sid === 0).map((e) => e.inc);
    assert.ok(stream.length > 0, `${who}: no stream credit was granted`);
    assert.ok(stream.every((g) => g >= 32768 && g % 1024 === 0),
      `${who}: stream grants ${stream.join(',')} are not whole half-window steps`);
    assert.ok(conn.every((g) => g >= 32768),
      `${who}: connection grants ${conn.join(',')} are below a half-window`);
  });
}

// Outbound-ACK flood guard (CVE-2019-9512 PING, CVE-2019-9514 SETTINGS) on both roles.
// PING and SETTINGS are the two frames whose answer costs an ACK but needs no stream.
// nghttp2 counts those ACKs from the moment they are queued until they are written and
// refuses the inbound frame that would take the queue to NGHTTP2_DEFAULT_MAX_OBQ_FLOOD_ITEM
// (1000, lib/nghttp2_session.c nghttp2_session_add_ping / _add_settings and the early
// check in session_on_frame_received; NGHTTP2_ERR_FLOODED = -904 in nghttp2.h).
//
// Measured on the pinned node v26.15.0 server and client: one write carrying the preface's
// SETTINGS plus 999 PINGs is answered in full; the 1000th gets GOAWAY(INTERNAL_ERROR),
// empty debug, no ACK at all (even the preface's SETTINGS ACK is dropped) and
// ERR_HTTP2_ERROR "Flooding was detected ..." with errno -904. Ten thousand PINGs paced
// in reads of 500 are all ACKed -- the guard bounds un-drained work, not total work.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const net = require('node:net');
const f = require('../lib/frames');
const h2lean = require('../index');
const { listen, closeServer } = require('./diff-harness');

const INTERNAL_ERROR = 2;
const LIMIT = 1000;
const MSG = 'Flooding was detected in this HTTP/2 session, and it must be closed';
const EMPTY = Buffer.alloc(0);

function frame(type, flags, payload) {
  const b = Buffer.alloc(f.HEADER_LEN + payload.length);
  f.writeHeader(b, 0, payload.length, type, flags, 0);
  payload.copy(b, f.HEADER_LEN);
  return b;
}

function burst(which, count) {
  const parts = [];
  for (let i = 0; i < count; i++) {
    if (which === 'ping') {
      const p = Buffer.alloc(8);
      p.writeUInt32BE(i, 0);
      parts.push(frame(f.PING, 0, p));
    } else {
      // One legal entry; never an ACK, so every frame asks for a fresh SETTINGS ACK.
      parts.push(frame(f.SETTINGS, 0, Buffer.from([0, 6, 0, 0, 0, 0])));
    }
  }
  return parts;
}

// Count only whole frames: a socket data event may end mid-frame.
function reader(type, skip) {
  let acc = Buffer.alloc(0);
  let drop = skip || 0;
  const out = { acks: 0, goaway: null };
  return {
    out,
    feed(d) {
      if (drop !== 0) {
        const cut = Math.min(drop, d.length);
        d = d.subarray(cut);
        drop -= cut;
      }
      acc = Buffer.concat([acc, d]);
      while (acc.length >= f.HEADER_LEN) {
        const len = (acc[0] << 16) | (acc[1] << 8) | acc[2];
        if (acc.length < f.HEADER_LEN + len) {
          return;
        }
        const kind = acc[3], flags = acc[4];
        const payload = acc.subarray(f.HEADER_LEN, f.HEADER_LEN + len);
        acc = acc.subarray(f.HEADER_LEN + len);
        if (kind === type && (flags & f.F_ACK)) {
          out.acks++;
        } else if (kind === f.GOAWAY && out.goaway === null) {
          out.goaway = payload.readUInt32BE(4);
        }
      }
    }
  };
}

function shape(err) {
  return err === null ? null : { code: err.code, message: err.message, errno: err.errno };
}

// The raw peer sends the client preface, its SETTINGS and the flood in ONE write so the
// preface's ACK cannot drain before the flood is parsed -- the boundary measured on node.
// Paced sends start from the same preface but hand over 500 frames per setImmediate.
async function probeServer(impl, which, count, paced) {
  const srv = impl.createServer((_req, res) => res.end('ok'));
  srv.on('error', () => {});
  const errors = [];
  srv.on('sessionError', (e) => errors.push(e));
  srv.on('session', (s) => s.on('error', (e) => errors.push(e)));
  const port = await listen(srv);
  const expected = which === 'ping' ? count : count + 1;
  const out = await new Promise((resolve) => {
    const r = reader(which === 'ping' ? f.PING : f.SETTINGS);
    const sock = net.connect(port, '127.0.0.1');
    let done = false;
    let settle = null;
    const finish = () => {
      if (done) {
        return;
      }
      done = true;
      clearTimeout(deadline);
      if (settle !== null) {
        clearTimeout(settle);
      }
      sock.destroy();
      resolve({ ...r.out, error: shape(errors[0] || null) });
    };
    const deadline = setTimeout(finish, 4000);
    sock.on('error', () => {});
    sock.on('data', (d) => {
      r.feed(d);
      if (r.out.goaway !== null) {
        // one turn for the session's 'error' event, which node emits with the GOAWAY
        settle = setTimeout(finish, 30);
      } else if (r.out.acks >= expected && settle === null) {
        settle = setTimeout(finish, 120);
      }
    });
    sock.on('connect', () => {
      const head = Buffer.concat([f.PREFACE, frame(f.SETTINGS, 0, EMPTY)]);
      const all = burst(which, count);
      if (paced) {
        sock.write(head);
        let off = 0;
        const send = () => {
          const end = Math.min(off + 500, all.length);
          for (let i = off; i < end; i++) {
            sock.write(all[i]);
          }
          off = end;
          if (off < all.length) {
            setImmediate(send);
          }
        };
        send();
      } else {
        sock.write(Buffer.concat([head, ...all]));
      }
    });
  });
  await closeServer(srv);
  return out;
}

// Same frames in the other direction: a raw server sends its SETTINGS and the flood in
// one write, so the client's ACK for those SETTINGS is in the queue with the rest.
async function probeClient(impl, which, count) {
  // A client's first 24 octets are the preface, not a frame.
  const r = reader(which === 'ping' ? f.PING : f.SETTINGS, f.PREFACE.length);
  const sockets = new Set();
  const srv = net.createServer((sk) => {
    sockets.add(sk);
    sk.on('close', () => sockets.delete(sk));
    sk.on('data', (d) => r.feed(d));
    sk.on('error', () => {});
    sk.write(Buffer.concat([frame(f.SETTINGS, 0, EMPTY), ...burst(which, count)]));
  });
  const port = await new Promise((resolve) => {
    srv.listen(0, '127.0.0.1', () => resolve(srv.address().port));
    srv.once('error', () => resolve(0));
  });
  const client = impl.connect(`http://127.0.0.1:${port}`);
  const errors = [];
  client.on('error', (e) => errors.push(e));
  const expected = which === 'ping' ? count : count + 1;
  const out = await new Promise((resolve) => {
    let done = false;
    const finish = () => {
      if (done) {
        return;
      }
      done = true;
      clearTimeout(deadline);
      clearTimeout(settle);
      resolve({ ...r.out, error: shape(errors[0] || null) });
    };
    const settle = setInterval(() => {
      if (r.out.acks >= expected || errors.length > 0) {
        clearInterval(settle);
        setTimeout(finish, 120);
      }
    }, 10);
    const deadline = setTimeout(finish, 4000);
    client.on('close', () => setTimeout(finish, 30));
  });
  client.destroy();
  for (const sk of sockets) {
    sk.destroy();
  }
  await new Promise((resolve) => srv.close(resolve));
  return out;
}

for (const impl of [{ name: 'node', mod: require('node:http2') }, { name: 'h2lean', mod: h2lean }]) {
  test(`${impl.name}: the outbound-ACK flood guard on the server`, async () => {
    for (const which of ['ping', 'settings']) {
      const under = await probeServer(impl.mod, which, LIMIT - 1, false);
      assert.strictEqual(under.error, null, `${which}: ${LIMIT - 1} ACKs were refused`);
      assert.ok(under.goaway === null, `${which}: a GOAWAY followed ${LIMIT - 1} ACKs`);
      // SETTINGS also answers the preface's SETTINGS, PING does not.
      assert.strictEqual(under.acks, LIMIT - 1 + (which === 'settings' ? 1 : 0),
        `${which}: the ${LIMIT - 1} frames were not all answered`);

      const over = await probeServer(impl.mod, which, LIMIT, false);
      assert.strictEqual(over.acks, 0, `${which}: ACKs escaped the flood refusal`);
      assert.strictEqual(over.goaway, INTERNAL_ERROR,
        `${which}: the flood was not stopped with GOAWAY(INTERNAL_ERROR)`);
      assert.deepStrictEqual(over.error, {
        code: 'ERR_HTTP2_ERROR', message: MSG, errno: -904
      }, `${which}: wrong session error`);

      const paced = await probeServer(impl.mod, which, 10 * LIMIT, true);
      assert.strictEqual(paced.error, null, `${which}: paced traffic was refused`);
      assert.ok(paced.goaway === null, `${which}: paced traffic drew a GOAWAY`);
      assert.strictEqual(paced.acks, 10 * LIMIT + (which === 'settings' ? 1 : 0),
        `${which}: paced traffic lost ACKs`);
    }
  });

  test(`${impl.name}: the outbound-ACK flood guard on the client`, async () => {
    for (const which of ['ping', 'settings']) {
      const under = await probeClient(impl.mod, which, LIMIT - 1);
      assert.strictEqual(under.error, null, `${which}: ${LIMIT - 1} ACKs were refused`);
      assert.strictEqual(under.acks, LIMIT - 1 + (which === 'settings' ? 1 : 0),
        `${which}: the ${LIMIT - 1} frames were not all answered`);

      const over = await probeClient(impl.mod, which, LIMIT);
      assert.strictEqual(over.acks, 0, `${which}: ACKs escaped the flood refusal`);
      assert.deepStrictEqual(over.error, {
        code: 'ERR_HTTP2_ERROR', message: MSG, errno: -904
      }, `${which}: wrong session error`);
    }
  });
}

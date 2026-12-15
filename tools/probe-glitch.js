// Probe: the nghttp2 "glitch" rate limiter on a live node:http2 session, for both
// roles and both discarded-frame classes (unknown extension type 0xBF and the
// deprecated PRIORITY frame, RFC 9113 5.5). A raw TCP peer feeds N frames and
// reports the GOAWAY code, its position and the session's own error/events.
// Binary search finds the smallest N that trips the limiter. invocation:
//   node tools/probe-glitch.js [node|h2lean|both] [unknown|priority|both]
'use strict';
const net = require('node:net');
const http2 = require('node:http2');

// h2lean last, so the native module cache is untouched on the node arm
let h2lean = null;
try {
  h2lean = require('../index.js');
} catch {
  h2lean = null;
}

const MAGIC = Buffer.from('PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n');
const SETTINGS = frame(4, 0, 0, Buffer.alloc(0));

function frame(type, flags, sid, payload) {
  const h = Buffer.alloc(9);
  h.writeUIntBE(payload.length, 0, 3);
  h[3] = type;
  h[4] = flags;
  h.writeUInt32BE(sid >>> 0, 5);
  return Buffer.concat([h, payload]);
}

const GLITCH = {
  unknown: () => frame(0xbf, 0, 0, Buffer.alloc(0)),
  priority: () => frame(2, 0, 1, Buffer.from([0x80, 0, 0, 0, 0x0f]))
};

function trial(stack, mod, role, kind, n) {
  return new Promise((resolve) => {
    const got = {
      goaway: null, wireGoaway: null, debug: '', error: null, events: [], fed: 0
    };
    let sock = null;
    let session = null;
    let server = null;
    let buf = Buffer.alloc(0);
    let preface = role === 'server';
    let fired = false;
    let timer = null;

    const finish = () => {
      if (fired) {
        return;
      }
      fired = true;
      clearTimeout(timer);
      if (sock && !sock.destroyed) {
        sock.destroy();
      }
      if (session && !session.destroyed) {
        session.destroy();
      }
      if (server) {
        server.close();
      }
      resolve(got);
    };

    const feed = () => {
      if (!sock || sock.destroyed || fired || got.fed >= n) {
        return;
      }
      const one = GLITCH[kind]();
      const take = Buffer.alloc(Math.min(1000, n - got.fed) * one.length);
      for (let i = 0; i < take.length; i += one.length) {
        one.copy(take, i);
      }
      got.fed += take.length / one.length;
      sock.write(take);
      if (got.fed >= n) {
        timer = setTimeout(finish, 120);
      } else {
        setImmediate(feed);
      }
    };

    const onFrame = (type, payload) => {
      if (type === 7 && got.wireGoaway === null) {
        got.wireGoaway = payload.length >= 8 ? payload.readUInt32BE(4) : -1;
        got.debug = payload.length > 8 ? payload.subarray(8).toString('latin1') : '';
      }
    };

    const onData = (d) => {
      buf = Buffer.concat([buf, d]);
      if (!preface) {
        if (buf.length < 24) {
          return;
        }
        buf = buf.subarray(24);
        preface = true;
        sock.write(SETTINGS);
        feed();
      }
      for (;;) {
        if (buf.length < 9) {
          return;
        }
        const len = buf.readUIntBE(0, 3);
        if (buf.length < 9 + len) {
          return;
        }
        const type = buf[3];
        const payload = buf.subarray(9, 9 + len);
        buf = buf.subarray(9 + len);
        onFrame(type, payload);
      }
    };

    const attach = (s) => {
      session = s;
      s.on('goaway', (code, _last) => {
        got.events.push(`goaway:${code}`);
      });
      s.on('error', (e) => {
        got.events.push('error');
        got.error = {
          code: e.code || e.name, message: e.message, errno: e.errno
        };
      });
      s.on('close', () => {
        got.events.push('close');
        // Give the raw peer a tick to read a GOAWAY queued in the same write batch.
        setTimeout(finish, 100);
      });
    };

    if (role === 'client') {
      server = net.createServer((s) => {
        sock = s;
        sock.on('error', () => {});
        sock.on('data', onData);
      });
      server.listen(0, '127.0.0.1', () => {
        session = mod.connect(`http://127.0.0.1:${server.address().port}`);
        attach(session);
      });
    } else {
      server = mod.createServer();
      server.on('session', attach);
      server.listen(0, '127.0.0.1', () => {
        sock = net.connect(server.address().port, '127.0.0.1', () => {
          sock.on('error', () => {});
          sock.on('data', onData);
          sock.write(Buffer.concat([MAGIC, SETTINGS]));
          feed();
        });
      });
    }
    timer = setTimeout(finish, 600);
  });
}

async function trip(stack, mod, role, kind) {
  let lo = 1;
  let hi = 12000;
  while (lo < hi) {
    const mid = (lo + hi) >> 1;
    const res = await trial(stack, mod, role, kind, mid);
    if (res.wireGoaway !== null) {
      hi = mid;
    } else {
      lo = mid + 1;
    }
  }
  const r = await trial(stack, mod, role, kind, lo);
  return { at: lo, ...r };
}

module.exports = { trial };

if (require.main === module) {
  (async () => {
    const stacks = [['node', http2]];
    if (h2lean) {
      stacks.push(['h2lean', h2lean]);
    }
    for (const [stack, mod] of stacks) {
      for (const role of ['client', 'server']) {
        for (const kind of Object.keys(GLITCH)) {
          if (process.argv[2] && process.argv[2] !== 'both' && process.argv[2] !== stack) {
            continue;
          }
          if (process.argv[3] && process.argv[3] !== 'both' && process.argv[3] !== kind) {
            continue;
          }
          const r = await trip(stack, mod, role, kind);
          console.log(
            `${stack} ${role} ${kind.padEnd(8)} first=${r.at} wire=${r.wireGoaway} ` +
          `debug=${JSON.stringify(r.debug)} events=${r.events.join(',') || '-'} ` +
          `error=${r.error ? `${r.error.code}: ${r.error.message} (errno ${r.error.errno})` : '-'}`
          );
        }
      }
    }
  })().catch((e) => {
    console.error(e);
    process.exitCode = 1;
  });
}

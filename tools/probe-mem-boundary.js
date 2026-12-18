// Scratch probe for SECURITY.md B9: does a read-paused upload trip maxSessionMemory?
// A raw peer uploads 1.5 MiB on one stream; the server application never reads.
// Node charges every queued buffer's full length against maxSessionMemory
// (node_http2.cc IncrementCurrentSessionMemory); h2lean counts only its own buffers
// (_memUsed getter), so read-paused views of socket chunks stay outside the budget.
// Run: node tools/probe-mem-boundary.js        # node arm
//      node tools/probe-mem-boundary.js lean   # h2lean arm
'use strict';
const net = require('node:net');
const http2 = process.argv[2] === 'lean' ? require('../index.js') : require('node:http2');

const TOTAL = 1.5 * 1024 * 1024;
const CHUNK = 16384;
const PREFACE = 'PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n';

function frame(type, flags, sid, payload) {
  const h = Buffer.allocUnsafe(9);
  h.writeUIntBE(payload === null ? 0 : payload.length, 0, 3);
  h[3] = type; h[4] = flags; h.writeUInt32BE(sid, 5);
  return payload === null ? h : Buffer.concat([h, payload]);
}

function literal(name, value) {
  const n = Buffer.from(name), v = Buffer.from(value);
  return Buffer.concat([Buffer.from([0]), Buffer.from([n.length]),
    n, Buffer.from([v.length & 0x7f]), v]);
}
const HEADERS = Buffer.concat([literal(':method', 'GET'), literal(':scheme', 'http'),
  literal(':path', '/'), literal(':authority', 'x')]);

const stackName = process.argv[2] === 'lean' ? 'h2lean' : 'node';
const server = http2.createServer({
  maxSessionMemory: 1, // the option's floor: 1 decimal MB
  settings: { initialWindowSize: 2 * 1024 * 1024 }
});
let sessionRef = null;
server.on('session', (s) => {
  sessionRef = s;
  try {
    s.setLocalWindowSize(2 * 1024 * 1024);
  } catch (e) {
    console.log(`setLocalWindowSize: ${e.code || e.message}`);
  }
});
server.on('stream', (stream) => {
  stream.on('error', (e) => console.log(`streamError ${e.code}: ${e.message}`));
  stream.on('close', () => console.log('stream close'));
  try {
    console.log(`stream window now=${stream.state.localWindowSize} eff=${stream.state.effectiveLocalWindowSize}`);
  } catch { /* stream.state throws after the stream closes */ }
  setTimeout(() => {
    try {
      console.log(`stream window 1s=${stream.state.localWindowSize}`);
    } catch { /* stream.state throws after the stream closes */ }
  }, 1000);
  // Never read. Record the internals once, 1 s in, from the handler side.
  setTimeout(() => {
    try {
      const s = sessionRef;
      console.log(`memUsed=${typeof s._memUsed === 'number' ? s._memUsed : 'n/a'}`);
      const pending = stream._pending;
      let bytes = 0;
      if (Array.isArray(pending)) {
        // _pending entries have three shapes: a raw Buffer, { data, bytes } and a
        // { length, bytes } bookkeeping entry (lib/server/Http2ServerStream.js).
        for (const e of pending) {
          if (typeof e === 'string') {
            bytes += e.length;
          } else if (Buffer.isBuffer(e)) {
            bytes += e.length;
          } else if (e && e.data && e.data.length) {
            bytes += e.data.length;
          } else if (e && typeof e.length === 'number') {
            bytes += e.length;
          }
        }
      }
      console.log(`pendingBytes=${bytes} entries=${Array.isArray(pending) ? pending.length : 0}`);
      let shapes = 0; let blocks = 0;
      if (s._shapes) {
        for (const e of s._shapes.values()) {
          blocks += e.block.byteLength;
          for (const f of e.flat) {
            shapes += f.length;
          }
        }
      }
      console.log(`shapesEntries=${s._shapes ? s._shapes.size : 'n/a'} shapeBlockBytes=${blocks} shapeFieldChars=${shapes}`);
    } catch (e) {
      console.log(`introspect: ${e.code || e.message}`);
    }
    // What the app can still get: attach a reader and count what arrives.
    let delivered = 0;
    stream.on('data', (c) => {
      delivered += c.length;
    });
    setTimeout(() => console.log(`delivered=${delivered}`), 2300);
  }, 1000);
});
server.on('sessionError', (e) => console.log(`sessionError ${e.code}: ${e.message}`));

server.listen(0, '127.0.0.1', () => {
  const port = server.address().port;
  const sock = net.connect(port, '127.0.0.1');
  let budget = 65535; // connection window we may fill; WINDOW_UPDATE(0) refills it
  let streamBudget = 65535; // stream 1 window; WINDOW_UPDATE(1) refills it
  let sent = 0; let prefaceSent = false; let pending = Buffer.alloc(0);
  let open = false; let headersSent = false;

  sock.on('error', (e) => console.log(`peer sock ${e.code}`));
  sock.on('data', (d) => {
    pending = Buffer.concat([pending, d]);
    for (;;) {
      if (!prefaceSent) {
        // The peer may speak first (server SETTINGS): drain nothing, just start our
        // side on the first byte arriving.
        sock.write(PREFACE); sock.write(frame(4, 0, 0, null));
        prefaceSent = true;
      }
      if (pending.length < 9) {
        return;
      }
      const len = pending.readUIntBE(0, 3);
      if (pending.length < 9 + len) {
        return;
      }
      const type = pending[3]; const flags = pending[4];
      const sid = pending.readUInt32BE(5) & 0x7fffffff;
      const body = pending.subarray(9, 9 + len);
      pending = pending.subarray(9 + len);
      if (type === 4 && (flags & 1) === 0) {
        if (!open) {
          // ACK the server's SETTINGS: until the ACK lands, both stacks seed a stream's
          // receive window at the 65535 C++ default, not the advertised value.
          sock.write(frame(4, 1, 0, null));
          // Both stacks apply their SETTINGS option only once the preface completes,
          // so give the 2 MiB window a beat before opening the stream.
          open = true;
          setTimeout(() => {
            sock.write(frame(1, 4, 1, HEADERS)); headersSent = true;
          }, 250);
        }
        if (len >= 6) {
          console.log(`server SETTINGS ${body.toString('hex')}`);
          // The advertised initialWindowSize seeds the stream budget (0x0004 entries).
          for (let i = 0; i + 6 <= len; i += 6) {
            if (body.readUInt16BE(i) === 4) {
              streamBudget = body.readUInt32BE(i + 2);
            }
          }
        }
      } else if (type === 8) {
        if (sid === 0 && len === 4) {
          budget += body.readUInt32BE(0);
          console.log(`WU(0) +${body.readUInt32BE(0)} budget=${budget}`);
        } else if (sid === 1 && len === 4) {
          streamBudget += body.readUInt32BE(0);
        }
      } else if (type === 7) {
        console.log(`GOAWAY raw=${body.toString('hex')} debug=${len > 8 ? body.subarray(8).toString() : ''}`);
      } else if (type === 3) {
        console.log(`RST_STREAM sid=${sid} code=${len === 4 ? body.readUInt32BE(0) : '?'}`);
      }
    }
  });
  const pump = setInterval(() => {
    if (!headersSent) {
      return;
    }
    while (sent < TOTAL && budget >= CHUNK && streamBudget >= CHUNK) {
      sock.write(frame(0, 0, 1, Buffer.alloc(CHUNK, 0x61)));
      sent += CHUNK; budget -= CHUNK; streamBudget -= CHUNK;
    }
  }, 5);
  setTimeout(() => {
    clearInterval(pump);
    console.log(`[${stackName}] sent=${sent}, budgetLeft=${budget}`);
    setTimeout(() => {
      sock.destroy(); server.close();
    }, 800);
  }, 2500);
});

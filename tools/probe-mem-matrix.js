// Scratch probe: does node's maxSessionMemory response depend on the budget size, or
// only on whether the upload exceeds it? A raw peer uploads TOTAL octets on one stream
// to a server whose application never reads. The measured node behaviour (budget 1,
// 1.5 MiB upload): no refusal, the stream receive window silently enlarges and extra
// connection credit is released. This run prints, per arm, the sums of the
// flow-control responses instead of every frame.
// Run: node tools/probe-mem-matrix.js <budgetMB> <totalMB> [lean]
'use strict';
const net = require('node:net');
const lean = process.argv[4] === 'lean';
const http2 = lean ? require('../index.js') : require('node:http2');

const BUDGET_MB = Number(process.argv[2]);
const TOTAL = Number(process.argv[3]) * 1024 * 1024;
// Grant both windows this size when smaller than the upload: the peer then has to
// exceed the advertised window to push the whole upload, which is the violation
// under test.
const GRANT = (process.argv[5] ? Number(process.argv[5]) * 1024 * 1024 : TOTAL);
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

const stackName = lean ? 'h2lean' : 'node';
const server = http2.createServer({
  maxSessionMemory: BUDGET_MB,
  settings: { initialWindowSize: GRANT } // room for the whole burst in the grant
});
let sessionRef = null;
server.on('session', (s) => {
  sessionRef = s;
  try {
    s.setLocalWindowSize(GRANT);
  } catch (e) {
    console.log(`setLocalWindowSize: ${e.code || e.message}`);
  }
});
server.on('sessionError', (e) => console.log(`sessionError ${e.code}: ${e.message}`));
server.on('stream', (stream) => {
  stream.on('error', (e) => console.log(`streamError ${e.code}: ${e.message}`));
  // Trace the window getter against the peer's sent count every 200 ms.
  const trace = setInterval(() => {
    let w = '?';
    try {
      w = stream.state.localWindowSize;
    } catch { /* stream.state throws after the stream closes */ }
    console.log(`  win t=${Date.now() % 100000} sent=${sent} w=${w}`);
  }, 200);
  // Never read until 1.2 s: everything before that is the pressure phase.
  setTimeout(() => {
    // Pressure-phase snapshot: window and WU sums with the app still not reading.
    let w = '?';
    try {
      w = stream.state.localWindowSize;
    } catch { /* stream.state throws after the stream closes */ }
    console.log(`[${stackName}] b=${BUDGET_MB} up=${(TOTAL / 1048576).toFixed(1)}M`
      + ` grant=${(GRANT / 1048576).toFixed(2)}M`
      + ` sent=${sent} PRESSURE w=${w} wu0Sum=${wu0Sum} wu1Sum=${wu1Sum}`);
    clearInterval(trace);
    let delivered = 0;
    stream.on('data', (c) => {
      delivered += c.length;
    });
    setTimeout(() => {
      console.log(`[${stackName}] b=${BUDGET_MB} up=${(TOTAL / 1048576).toFixed(1)}M`
        + ` READBACK delivered=${delivered}/${TOTAL} wu0Sum=${wu0Sum} wu1Sum=${wu1Sum}`
        + ` memUsed=${typeof sessionRef._memUsed === 'number' ? sessionRef._memUsed : 'n/a'} fatal=${fatal}`);
    }, 2200);
  }, 1200);
});

let wu0Sum = 0; let wu1Sum = 0; let fatal = 'no';
let sent = 0; let budget = 0; let streamBudget = 0; let dead = false;
server.listen(0, '127.0.0.1', () => {
  const port = server.address().port;
  const sock = net.connect(port, '127.0.0.1');
  budget = 65535; // connection window we may fill; WINDOW_UPDATE(0) refills it
  streamBudget = 65535; // stream 1 window; WU refills it
  sent = 0; let prefaceSent = false; let pending = Buffer.alloc(0);
  let open = false; let headersSent = false;
  sock.on('error', (e) => {
    fatal = `sock ${e.code}`; dead = true;
  });
  sock.on('data', (d) => {
    pending = Buffer.concat([pending, d]);
    for (;;) {
      if (!prefaceSent) {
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
      if (type !== 8) {
        console.log(`  frame t=${Date.now() % 100000} type=${type} sid=${sid} len=${len} flags=${flags}`);
      }
      if (type === 8 && sid === 0 && len === 4) {
        console.log(`  WU(0) +${body.readUInt32BE(0)} t=${Date.now() % 100000} sent=${sent}`);
      }
      if (type === 4 && (flags & 1) === 0) {
        if (!open) {
          sock.write(frame(4, 1, 0, null));
          open = true;
          setTimeout(() => {
            sock.write(frame(1, 4, 1, HEADERS)); headersSent = true;
          }, 250);
        }
        if (len >= 6) {
          for (let i = 0; i + 6 <= len; i += 6) {
            if (body.readUInt16BE(i) === 4) {
              streamBudget = body.readUInt32BE(i + 2);
            }
          }
        }
      } else if (type === 8) {
        if (sid === 0 && len === 4) {
          budget += body.readUInt32BE(0); wu0Sum += body.readUInt32BE(0);
        } else if (sid === 1 && len === 4) {
          streamBudget += body.readUInt32BE(0); wu1Sum += body.readUInt32BE(0);
          console.log(`  WU(1) +${body.readUInt32BE(0)} t=${Date.now() % 100000} sent=${sent}`);
        }
      } else if (type === 7) {
        fatal = `GOAWAY(${body.readUInt32BE(4)})${len > 8 ? ' ' + body.subarray(8).toString() : ''}`;
        dead = true;
        console.log(`  GOAWAY code=${body.readUInt32BE(4)} debug="${len > 8 ? body.subarray(8).toString() : ''}"`);
      } else if (type === 3) {
        fatal = `RST(${len === 4 ? body.readUInt32BE(0) : '?'})`;
        dead = true;
      }
    }
  });
  const violate = TOTAL > GRANT; // peer knowingly exceeds the advertised window
  const pump = setInterval(() => {
    if (!headersSent || dead) {
      return;
    }
    while (sent < TOTAL && (violate || (budget >= CHUNK && streamBudget >= CHUNK))) {
      sock.write(frame(0, 0, 1, Buffer.alloc(CHUNK, 0x61)));
      sent += CHUNK; budget -= CHUNK; streamBudget -= CHUNK;
    }
  }, 5);
  setTimeout(() => {
    clearInterval(pump);
    sock.destroy(); server.close();
  }, 4800);
});

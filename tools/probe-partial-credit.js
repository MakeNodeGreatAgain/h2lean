'use strict';

// Measures when a server grants receive window credit while its compat request
// is paused and then read in small steps. ARM=native|h2lean.
// Run: ARM=native node tools/probe-partial-credit.js
const net = require('node:net');
const frames = require('../lib/frames');
const http2 = process.env.ARM === 'h2lean' ? require('../index') : require('node:http2');

const t0 = Date.now();
function log(tag, msg) {
  process.stdout.write(`[${tag} ${String(Date.now() - t0).padStart(5)}ms] ${msg}\n`);
}

const BODY = 262144;
const CHUNK = 2048;
const READ_SIZE = 1024;
const READS = 8;
const READ_GAP = 25;

// POST / with :authority localhost, encoded in HPACK static/indexed form.
const HEADERS_BLOCK = Buffer.from([0x83, 0x86, 0x84, 0x41, 0x09,
  0x6c, 0x6f, 0x63, 0x61, 0x6c, 0x68, 0x6f, 0x73, 0x74]);

function frame(dst, off, len, type, flags, sid) {
  frames.writeHeader(dst, off, len, type, flags, sid);
  return off + 9;
}

const server = http2.createServer();
server.on('error', (e) => log('S', `server error ${e.code || e.message}`));
server.on('stream', (stream) => {
  stream.on('error', () => {});
});
server.on('request', (req, res) => {
  log('S', 'handler: subscribe data');
  const st = req.stream || req._stream;
  if (process.env.DEBUG) {
    const op = st.pause.bind(st), or = st.resume.bind(st);
    st.pause = function () {
      log('S', 'stream.pause called'); return op();
    };
    st.resume = function () {
      log('S', 'stream.resume called'); return or();
    };
    if (st.session && st.session._consume) {
      const oc = st.session._consume.bind(st.session);
      st.session._consume = function (s, n) {
        log('S', `_consume(${n}) cs=${s._consumeState} unann=${s._unannounced} from=${new Error().stack.split('\n').slice(2, 5).map((x) => x.trim().split('/').pop()).join(' <- ')}`);
        return oc(s, n);
      };
    }
  }
  let reads = 0;
  let paused = false;
  let total = 0;
  const step = () => {
    const c = req.read(READ_SIZE);
    if (c !== null) {
      total += c.length;
    }
    log('S', `read#${++reads}(${READ_SIZE}) -> ${c === null ? 'null' : c.length} total=${total}`);
    if (reads < READS) {
      setTimeout(step, READ_GAP);
    } else {
      res.end('ok');
      log('S', 'responded');
    }
  };
  setTimeout(() => {
    if (process.env.DEBUG && st.listenerCount !== undefined) {
      log('S', `state cs=${st._consumeState} flowing=${st._flowing} dataListeners=${st.listenerCount('data')} pending=${st._pending && st._pending.length} recvUsed=${st._recvUsed}`);
    }
  }, 50);
  if (process.env.EARLY_PAUSE) {
    req.on('data', (chunk) => {
      total += chunk.length;
      if (process.env.DEBUG) {
        log('S', `data event ${chunk.length} total=${total}`);
      }
    });
    req.pause();
    log('S', `early pause stream.isPaused=${st.isPaused && st.isPaused()}`);
    for (const t of [10, 40, 80, 105]) {
      setTimeout(() => {
        if (!process.env.DEBUG) {
          return;
        }
        log('S', `t${t} reqPaused=${req.isPaused()} reqLen=${req.readableLength} stPaused=${st.isPaused()} stLen=${st.readableLength || 0} stFlow=${st._readableState && st._readableState.flowing} pending=${st._pending && st._pending.length} recvUsed=${st._recvUsed}`);
      }, t);
    }
    setTimeout(() => {
      const c = req.read(READ_SIZE); log('S', `early read -> ${c && c.length}`); res.end('ok');
    }, 100);
    return;
  }
  req.on('data', (chunk) => {
    total += chunk.length;
    if (!paused && total >= 4096) {
      paused = true;
      req.pause();
      log('S', `paused stream.isPaused=${st.isPaused && st.isPaused()}`);
      if (process.env.DEBUG && req._stream !== undefined && req._stream._recvUsed !== undefined) {
        const dbg = req._stream;
        log('S', `paused after ${total} bytes recvUsed=${dbg._recvUsed} unannounced=${dbg._unannounced} localWin=${dbg._state.localWindowSize} connUsed=${dbg.session._connRecvUsed}`);
      } else {
        log('S', `paused after ${total} bytes`);
      }
      setTimeout(step, READ_GAP);
    }
  });
});

server.listen(0, '127.0.0.1', () => {
  const port = server.address().port;
  log('C', `connected to port ${port}`);
  const sock = net.connect(port, '127.0.0.1');
  let buf = Buffer.alloc(0);
  let streamWindow = 65535;
  let connWindow = 65535;
  let sent = 0;
  let settingsSeen = false;
  let done = false;

  const sendData = () => {
    while (sent < BODY && Math.min(streamWindow, connWindow) >= CHUNK) {
      const f = Buffer.alloc(9 + CHUNK);
      const p = frame(f, 0, CHUNK, frames.DATA, 0, 1);
      f.fill(0x61, p);
      sock.write(f);
      sent += CHUNK;
      streamWindow -= CHUNK;
      connWindow -= CHUNK;
    }
    if (sent === BODY && !done) {
      done = true;
      log('C', `body complete (${sent})`);
    }
  };

  const onFrame = (len, type, flags, sid, payload) => {
    if (type === frames.SETTINGS && (flags & 1) === 0) {
      const ack = Buffer.alloc(9);
      frame(ack, 0, 0, frames.SETTINGS, 1, 0);
      sock.write(ack);
      if (!settingsSeen) {
        settingsSeen = true;
        // The preface goes out first, then SETTINGS, then HEADERS.
        const hf = Buffer.alloc(9 + HEADERS_BLOCK.length);
        const p = frame(hf, 0, HEADERS_BLOCK.length, frames.HEADERS, 4, 1);
        HEADERS_BLOCK.copy(hf, p);
        sock.write(hf);
        log('C', 'HEADERS sent');
        sendData();
      }
      return;
    }
    if (type === frames.WINDOW_UPDATE) {
      const inc = (payload[0] & 0x7f) * 0x1000000 + payload.readUIntBE(1, 3);
      if (sid === 0) {
        connWindow += inc;
      } else if (sid === 1) {
        streamWindow += inc;
      }
      log('C', `WINDOW_UPDATE sid=${sid} inc=${inc} sw=${streamWindow} cw=${connWindow}`);
      sendData();
      return;
    }
    if (type === frames.RST_STREAM) {
      log('C', `RST_STREAM sid=${sid} code=${payload.readUInt32BE(0)}`);
    } else if (type === frames.GOAWAY) {
      log('C', `GOAWAY code=${payload.readUInt32BE(0)}`);
    } else if (type === frames.DATA) {
      log('C', `DATA response ${len} bytes`);
    }
  };

  sock.on('data', (chunk) => {
    buf = Buffer.concat([buf, chunk]);
    while (buf.length >= 9) {
      frames.readHeader(buf, 0);
      const len = frames.FH_LEN;
      if (buf.length < 9 + len) {
        break;
      }
      const type = frames.FH_TYPE, flags = frames.FH_FLAGS, sid = frames.FH_SID;
      const payload = buf.subarray(9, 9 + len);
      buf = buf.subarray(9 + len);
      onFrame(len, type, flags, sid, payload);
    }
  });
  sock.on('error', (e) => log('C', `socket error ${e.code || e.message}`));
  sock.on('connect', () => {
    const start = Buffer.alloc(frames.PREFACE_LEN + 9);
    frames.PREFACE.copy(start);
    frame(start, frames.PREFACE_LEN, 0, frames.SETTINGS, 0, 0);
    sock.write(start);
    log('C', 'preface + SETTINGS sent');
  });

  setTimeout(() => {
    sock.destroy();
    server.close();
    log('C', `DONE sent=${sent} streamWindow=${streamWindow} connWindow=${connWindow}`);
  }, 900);
});

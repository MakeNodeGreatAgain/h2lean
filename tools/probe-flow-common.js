// Shared raw HTTP/2 peer for client flow-control probes (DIVERGENCES.md 48, 54, 55).
'use strict';
const net = require('node:net');

const PREFACE = Buffer.from('PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n');
const T = { DATA: 0, HEADERS: 1, RST_STREAM: 3, SETTINGS: 4, PUSH_PROMISE: 5, PING: 6, GOAWAY: 7, WINDOW_UPDATE: 8, CONTINUATION: 9 };
const F = { END_STREAM: 1, ACK: 1, END_HEADERS: 4 };

function frame(type, flags, sid, payload) {
  const p = payload || Buffer.alloc(0);
  const h = Buffer.allocUnsafe(9);
  h.writeUIntBE(p.length, 0, 3);
  h[3] = type;
  h[4] = flags;
  h.writeUInt32BE(sid >>> 0, 5);
  return p.length ? Buffer.concat([h, p]) : h;
}

function settings(entries) {
  const p = Buffer.allocUnsafe(entries.length * 6);
  entries.forEach(([id, val], i) => {
    p.writeUInt16BE(id, i * 6);
    p.writeUInt32BE(val, i * 6 + 2);
  });
  return frame(T.SETTINGS, 0, 0, p);
}

function parse(buf, onFrame) {
  let off = 0;
  while (buf.length - off >= 9) {
    const len = buf.readUIntBE(off, 3);
    if (buf.length - off < 9 + len) {
      break;
    }
    const type = buf[off + 3];
    const flags = buf[off + 4];
    const sid = buf.readUInt32BE(off + 5) & 0x7fffffff;
    const payload = buf.subarray(off + 9, off + 9 + len);
    onFrame(type, flags, sid, payload);
    off += 9 + len;
  }
  return buf.subarray(off);
}

function literal(name, value) {
  const n = Buffer.from(name, 'latin1');
  const v = Buffer.from(value, 'latin1');
  return Buffer.from([0x00, n.length, ...n, v.length, ...v]);
}

// :status 200, indexed static table entry 8
const RESPONSE_200 = Buffer.from([0x88]);
// :method POST :path / :scheme http :authority x
const REQUEST_POST = Buffer.concat([
  Buffer.from([0x83, 0x84, 0x86]),
  literal(':authority', 'x')
]);
// :method GET :path / :scheme http :authority x
const REQUEST_GET = Buffer.concat([
  Buffer.from([0x82, 0x84, 0x86]),
  literal(':authority', 'x')
]);

class RawPeer {
  // role: 'server' (responds to a client's request) or 'client' (uploads to a server)
  constructor(opts = {}) {
    this.role = opts.role || 'server';
    this.ourSettings = opts.ourSettings || [];
    this.total = opts.total || 0;
    this.chunkSize = opts.chunkSize || 16384;
    this.sid = opts.sid || 1;
    this.requestBlock = opts.requestBlock || REQUEST_POST;
    this.events = [];
    this.sent = 0;
    this.t0 = Date.now();
    this.closed = null;
    this.connWin = 65535; // peer's advertised connection window
    this.streamWin = new Map(); // peer's advertised per-stream window
    this.peerInitialWin = 65535; // from peer SETTINGS id 4
    this.socket = null;
    this.sending = false;
    this.responseSent = false;
    this.bodyDone = false;
    this.trace = opts.trace || false;
  }

  log(kind, sid, extra) {
    this.events.push({ t: Date.now() - this.t0, kind, sid, sent: this.sent, ...extra });
    if (this.trace) {
      console.log('  WIRE', this.role, JSON.stringify(this.events[this.events.length - 1]));
    }
  }

  winFor(sid) {
    return this.streamWin.has(sid) ? this.streamWin.get(sid) : this.peerInitialWin;
  }

  maybeSend() {
    if (this.sending || !this.socket || this.bodyDone || !this.total) {
      return;
    }
    this.sending = true;
    while (this.sent < this.total) {
      const avail = Math.min(this.connWin, this.winFor(this.sid));
      if (avail <= 0) {
        break;
      }
      const n = Math.min(this.chunkSize, avail, this.total - this.sent);
      const flags = (this.sent + n === this.total) ? F.END_STREAM : 0;
      const chunk = Buffer.alloc(n, 0x61);
      this.socket.write(frame(T.DATA, flags, this.sid, chunk));
      this.sent += n;
      this.connWin -= n;
      this.streamWin.set(this.sid, this.winFor(this.sid) - n);
      this.log('DATA_SENT', this.sid, { n, sent: this.sent });
    }
    this.sending = false;
  }

  _attach(sock, resolve) {
    this.socket = sock;
    let pending = Buffer.alloc(0);
    let prefaceDone = this.role === 'client';
    if (this.role === 'client') {
      sock.write(PREFACE);
    }
    sock.write(settings(this.ourSettings));
    if (this.role === 'client') {
      const hflags = F.END_HEADERS | (this.total ? 0 : F.END_STREAM);
      sock.write(frame(T.HEADERS, hflags, this.sid, this.requestBlock));
      this.responseSent = true;
      this.maybeSend();
    }
    sock.on('data', (d) => {
      pending = pending.length === 0 ? d : Buffer.concat([pending, d]);
      if (!prefaceDone) {
        if (pending.length < 24) {
          return;
        }
        if (!pending.subarray(0, 24).equals(PREFACE)) {
          this.log('BAD_PREFACE', 0, {});
          sock.destroy();
          return;
        }
        pending = pending.subarray(24);
        prefaceDone = true;
      }
      pending = parse(pending, (type, flags, sid, payload) => {
        this.onFrame(type, flags, sid, payload);
      });
      if (!this.sending && (this.role === 'client' || this.responseSent)) {
        this.maybeSend();
      }
    });
    sock.on('close', (hadError) => {
      this.closed = { t: Date.now() - this.t0, hadError, sent: this.sent };
      if (resolve) {
        resolve(this.closed);
      }
    });
    sock.on('error', (e) => this.log('SOCK_ERROR', 0, { code: e.code }));
  }

  start() {
    return new Promise((resolve) => {
      this.server = net.createServer((sock) => this._attach(sock, resolve));
      this.server.listen(0, '127.0.0.1', () => resolve(null));
    });
  }

  connect(port) {
    this._attach(net.connect(port, '127.0.0.1'));
    return Promise.resolve();
  }

  onFrame(type, flags, sid, payload) {
    if (type === T.SETTINGS) {
      if (flags & F.ACK) {
        this.log('SETTINGS_ACK', sid, {});
        return;
      }
      this.log('SETTINGS', sid, {});
      for (let i = 0; i + 6 <= payload.length; i += 6) {
        const id = payload.readUInt16BE(i);
        const val = payload.readUInt32BE(i + 2);
        if (id === 4) {
          this.peerInitialWin = val;
          this.log('INITIAL_WINDOW_SIZE', sid, { val });
        }
      }
      this.socket.write(frame(T.SETTINGS, F.ACK, 0, Buffer.alloc(0)));
      return;
    }
    if (type === T.WINDOW_UPDATE) {
      const delta = payload.readUInt32BE(0);
      if (sid === 0) {
        this.connWin += delta;
      } else {
        this.streamWin.set(sid, this.winFor(sid) + delta);
      }
      this.log('WINDOW_UPDATE', sid, { delta });
      return;
    }
    if (type === T.HEADERS) {
      this.log('HEADERS', sid, { flags, len: payload.length });
      if (this.role === 'server' && !this.responseSent) {
        this.responseSent = true;
        this.socket.write(frame(T.HEADERS, F.END_HEADERS, sid, RESPONSE_200));
        this.maybeSend();
      }
      return;
    }
    if (type === T.RST_STREAM) {
      this.log('RST_STREAM', sid, { code: payload.readUInt32BE(0) });
      this.bodyDone = true;
      return;
    }
    if (type === T.GOAWAY) {
      this.log('GOAWAY', sid, {
        last: payload.readUInt32BE(0) & 0x7fffffff,
        code: payload.readUInt32BE(4)
      });
      return;
    }
    if (type === T.PING) {
      this.log('PING', sid, { flags });
      if (!(flags & F.ACK)) {
        this.socket.write(frame(T.PING, F.ACK, 0, payload));
      }
      return;
    }
    this.log('FRAME_' + type, sid, { flags, len: payload.length });
  }

  summary() {
    const wu = this.events.filter((e) => e.kind === 'WINDOW_UPDATE');
    const rst = this.events.filter((e) => e.kind === 'RST_STREAM');
    const goaway = this.events.filter((e) => e.kind === 'GOAWAY');
    return {
      sent: this.sent,
      total: this.total,
      windowUpdates: wu.length,
      streamUpdates: wu.filter((e) => e.sid !== 0).length,
      connUpdates: wu.filter((e) => e.sid === 0).length,
      streamTotal: wu.filter((e) => e.sid !== 0).reduce((a, e) => a + e.delta, 0),
      connTotal: wu.filter((e) => e.sid === 0).reduce((a, e) => a + e.delta, 0),
      rst: rst.map((e) => `${e.sid}:${e.code}`),
      goaway: goaway.map((e) => `${e.last}:${e.code}`),
      closed: this.closed
    };
  }

  stop() {
    if (this.socket) {
      this.socket.destroy();
    }
    if (this.server) {
      this.server.close();
    }
  }
}

module.exports = { PREFACE, T, F, frame, settings, parse, literal, RESPONSE_200, REQUEST_GET, REQUEST_POST, RawPeer };

// Scratch probe (gitignored): measure what a LIVE node v26.15.0 http2 CLIENT does when
// a raw h2c peer sends DATA on streams/ids that are not normal open request streams.
// One fresh connection per class. Not shipped, not committed.
'use strict';
const net = require('node:net');
const http2 = require('node:http2');

const T = { DATA:0, HEADERS:1, RST:3, SETTINGS:4, PUSH:5, PING:6, GOAWAY:7, WU:8, CONT:9 };
const END_STREAM = 1, ACK = 1, END_HEADERS = 4;
const PREFACE = Buffer.from('PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n');
const STATUS200 = Buffer.from([0x08, 0x03, 0x32, 0x30, 0x30]); // :status 200, literal w/o indexing, name idx 8

function frame(type, flags, sid, payload) {
  const len = payload ? payload.length : 0;
  const h = Buffer.allocUnsafe(9);
  h.writeUIntBE(len, 0, 3);
  h[3] = type; h[4] = flags; h.writeUInt32BE(sid, 5);
  return payload === null || payload === undefined ? h : Buffer.concat([h, payload]);
}
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

function run(name, scenario, deadline = 900) {
  return new Promise((resolve) => {
    const res = {
      name,
      reqSids: [],
      clientFrames: [],
      sessionErrors: [],
      streamEvents: [],
      goaway: null, // GOAWAY node sent to peer
      rst: [], // RST_STREAM node sent to peer
      connWU: [], // WINDOW_UPDATE(sid 0) node sent to peer (connection credit)
      streamWU: [], // WINDOW_UPDATE(sid != 0)
      notes: [],
      prefaceOk: true
    };
    let sock = null, pending = Buffer.alloc(0), prefaceDone = false, finished = false;
    const ctx = {
      res, client: null,
      send: (f) => {
        if (sock && !sock.destroyed) {
          sock.write(f);
        }
      },
      note: (m) => res.notes.push(m),
      log: (m) => res.notes.push(m),
      request: (headers) => {
        const req = ctx.client.request(headers || { ':path': '/' });
        req.on('response', (h) => res.streamEvents.push(`resp(sid?)=${h[':status']}`));
        req.on('data', () => {});
        req.on('end', () => res.streamEvents.push('end'));
        req.on('close', () => res.streamEvents.push('close'));
        req.on('error', (e) => res.streamEvents.push(`reqerr=${e.code}`));
        return req;
      },
      // respond to a request HEADERS arriving from the client
      respond: (sid, endStream, data) => {
        if (endStream === undefined) {
          endStream = true;
        }
        ctx.send(frame(T.HEADERS, END_HEADERS | (endStream ? END_STREAM : 0), sid, STATUS200));
        if (data) {
          ctx.send(frame(T.DATA, 0, sid, Buffer.isBuffer(data) ? data : Buffer.alloc(data, 0x61)));
        }
      },
      onFrame: null
    };
    ctx.finish = () => {
      if (finished) {
        return;
      } finished = true;
      try {
        if (ctx.client) {
          ctx.client.destroy();
        }
      } catch { /* already destroyed */ }
      try {
        if (sock) {
          sock.destroy();
        }
      } catch { /* already destroyed */ }
      try {
        server.close();
      } catch { /* not listening */ }
      resolve(res);
    };

    const server = net.createServer((s) => {
      sock = s;
      sock.on('error', () => {});
      sock.write(frame(T.SETTINGS, 0, 0)); // our SETTINGS immediately
      sock.on('data', (d) => {
        pending = pending.length ? Buffer.concat([pending, d]) : d;
        if (!prefaceDone) {
          if (pending.length < PREFACE.length) {
            return;
          }
          if (!pending.subarray(0, PREFACE.length).equals(PREFACE)) {
            res.prefaceOk = false;
          }
          pending = pending.subarray(PREFACE.length);
          prefaceDone = true;
        }
        for (;;) {
          if (pending.length < 9) {
            return;
          }
          const len = pending.readUIntBE(0, 3);
          if (pending.length < 9 + len) {
            return;
          }
          const type = pending[3], flags = pending[4], sid = pending.readUInt32BE(5) & 0x7fffffff;
          const p = pending.subarray(9, 9 + len);
          pending = pending.subarray(9 + len);
          const rec = { t: type, f: flags, s: sid, len, at: Date.now() };
          // client HEADERS are requests (odd sids); record regardless of END_STREAM
          if (type === T.HEADERS && (sid & 1) && res.reqSids.indexOf(sid) < 0) {
            res.reqSids.push(sid); res.clientFrames.push(rec);
            if (ctx.onFrame) {
              ctx.onFrame(rec);
            }
            continue;
          }
          if (type === T.SETTINGS && !(flags & ACK)) {
            ctx.send(frame(T.SETTINGS, ACK, 0));
          }
          if (type === T.WU) {
            rec.delta = p.readUInt32BE(0);
            if (sid === 0) {
              res.connWU.push(rec);
            } else {
              res.streamWU.push(rec);
            }
          }
          if (type === T.RST) {
            rec.code = p.readUInt32BE(0); res.rst.push(rec);
          }
          if (type === T.GOAWAY) {
            rec.last = p.readUInt32BE(0); rec.code = p.readUInt32BE(4);
            rec.debug = p.subarray(8).toString('utf8');
            rec.rawHex = p.toString('hex'); res.goaway = rec;
          }
          res.clientFrames.push(rec);
          if (ctx.onFrame) {
            ctx.onFrame(rec);
          }
        }
      });
    });
    server.listen(0, '127.0.0.1', () => {
      const port = server.address().port;
      const client = http2.connect(`http://127.0.0.1:${port}`);
      ctx.client = client;
      client.on('error', (e) => res.sessionErrors.push(`${e.code}: ${e.message}`));
      Promise.resolve(scenario(ctx)).catch((e) => res.notes.push(`scenario threw: ${e.message}`));
      setTimeout(ctx.finish, deadline);
    });
  });
}

function summarize(r) {
  const g = r.goaway ? `GOAWAY(${r.goaway.code},last=${r.goaway.last},debug="${r.goaway.debug}",raw=${r.goaway.rawHex})` : 'none';
  const rst = r.rst.length ? r.rst.map((x) => `RST(${x.s},${x.code})`).join(',') : 'none';
  const cw = r.connWU.length ? r.connWU.map((x) => `${x.s}=${x.delta}`).join(',') : 'none';
  const sw = r.streamWU.length ? r.streamWU.map((x) => `${x.s}=${x.delta}`).join(',') : 'none';
  const se = r.sessionErrors.length ? r.sessionErrors.join(' | ') : 'none';
  const ev = r.streamEvents.length ? r.streamEvents.join(',') : 'none';
  return `${r.name}: goaway=${g}; rst=${rst}; connWU=${cw}; streamWU=${sw}; sessionErr=${se}; stream=${ev}; reqSids=[${r.reqSids}]${r.notes.length ? '; notes=' + r.notes.join(';') : ''}`;
}

// 5 x 16384 = 81920 bytes: crosses the 65535 connection window and forces node's
// WINDOW_UPDATE credit (threshold window/2), so discarded-byte credit is observable.
function dataBurst(ctx, sid, n = 5) {
  const b = Buffer.alloc(16384, 0x78);
  for (let i = 0; i < n; i++) {
    ctx.send(frame(T.DATA, 0, sid, b));
  }
}
const D = Buffer.alloc(64, 0x78); // small payload for the fatal classes

const scenarios = {
  // 1. sid 0
  async sid0(ctx) {
    ctx.onFrame = (f) => {
      if (f.t === T.HEADERS) {
        ctx.respond(f.s, true);
      }
    };
    ctx.request(); await sleep(150);
    ctx.note('send DATA sid=0');
    ctx.send(frame(T.DATA, 0, 0, D));
    await sleep(250);
    ctx.note('second request after abnormal DATA'); ctx.request();
  },
  // 2. even id never promised (two ids, separate sub-runs below)
  async even2(ctx) {
    ctx.onFrame = (f) => {
      if (f.t === T.HEADERS) {
        ctx.respond(f.s, true);
      }
    };
    ctx.request(); await sleep(150);
    ctx.note('send DATA sid=2'); ctx.send(frame(T.DATA, 0, 2, D));
    await sleep(250); ctx.note('second request'); ctx.request();
  },
  async even100(ctx) {
    ctx.onFrame = (f) => {
      if (f.t === T.HEADERS) {
        ctx.respond(f.s, true);
      }
    };
    ctx.request(); await sleep(150);
    ctx.note('send DATA sid=100'); ctx.send(frame(T.DATA, 0, 100, D));
    await sleep(250); ctx.note('second request'); ctx.request();
  },
  // 3. skipped odd ABOVE highest client-opened (client opens 1,3; DATA on 9)
  async oddAbove(ctx) {
    ctx.onFrame = (f) => {
      if (f.t === T.HEADERS) {
        ctx.respond(f.s, true);
      }
    };
    ctx.request(); ctx.request(); await sleep(150);
    ctx.note(`reqSids=${ctx.res.reqSids}; send DATA sid=9`);
    ctx.send(frame(T.DATA, 0, 9, D));
    await sleep(250); ctx.note('third request'); ctx.request();
  },
  // 4. ODD id at/below highest opened that client never used.
  //    node allocates odd ids sequentially (1,3,5,...) so a genuine "hole" is not creatable.
  //    Closest reachable: fully close 1 and 3, keep 5 open, send DATA on 3.
  async oddBelowClosed(ctx) {
    ctx.onFrame = (f) => {
      if (f.t === T.HEADERS) {
        // keep the highest stream open (body), close the rest
        ctx.respond(f.s, f.s < 5);
      }
    };
    ctx.request().end(); ctx.request().end(); ctx.request().end(); await sleep(200);
    ctx.note(`reqSids=${ctx.res.reqSids}; send DATA burst sid=3 (closed, higher 5 open)`);
    dataBurst(ctx, 3);
    await sleep(250); ctx.note('fourth request'); ctx.request();
  },
  // 5. fully CLOSED request stream: client sent END_STREAM, got full response, stream gone.
  async closed(ctx) {
    ctx.onFrame = (f) => {
      if (f.t === T.HEADERS) {
        ctx.respond(f.s, true);
      }
    };
    const req = ctx.request(); req.end(); await sleep(200);
    ctx.note(`reqSids=${ctx.res.reqSids}; send DATA burst sid=1 after full close`);
    dataBurst(ctx, 1);
    await sleep(250); ctx.note('second request'); ctx.request();
  },
  // 6. stream the CLIENT reset (RST_STREAM), later requests still run
  async clientReset(ctx) {
    ctx.onFrame = (f) => {
      if (f.t === T.HEADERS) {
        ctx.respond(f.s, false);
      } // keep response open so stream lives
      if (f.t === T.RST) {
        ctx.note(`peer saw RST sid=${f.s} code=${f.code}`);
      }
    };
    const req = ctx.request(); req.end(); await sleep(100);
    ctx.note(`closing sid=${ctx.res.reqSids[0]} with NGHTTP2_CANCEL(8)`);
    req.close(8); await sleep(120);
    ctx.note(`send DATA burst sid=${ctx.res.reqSids[0]} after client RST`);
    dataBurst(ctx, ctx.res.reqSids[0]);
    await sleep(150);
    ctx.note('later request'); const req2 = ctx.request(); req2.end();
  },
  // 7. half-closed(remote) from client view: client did NOT end; peer response has END_STREAM;
  //    then peer sends DATA. Stream still in client table, local still open.
  async halfClosedRemote(ctx) {
    ctx.onFrame = (f) => {
      if (f.t === T.HEADERS) {
        ctx.respond(f.s, true);
      }
    }; // response END_STREAM, client never req.end()
    ctx.request(); // intentionally no req.end()
    await sleep(200);
    ctx.note(`reqSids=${ctx.res.reqSids}; events=${ctx.res.streamEvents.join(',')}; send DATA burst sid=${ctx.res.reqSids[0]} after peer END_STREAM (client half-closed remote)`);
    dataBurst(ctx, ctx.res.reqSids[0]);
    await sleep(250); ctx.note('second request'); ctx.request();
  },
  // 8. contrast: normal DATA on an open stream (client ended, response body still open)
  async normal(ctx) {
    ctx.onFrame = (f) => {
      if (f.t === T.HEADERS) {
        ctx.respond(f.s, false); dataBurst(ctx, f.s); ctx.send(frame(T.DATA, 1, f.s, null));
      }
    };
    const req = ctx.request(); req.end(); await sleep(250);
    ctx.note('normal stream finished');
  }
};

(async () => {
  console.log(`node=${process.version}`);
  const order = ['sid0','even2','even100','oddAbove','oddBelowClosed','closed','clientReset','halfClosedRemote','normal'];
  for (const k of order) {
    const r = await run(k, scenarios[k]);
    console.log(summarize(r));
  }
})();

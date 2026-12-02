'use strict';
// Which buffer.copy call sites actually fire on a request workload, at what lengths, and
// how many per request. The question a size-dispatched copy has to answer before any
// threshold means anything: what sizes the hot path really copies.
//
// Measured on h2lean against itself (4000 small GETs, 11-octet response body), node
// v26.12.1: 3.00 copies per request, all of them short.
//   session.js       _frame      2.00/req  lengths 11 and 3   (the DATA body under
//        BODY_MIN, staged by copy, and the warmed HPACK block of the response)
//   client-session.js _frame     1.00/req  length 4           (the WINDOW_UPDATE credit)
//   everything else               <0.01/req                   (straddled frames, GOAWAY)
// The inbound header block is not in the list because it never copies: a HEADERS frame
// that arrived whole inside one read is decoded out of the views it came in
// (lib/pieces.js), so _appendHdr runs only for CONTINUATION and split blocks.
// That is what sets the threshold in lib/frames.js copyInto: the sizes that repeat are
// 3, 4 and 11 octets, every one of them below the point where memmove overtakes stores.
//
// It patches Buffer.prototype.copy and lib/frames' copyInto -- so it reports the same
// distribution on a tree that dispatches and on one that does not -- and it captures a
// stack per call, which makes it far too slow to read as a timing. The numbers it prints
// are counts and lengths. OPTIMIZATION.md item 56.
//
//   node tools/probe-copy-sites.js
const path = require('node:path');
const h2 = require('../index.js');
const frames = require('../lib/frames.js');

const hist = new Map();
const origCopy = Buffer.prototype.copy;
const origInto = frames.copyInto;
let on = false;
let busy = false;

function record(site, len) {
  let b = hist.get(site);
  if (!b) {
    b = { n: 0, sum: 0, buckets: new Map() };
    hist.set(site, b);
  }
  b.n++;
  b.sum += len;
  b.buckets.set(len, (b.buckets.get(len) || 0) + 1);
}

// The lib/ call frame that issued the copy, as file:line(function).
function caller() {
  const lines = (new Error().stack || '').split('\n');
  for (let i = 2; i < lines.length && i < 9; i++) {
    const m = /at ([\w$.<>]+) \(([^()]*?lib\/[a-z-]+\.js):(\d+):/.exec(lines[i]);
    if (m) {
      return `${path.basename(m[2])}:${m[3]}(${m[1]})`;
    }
  }
  return 'other';
}

Buffer.prototype.copy = function (target, targetStart, sourceStart, sourceEnd) {
  const from = sourceStart === undefined ? 0 : sourceStart;
  const to = sourceEnd === undefined ? this.length : sourceEnd;
  if (on && !busy) {
    record(caller(), to - from);
  }
  return origCopy.call(this, target, targetStart, from, to);
};

frames.copyInto = function (dst, dstOff, src, srcOff, srcEnd) {
  if (on) {
    record(caller(), srcEnd - srcOff);
    busy = true; // the dispatcher's own long branch reaches Buffer.prototype.copy
    try {
      return origInto(dst, dstOff, src, srcOff, srcEnd);
    } finally {
      busy = false;
    }
  }
  return origInto(dst, dstOff, src, srcOff, srcEnd);
};

const N = 4000;
const BODY = Buffer.from('hello world');
let done = 0;
let t0 = null;

const srv = h2.createServer((req, res) => {
  res.writeHead(200, { 'content-type': 'text/plain' });
  res.end(BODY);
  req.resume();
});

srv.listen(0, '127.0.0.1', () => {
  const sess = h2.connect(`http://127.0.0.1:${srv.address().port}`);
  sess.on('connect', () => {
    on = true;
    hist.clear();
    t0 = process.hrtime.bigint();
    for (let i = 0; i < N; i++) {
      const req = sess.request({ ':path': '/x', ':method': 'GET' });
      req.on('response', () => {});
      req.resume();
      req.on('end', () => {
        req.destroy();
        if (++done === N) {
          finish();
        }
      });
      req.on('error', () => {});
      req.end();
    }
  });
});

function finish() {
  on = false;
  const ns = Number(process.hrtime.bigint() - t0);
  console.log(`${done} requests in ${(ns / 1e6).toFixed(0)} ms (hooked, not a timing)\n`);
  console.log('site                                 calls   /req  avglen  lengths');
  const rows = [...hist.entries()].sort((a, b) => b[1].n - a[1].n);
  let total = 0;
  for (const [site, b] of rows) {
    total += b.n;
    const d = [...b.buckets.entries()]
      .sort((a, c) => a[0] - c[0])
      .map(([len, v]) => `${len}:${v}`).join(' ');
    console.log(`${site.padEnd(33)} ${String(b.n).padStart(6)} ${(b.n / done)
      .toFixed(2).padStart(6)} ${(b.sum / b.n).toFixed(1).padStart(7)}  ${d}`);
  }
  console.log(`\ntotal ${total} copies, ${(total / done).toFixed(2)} per request`);
  srv.close();
  process.exit(0);
}

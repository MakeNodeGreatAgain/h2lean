// Probe: 1 MiB fast-reader WINDOW_UPDATE cadence, node vs h2lean (DIVERGENCES.md 48).
// Usage: node tools/probe-flow-cadence.js node|h2lean [total]
'use strict';
const http2 = require(process.argv[2] === 'h2lean' ? '../index' : 'node:http2');
const { RawPeer } = require('./probe-flow-common');

const STACK = process.argv[2] === 'h2lean' ? 'h2lean' : 'node';
const TOTAL = Number(process.argv[3] || 1048576);
const CHUNK = 16384;

(async () => {
  const peer = new RawPeer({ role: 'server', total: TOTAL, chunkSize: CHUNK });
  await peer.start();
  const client = http2.connect(`http://127.0.0.1:${peer.server.address().port}`);
  client.on('error', (e) => console.log('session.error', e.code, e.message));
  const req = client.request({ ':path': '/' });
  let ended = false;
  req.on('response', () => req.on('data', () => {}));
  req.on('end', () => {
    ended = true;
  });
  req.on('error', (e) => console.log('req.error', e.code, e.message));
  req.end();
  await new Promise((r) => {
    const t = setInterval(() => {
      if (ended || peer.sent === TOTAL) {
        clearInterval(t); r();
      }
    }, 10);
    setTimeout(() => {
      clearInterval(t); r();
    }, 5000);
  });
  await new Promise((r) => setTimeout(r, 60));
  const wu = peer.events.filter((e) => e.kind === 'WINDOW_UPDATE');
  const result = {
    stack: STACK, total: TOTAL, chunk: CHUNK, sent: peer.sent, ended,
    summary: peer.summary(),
    streamDeltas: wu.filter((e) => e.sid !== 0).map((e) => e.delta),
    connDeltas: wu.filter((e) => e.sid === 0).map((e) => e.delta),
    wu: wu.map((e) => ({ t: e.t, sid: e.sid, delta: e.delta, sent: e.sent }))
  };
  const hist = (a) => a.reduce((m, d) => (m[d] = (m[d] || 0) + 1, m), {});
  console.log(JSON.stringify({
    stack: STACK, sent: peer.sent, ended, windowUpdates: wu.length,
    streamUpdates: result.streamDeltas.length, streamTotal: result.streamDeltas.reduce((a, b) => a + b, 0),
    streamHist: hist(result.streamDeltas),
    connUpdates: result.connDeltas.length, connTotal: result.connDeltas.reduce((a, b) => a + b, 0),
    connHist: hist(result.connDeltas),
    first10: result.wu.slice(0, 10), last6: result.wu.slice(-6),
    goaway: result.summary.goaway, rst: result.summary.rst
  }, null, 1));
  peer.stop();
  client.destroy();
  await new Promise((r) => peer.server.close(() => r()));
})().catch((e) => {
  console.error(e); process.exit(1);
});

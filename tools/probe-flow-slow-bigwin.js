// Probe: slow consumer with a larger client stream window (setLocalWindowSize(262144)),
// comparing the connection WINDOW_UPDATE trigger (DIVERGENCES.md 55).
// Usage: node tools/probe-flow-slow-bigwin.js node|h2lean
'use strict';
const http2 = require(process.argv[2] === 'h2lean' ? '../index' : 'node:http2');
const { RawPeer } = require('./probe-flow-common');
const STACK = process.argv[2] === 'h2lean' ? 'h2lean' : 'node';
const TOTAL = 262144;
const CHUNK = 16384;

(async () => {
  const peer = new RawPeer({ role: 'server', total: TOTAL, chunkSize: CHUNK });
  await peer.start();
  const client = http2.connect(`http://127.0.0.1:${peer.server.address().port}`);
  client.on('error', (e) => console.log('session.error', e.code, e.message));
  const app = [];
  await new Promise((r) => client.once('connect', r));
  client.setLocalWindowSize(TOTAL);
  await new Promise((r) => setTimeout(r, 40));
  const req = client.request({ ':path': '/' });
  req.on('response', () => {
    req.on('data', (c) => {
      app.push({ t: Date.now() - peer.t0, n: c.length, win: req.state.localWindowSize });
      req.pause();
      setTimeout(() => req.resume(), 150);
    });
  });
  req.on('end', () => app.push({ t: Date.now() - peer.t0, end: true }));
  req.on('error', (e) => app.push({ t: Date.now() - peer.t0, err: e.code }));
  req.end();
  await new Promise((r) => setTimeout(r, 4200));
  const wu = peer.events.filter((e) => e.kind === 'WINDOW_UPDATE')
    .map((e) => ({ t: e.t, sid: e.sid, delta: e.delta, sent: e.sent }));
  console.log(JSON.stringify({
    stack: STACK, sent: peer.sent, total: TOTAL, wuCount: wu.length,
    streamTotal: wu.filter((e) => e.sid !== 0).reduce((a, e) => a + e.delta, 0),
    connTotal: wu.filter((e) => e.sid === 0).reduce((a, e) => a + e.delta, 0),
    wu, app: app.filter((e) => e.end || e.err || e.win !== undefined)
  }, null, 1));
  peer.stop();
  client.destroy();
  await new Promise((r) => peer.server.close(() => r()));
})().catch((e) => {
  console.error(e); process.exit(1);
});

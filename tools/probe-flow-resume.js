// Probe: parked 65535 then one resume, node vs h2lean (DIVERGENCES.md 48).
// Usage: node tools/probe-flow-resume.js node|h2lean
'use strict';
const { RawPeer } = require('./probe-flow-common');
const http2 = require(process.argv[2] === 'h2lean' ? '../index' : 'node:http2');
const STACK = process.argv[2] === 'h2lean' ? 'h2lean' : 'node';
(async () => {
  const peer = new RawPeer({ role: 'server', total: 65535 * 2, chunkSize: 16384 });
  await peer.start();
  const client = http2.connect(`http://127.0.0.1:${peer.server.address().port}`);
  const req = client.request({ ':path': '/' });
  const events = [];
  const at = (k, v) => events.push({ t: Date.now() - peer.t0, k, ...v });
  req.on('response', () => {
    setTimeout(() => {
      req.on('data', (c) => at('data', { n: c.length, win: req.state.localWindowSize, rlen: req.readableLength }));
      at('resume', {});
      req.resume();
    }, 200);
  });
  req.on('end', () => at('end', { win: req.state.localWindowSize }));
  req.end();
  await new Promise((r) => setTimeout(r, 1200));
  console.log(JSON.stringify({ stack: STACK, sent: peer.sent,
    wu: peer.events.filter((e) => e.kind === 'WINDOW_UPDATE').map((e) => ({ t: e.t, sid: e.sid, delta: e.delta, sent: e.sent })),
    events }, null, 1));
  peer.stop(); client.destroy();
  await new Promise((r) => peer.server.close(() => r()));
})().catch((e) => {
  console.error(e); process.exit(1);
});

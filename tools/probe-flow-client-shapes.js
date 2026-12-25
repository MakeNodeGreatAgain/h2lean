// Probe: client consumption shapes (a-e), node vs h2lean (DIVERGENCES.md 48).
// Usage: node tools/probe-flow-client-shapes.js node|h2lean [shape]
'use strict';
const http2 = require(process.argv[2] === 'h2lean' ? '../index' : 'node:http2');
const { RawPeer } = require('./probe-flow-common');

const STACK = process.argv[2] === 'h2lean' ? 'h2lean' : 'node';
const ONLY = process.argv[3];
const TOTAL = 5 * 16384; // 81920 = 5 x 16 KiB, > the 65535 default window
const CHUNK = 16384;
const WATCH = 2500;

async function run(shape) {
  const peer = new RawPeer({ role: 'server', total: TOTAL, chunkSize: CHUNK });
  await peer.start();
  const port = peer.server.address().port;
  const events = [];
  const at = (k, v) => events.push({ t: Date.now() - peer.t0, k, ...v });
  const client = http2.connect(`http://127.0.0.1:${port}`);
  client.on('error', (e) => at('session.error', { code: e.code, msg: e.message }));
  client.on('close', () => at('session.close', {}));
  client.on('goaway', (code, last) => at('session.goaway', { code, last }));
  const req = client.request({ ':path': '/' });

  req.on('response', (h) => {
    at('response', { status: h[':status'], win: req.state && req.state.localWindowSize });
    if (shape === 'a') {
      req.on('data', (c) => at('app.data', { n: c.length, win: req.state && req.state.localWindowSize }));
    } else if (shape === 'c') {
      req.on('data', (c) => {
        at('app.data', { n: c.length, win: req.state && req.state.localWindowSize });
        req.pause();
        setTimeout(() => {
          at('app.resume', {});
          req.resume();
        }, 150);
      });
    } else if (shape === 'd') {
      setTimeout(() => {
        at('app.close', { win: req.state && req.state.localWindowSize });
        if (typeof req.close === 'function') {
          req.close(http2.constants.NGHTTP2_CANCEL);
        } else {
          req.destroy();
        }
      }, 250);
    } else if (shape === 'e') {
      // unread body, poll state each turn
      let turns = 0;
      const poll = () => {
        at('poll', { win: req.state && req.state.localWindowSize, rlen: req.readableLength });
        if (++turns < 14) {
          setImmediate(poll);
        }
      };
      setImmediate(poll);
    }
  });
  req.on('end', () => at('req.end', { win: req.state && req.state.localWindowSize }));
  req.on('error', (e) => at('req.error', { code: e.code, msg: e.message }));
  req.on('close', () => at('req.close', { win: req.state && req.state.localWindowSize, rlen: req.readableLength }));
  req.end();

  await new Promise((r) => setTimeout(r, WATCH));
  const wu = peer.events.filter((e) => e.kind === 'WINDOW_UPDATE');
  const out = {
    stack: STACK,
    shape,
    peer: peer.summary(),
    wu: wu.map((e) => ({ t: e.t, sid: e.sid, delta: e.delta, sent: e.sent })),
    dataFrames: peer.events.filter((e) => e.kind === 'DATA_SENT').map((e) => ({ t: e.t, n: e.n, sent: e.sent })),
    app: events.filter((e) => e.k !== 'poll'),
    polls: events.filter((e) => e.k === 'poll')
  };
  peer.stop();
  client.destroy();
  await new Promise((r) => peer.server.close(() => r()));
  return out;
}

(async () => {
  const shapes = ONLY ? [ONLY] : ['a', 'b', 'c', 'd', 'e'];
  const results = {};
  for (const s of shapes) {
    results[s] = await run(s);
  }
  for (const s of shapes) {
    const r = results[s];
    console.log(`\n=== ${STACK} shape ${s} ===`);
    console.log('peer:', JSON.stringify(r.peer));
    console.log('DATA_SENT:', JSON.stringify(r.dataFrames));
    console.log('WINDOW_UPDATE:', JSON.stringify(r.wu));
    console.log('app events:', JSON.stringify(r.app));
    if (r.polls.length) {
      console.log('polls:', JSON.stringify(r.polls));
    }
  }
})().catch((e) => {
  console.error(e); process.exit(1);
});

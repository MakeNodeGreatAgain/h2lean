// Showcase arm: node:http2, the stream (Http2Stream) API -- h2c, big-window
// variant. This is a byte-copy of srv-node-h2-strm.js with one added line in
// the server setup: `server.on('session', ...)` raises the server's local
// connection window to 2**20 once per session, before measurement. That line
// is the only difference from the base arm.
//
//   PORT=8903 BODY=262144 DURATION=8000 node bench/showcase/srv-node-h2-strm-bigwin.js
const http2 = require('node:http2');

const PORT = Number(process.env.PORT || 8903);
const BODY = Number(process.env.BODY || 0);
const DURATION = Number(process.env.DURATION || 8000);

const PAYLOAD = BODY > 0 ? Buffer.alloc(BODY, 0x61) : null;
const HEADERS = {
  ':status': 200,
  'content-type': 'text/plain',
  server: 'node-http2-stream',
  'x-trace': '0123456789abcdef0123456789abcdef'
};
if (PAYLOAD) {
  HEADERS['content-length'] = String(BODY);
}
const FROZEN = Object.freeze(HEADERS);

const cpu0 = process.cpuUsage();
let req = 0;
const t0 = Number(process.hrtime.bigint());
const server = http2.createServer();
server.on('session', (session) => session.setLocalWindowSize(2 ** 20));
server.on('stream', (stream) => {
  stream.on('error', () => {});
  stream.resume();
  req++;
  if (PAYLOAD) {
    stream.respond(FROZEN);
    stream.end(PAYLOAD);
  } else {
    stream.respond(FROZEN, { endStream: true });
  }
});
server.listen(PORT, '127.0.0.1', () => {
  console.log('listening ' + PORT);
  setTimeout(() => {
    const cpu = process.cpuUsage(cpu0);
    const wall = (Number(process.hrtime.bigint()) - t0) / 1e6;
    const cpuMs = (cpu.user + cpu.system) / 1000;
    console.log(`[node:http2 stream] cpuPerReq=${(cpuMs * 1000 / (req || 1)).toFixed(2)}us ` +
                `busy=${(cpuMs * 100 / wall).toFixed(1)}% req=${req}`);
    process.exit(0);
  }, DURATION);
});

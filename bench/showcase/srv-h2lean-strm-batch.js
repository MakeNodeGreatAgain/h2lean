// Showcase arm: h2lean, the stream (Http2Stream) API -- h2c, with the batched
// tick pump opted in (`batchNextTick: true`). This is the real-world shape of an
// application that takes the opt-in: every deferred callback the session schedules
// runs through lib/fast-tick.js's shared pump, one real process.nextTick per event-
// loop turn instead of one per callback. Shaped exactly like srv-h2lean-strm.js;
// the only difference is the createServer option (OPTIMIZATION.md item 47).
//
//   PORT=8908 BODY=262144 DURATION=8000 node bench/showcase/srv-h2lean-strm-batch.js
const h2lean = require('../../index');

const PORT = Number(process.env.PORT || 8908);
const BODY = Number(process.env.BODY || 0);
const DURATION = Number(process.env.DURATION || 8000);

const PAYLOAD = BODY > 0 ? Buffer.alloc(BODY, 0x61) : null;
const HEADERS = {
  ':status': 200,
  'content-type': 'text/plain',
  server: 'h2lean-stream-batch',
  'x-trace': '0123456789abcdef0123456789abcdef'
};
if (PAYLOAD) {
  HEADERS['content-length'] = String(BODY);
}
const FROZEN = Object.freeze(HEADERS);

const cpu0 = process.cpuUsage();
let req = 0;
const t0 = Number(process.hrtime.bigint());
const server = h2lean.createServer({ batchNextTick: true });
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
    console.log(`[h2lean stream batch] cpuPerReq=${(cpuMs * 1000 / (req || 1)).toFixed(2)}us ` +
                `busy=${(cpuMs * 100 / wall).toFixed(1)}% req=${req}`);
    process.exit(0);
  }, DURATION);
});

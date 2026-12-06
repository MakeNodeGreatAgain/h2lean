// Client-side stream event order probe. Drives a native node:http2 server and
// one client implementation, and prints every 'finish'/'end'/'close'/'aborted'
///'error' event with its setImmediate turn. A process.nextTick fence is queued
// after every event: an event printed before the fence of the previous one was
// scheduled in the same nextTick wave; one printed after it came from a later
// wave. That is the grouping a batched tick route has to reproduce.
//   node tools/probe-client-close-order.js <scenario> [native|h2lean]
// scenarios: normal, reset, destroy, abort, resetFromServer, postReset
'use strict';

const http2 = require('node:http2');

const SCENARIO = process.argv[2] || 'normal';
const impl = process.argv[3] === 'h2lean' ? require('../index') : http2;
const log = [];
let turn = 0;
function turns() {
  turn++;
  setImmediate(turns);
}
setImmediate(turns);
function rec(label, name, detail) {
  log.push(`${label}.${name}${detail || ''} (t=${turn})`);
}

const server = http2.createServer();
server.on('stream', (stream) => {
  stream.respond({ ':status': 200 });
  if (SCENARIO === 'resetFromServer') {
    setTimeout(() => stream.close(8), 5);
    stream.write('part');
    return;
  }
  if (['reset', 'destroy', 'abort', 'postReset'].includes(SCENARIO)) {
    setTimeout(() => stream.end('body'), 40);
    return;
  }
  stream.end('body');
});
server.listen(0, '127.0.0.1', () => {
  const client = impl.connect(`http://127.0.0.1:${server.address().port}`);
  client.on('error', (e) => rec('session', 'error', ` ${e.code}`));
  const headers = SCENARIO === 'postReset'
    ? { ':method': 'POST', ':path': '/x', ':scheme': 'http', ':authority': 'localhost' }
    : { ':method': 'GET', ':path': '/x', ':scheme': 'http', ':authority': 'localhost' };
  const req = client.request(headers);
  for (const name of ['aborted', 'finish', 'end', 'close', 'error', 'response', 'drain']) {
    req.on(name, (a) => {
      const detail = name === 'error' ? ` ${a.code}`
        : name === 'response' ? ` ${a[':status']}` : '';
      rec('req', name, detail);
      process.nextTick(() => rec('fence', name));
    });
  }
  req.on('data', (chunk) => rec('req', `data(${chunk.length})`));
  if (SCENARIO === 'postReset') {
    req.write('body-part');
    req.on('response', () => setTimeout(() => req.close(8), 0));
  } else if (SCENARIO === 'reset' || SCENARIO === 'resetFromServer') {
    req.on('response', () => setTimeout(() => req.close(8), SCENARIO === 'reset' ? 0 : 12));
  } else if (SCENARIO === 'destroy') {
    req.on('response', () => setTimeout(() => req.destroy(), 0));
  } else if (SCENARIO === 'abort') {
    const ac = new AbortController();
    req.on('response', () => setTimeout(() => ac.abort(), 0));
  }
  setTimeout(() => {
    console.log(`--- ${impl === http2 ? 'node:http2' : 'h2lean'} ${SCENARIO}`);
    console.log(log.join('\n'));
    client.destroy();
    server.close();
    process.exit(0);
  }, 150);
});

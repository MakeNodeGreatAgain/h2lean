// #66885: node's closeSession clears the idle timeout and its 'timeout' listeners
// BEFORE setting SESSION_FLAGS_DESTROYED, because setStreamTimeout is a no-op once the
// session is destroyed (internal/http2/core.js:1256-1267 and
// internal/stream_base_commons.js:245-277 on v26.15.0). A destroyed session then
// reports timeout 0 and keeps no timer: the native timeout's callback closes over
// the session, so leaving it armed retains the whole session until it fires.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const { createHook } = require('node:async_hooks');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer, request } = require('../diff-harness');

const GET = { ':method': 'GET', ':path': '/', ':scheme': 'http', ':authority': 'localhost' };
const TIMEOUT = 5000;

test('destroy() releases the client idle timer and clears timeout state', async (t) => {
  const server = http2.createServer();
  server.on('request', (_req, res) => res.end('ok'));
  t.after(() => closeServer(server));
  const port = await listen(server);

  // getActiveResourcesInfo() omits unref'd timers, and the client arms its idle
  // timeout unref'd; the async hook sees them all, including the cleared ones.
  const live = new Map(); // asyncId -> timer duration
  const hook = createHook({
    init(id, type, _trigger, resource) {
      if (type === 'Timeout') {
        live.set(id, resource !== undefined ? resource._idleTimeout : -1);
      }
    },
    destroy(id) {
      live.delete(id);
    }
  }).enable();
  t.after(() => hook.disable());
  const armed = () => [...live.values()].filter((ms) => ms === TIMEOUT).length;

  const client = h2lean.connect(`http://127.0.0.1:${port}`);
  t.after(() => client.destroy());
  await request(client, GET);
  client.setTimeout(TIMEOUT, () => {});
  assert.ok(armed() >= 1, 'setTimeout armed a 5 s timer');

  client.destroy();
  await new Promise((r) => client.once('close', r));
  // async_hooks delivers a cleared timer's destroy event on a later tick.
  await new Promise((r) => setTimeout(r, 20));

  assert.strictEqual(client.timeout, 0, 'node reads 0 after destroy');
  assert.strictEqual(client.listenerCount('timeout'), 0, 'node drops timeout listeners');
  assert.strictEqual(client._idleTimer, null, 'the stored timer handle is released');
  assert.strictEqual(armed(), 0, 'no 5 s timer survives the destroyed session');
});

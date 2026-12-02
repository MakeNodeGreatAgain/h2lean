const test = require('node:test');
const assert = require('node:assert');
const { Duplex } = require('node:stream');
const { listen, connect, request, closeServer } = require('./diff-harness');
const h2lean = require('../index');

const A = { ':method': 'GET', ':path': '/a', ':scheme': 'http', ':authority': 'localhost' };

function handshake(options) {
  const sock = new Duplex({ read() {}, write() {} });
  const session = h2lean.performServerHandshake(sock, options);
  session.on('error', () => {});
  return { session, sock };
}

test('reuseBuffers defaults on, including performServerHandshake', () => {
  const on = handshake();
  const off = handshake({ reuseBuffers: false });
  assert.strictEqual(on.session._reuseBuffers, true);
  assert.ok(Array.isArray(on.session._pool), 'handshake has its own pool');
  assert.strictEqual(off.session._reuseBuffers, false);
  assert.strictEqual(off.session._pool, null);
  on.session.destroy();
  on.sock.destroy();
  off.session.destroy();
  off.sock.destroy();
});

async function oneServer(options) {
  let session;
  const srv = h2lean.createServer(options);
  srv.on('session', (s) => {
    session = s;
  });
  srv.on('stream', (st) => st.respond({ ':status': 200 }, { endStream: true }));
  const port = await listen(srv);
  const client = connect(port);
  await request(client, A);
  await new Promise((resolve) => setImmediate(resolve));
  const state = { session, pool: srv._stagingPool,
    flag: session._reuseBuffers, pooled: session._pool === null ? -1 : session._pool.length };
  client.destroy();
  await closeServer(srv);
  return state;
}

test('a server shares one staging-buffer pool across its sessions', async () => {
  const state = await oneServer();
  assert.strictEqual(state.flag, true);
  assert.strictEqual(state.session._pool, state.pool, 'the pool is the server\'s');
  assert.ok(state.pooled > 0, 'the completed stage went back into the pool');
});

test('reuseBuffers:false leaves the pool empty and allocates every batch', async () => {
  const state = await oneServer({ reuseBuffers: false });
  assert.strictEqual(state.flag, false);
  assert.strictEqual(state.session._pool, null);
  assert.strictEqual(state.pooled, -1);
  assert.strictEqual(state.pool.length, 0, 'opt-out never touches the server pool');
});

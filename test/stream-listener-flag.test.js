// The server session maintains _streamEmit instead of calling listenerCount('stream')
// on every request. Pin 'stream' delivery and order against node, the server bridge
// path, flag re-disable on removeListener and once() auto-removal, and the
// removeAllListeners hazard that silently drops the maintenance hooks.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const { listen, connect, request, closeServer, nodeHttp2 } = require('./diff-harness');
const h2lean = require('../index');

const GET = (path) => ({
  ':method': 'GET', ':path': path, ':scheme': 'http', ':authority': 'localhost'
});

async function withServer(srv, fn) {
  const port = await listen(srv);
  const client = connect(port);
  try {
    return await fn(client, port, srv);
  } finally {
    client.destroy();
    await closeServer(srv);
  }
}

function respond(stream, body) {
  stream.respond({ ':status': 200 });
  stream.end(body);
}

// Same application on both stacks: 'stream' payload, rawHeaders and event order.
async function streamTrace(impl) {
  const log = [];
  const srv = impl.createServer();
  const onStream = (label) => (stream, headers, flags, rawHeaders) => {
    log.push([label, headers[':path'], rawHeaders]);
  };
  srv.on('stream', onStream('on'));
  srv.prependListener('stream', onStream('prepend'));
  srv.once('stream', onStream('once'));
  srv.on('stream', (stream, headers) => respond(stream, 'ok:' + headers[':path']));
  return withServer(srv, async (client) => {
    const a = await request(client, GET('/a?q=1'));
    const b = await request(client, GET('/b'));
    return { log, bodies: [a.body, b.body], status: [a.headers[':status'], b.headers[':status']] };
  });
}

test("'stream' delivery and listener order parity with node:http2", async () => {
  assert.deepStrictEqual(await streamTrace(h2lean), await streamTrace(nodeHttp2));
});

test('server stream bridge arms the per-session flag without a direct session.on', async () => {
  const seen = [];
  let flagAtAccept;
  let flagAtStream;
  const srv = h2lean.createServer();
  srv.on('session', (session) => {
    flagAtAccept = session._streamEmit;
  });
  srv.on('stream', (stream, headers, flags, rawHeaders) => {
    flagAtStream = stream.session._streamEmit;
    seen.push([headers[':path'], rawHeaders]);
    respond(stream, 'bridge');
  });
  await withServer(srv, (client) => request(client, GET('/bridge')));
  assert.strictEqual(flagAtAccept, true);
  assert.strictEqual(flagAtStream, true);
  assert.strictEqual(seen.length, 1);
  assert.strictEqual(seen[0][0], '/bridge');
  assert.ok(Array.isArray(seen[0][1]));
});

// With compat armed and no server 'stream' bridge, the session's own listener gates
// emission: once it is gone, the next request takes the compat path on the same session.
test('removeListener re-disables the flag and the next request uses compat', async () => {
  const seen = [];
  const srv = h2lean.createServer((req, res) => res.end('compat'));
  srv.on('session', (s) => {
    s.on('stream', onDirect);
  });
  function onDirect(stream, headers) {
    seen.push(headers[':path']);
    assert.strictEqual(stream.session._streamEmit, true);
    respond(stream, 'direct');
    stream.session.removeListener('stream', onDirect);
    assert.strictEqual(stream.session._streamEmit, false);
  }
  await withServer(srv, async (client) => {
    const a = await request(client, GET('/first'));
    const b = await request(client, GET('/second'));
    assert.strictEqual(a.body, 'direct');
    assert.strictEqual(b.body, 'compat');
  });
  assert.deepStrictEqual(seen, ['/first']);
});

test('once() auto-removal re-disables the flag and the next request uses compat', async () => {
  const seen = [];
  let session;
  const srv = h2lean.createServer((req, res) => res.end('compat'));
  srv.on('session', (s) => {
    session = s;
    // A once() handler removes itself before the callback runs (events.js:_onceWrap).
    s.once('stream', (stream, headers) => {
      seen.push(headers[':path']);
      assert.strictEqual(stream.session._streamEmit, false);
      respond(stream, 'once');
    });
  });
  await withServer(srv, async (client) => {
    const a = await request(client, GET('/first'));
    const b = await request(client, GET('/second'));
    assert.strictEqual(a.body, 'once');
    assert.strictEqual(b.body, 'compat');
  });
  assert.strictEqual(session._streamEmit, false);
  assert.deepStrictEqual(seen, ['/first']);
});

test('removeAllListeners() no-arg keeps the hooks armed for later registration', async () => {
  const seen = [];
  let session;
  const srv = h2lean.createServer();
  srv.on('session', (s) => {
    session = s;
    // Keep the server's session-set cleanup alive so teardown does not wait for a deadline.
    const closeHandler = s.listeners('close')[0];
    const ret = s.removeAllListeners();
    assert.strictEqual(ret, s, "node's removeAllListeners returns this");
    assert.strictEqual(s._streamEmit, false);
    if (closeHandler !== undefined) {
      s.once('close', closeHandler);
    }
    s.on('stream', (stream, headers) => {
      seen.push(headers[':path']);
      respond(stream, 'readded');
    });
  });
  await withServer(srv, async (client) => {
    const a = await request(client, GET('/after-wipe'));
    assert.strictEqual(a.body, 'readded');
  });
  assert.strictEqual(session._streamEmit, true);
  assert.deepStrictEqual(seen, ['/after-wipe']);
});

test("scoped removeAllListeners('newListener') and ('removeListener') keep delivery", async () => {
  const seen = [];
  let session;
  const srv = h2lean.createServer();
  srv.on('session', (s) => {
    session = s;
    s.removeAllListeners('newListener');
    s.removeAllListeners('removeListener');
    assert.strictEqual(s._streamEmit, false);
    s.on('stream', (stream, headers) => {
      seen.push(headers[':path']);
      respond(stream, 'scoped');
    });
  });
  await withServer(srv, async (client) => {
    const a = await request(client, GET('/scoped'));
    assert.strictEqual(a.body, 'scoped');
  });
  assert.strictEqual(session._streamEmit, true);
  assert.deepStrictEqual(seen, ['/scoped']);
});

test('re-armed hooks survive repeated scoped removeAllListeners without duplication', async () => {
  const seen = [];
  let session;
  const srv = h2lean.createServer();
  srv.on('session', (s) => {
    session = s;
    s.removeAllListeners('timeout');
    s.removeAllListeners('timeout');
    assert.strictEqual(s.listenerCount('newListener'), 1);
    assert.strictEqual(s.listenerCount('removeListener'), 1);
    s.on('stream', (stream, headers) => {
      seen.push(headers[':path']);
      respond(stream, 'ok');
    });
  });
  await withServer(srv, async (client) => {
    const a = await request(client, GET('/no-dup'));
    assert.strictEqual(a.body, 'ok');
  });
  assert.strictEqual(session._streamEmit, true);
  assert.deepStrictEqual(seen, ['/no-dup']);
});

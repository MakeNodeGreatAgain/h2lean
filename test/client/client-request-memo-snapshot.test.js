// The client content memo must key and commit the request()-time snapshot, not the live
// caller map at send time. node v26.15.0 normalises request headers once in request()
// (internal/http2/core.js), so a mutation inside a deferred-send window cannot change
// what goes on the wire. The two deferred windows are the pre-connect queue (A) and
// concurrency parking behind SETTINGS_MAX_CONCURRENT_STREAMS (B).
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const { once } = require('node:events');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

const ECHO = (k) => k !== 'date' && k[0] !== ':';

function echoServer(maxConcurrent = 100) {
  const received = [];
  const sessions = new Set();
  const server = http2.createServer({
    settings: { maxConcurrentStreams: maxConcurrent }
  });
  server.on('session', (s) => {
    sessions.add(s);
    s.on('close', () => sessions.delete(s));
  });
  server.on('stream', (stream, headers) => {
    const h = {};
    for (const k of Object.keys(headers)) {
      if (ECHO(k)) {
        h[k] = headers[k];
      }
    }
    received.push(h);
    stream.respond({ ':status': 200, 'content-type': 'text/plain' });
    stream.end('ok');
  });
  return { server, received, sessions };
}

function body(stream) {
  return new Promise((resolve, reject) => {
    let b = '';
    stream.on('data', (d) => {
      b += d;
    });
    stream.on('end', () => resolve(b));
    stream.on('error', reject);
  });
}

async function scenarioA(impl, port) {
  const sess = impl.connect(`http://127.0.0.1:${port}`);
  sess.on('error', () => {});
  try {
    const map = { ':method': 'GET', ':path': '/', 'x-tag': 'ONE' };
    // Same tick as connect(): HEADERS wait in the pre-connect queue.
    const s1 = sess.request(map);
    map['x-tag'] = 'TWO';
    await body(s1);
    const s2 = sess.request(map);
    await body(s2);
  } finally {
    sess.destroy();
  }
}

async function scenarioB(impl, port) {
  const sess = impl.connect(`http://127.0.0.1:${port}`);
  sess.on('error', () => {});
  try {
    await once(sess, 'connect', { signal: AbortSignal.timeout(5000) });
    // Wait for SETTINGS so maxConcurrentStreams=1 parks s2/s3 deterministically.
    await once(sess, 'remoteSettings', { signal: AbortSignal.timeout(5000) });
    const mapA = { ':method': 'GET', ':path': '/', 'x-tag': 'ONE' };
    const mapB = { ':method': 'GET', ':path': '/', 'x-tag': 'TWO' };
    const p1 = body(sess.request(mapA));
    const p2 = body(sess.request(mapA));
    mapA['x-tag'] = 'TWO';
    const p3 = body(sess.request(mapB));
    await Promise.all([p1, p2, p3]);
  } finally {
    sess.destroy();
  }
}

test('deferred pre-connect request sends its request()-time headers (scenario A)', async (t) => {
  const { server, received, sessions } = echoServer();
  const port = await listen(server);
  t.after(async () => {
    for (const s of sessions) {
      s.destroy();
    }
    await closeServer(server);
  });
  await scenarioA(http2, port);
  const native = received.splice(0);
  await scenarioA(h2lean, port);
  const ours = received.splice(0);
  assert.deepStrictEqual(native, [{ 'x-tag': 'ONE' }, { 'x-tag': 'TWO' }]);
  assert.deepStrictEqual(ours, native);
});

test('concurrency-parked requests send their request()-time headers (scenario B)', async (t) => {
  const { server, received, sessions } = echoServer(1);
  const port = await listen(server);
  t.after(async () => {
    for (const s of sessions) {
      s.destroy();
    }
    await closeServer(server);
  });
  await scenarioB(http2, port);
  const native = received.splice(0);
  await scenarioB(h2lean, port);
  const ours = received.splice(0);
  assert.deepStrictEqual(native, [
    { 'x-tag': 'ONE' }, { 'x-tag': 'ONE' }, { 'x-tag': 'TWO' }
  ]);
  assert.deepStrictEqual(ours, native);
});

test('a repeated request reuses the memo snapshot without re-normalising', async (t) => {
  const { server, received, sessions } = echoServer();
  const port = await listen(server);
  const client = h2lean.connect(`http://127.0.0.1:${port}`);
  client.on('error', () => {});
  t.after(async () => {
    client.destroy();
    for (const s of sessions) {
      s.destroy();
    }
    await closeServer(server);
  });
  const map = { ':method': 'GET', ':path': '/', 'x-tag': 'ONE' };
  // First sighting leaves the encoder unsettled, so settled bytes land on the second.
  for (let i = 0; i < 3; i++) {
    await body(client.request(map, { endStream: true }));
  }
  const committed = client._memo.parsed;
  const bytes = client._memo.bytes;
  assert.strictEqual(client._memo.hit, true);
  assert.strictEqual(client._memo.disabled, false);
  assert.ok(bytes !== null);

  const addField = client._addField;
  let normalised = 0;
  client._addField = function (...args) {
    normalised++;
    return addField.apply(this, args);
  };
  const s2 = client.request(map, { endStream: true });
  assert.strictEqual(s2._memoHit, true);
  assert.strictEqual(normalised, 0);
  assert.strictEqual(client._memo.parsed, committed);
  assert.strictEqual(client._memo.misses, 0);
  await body(s2);
  assert.strictEqual(client._memo.bytes, bytes);
  assert.deepStrictEqual(received, Array(4).fill({ 'x-tag': 'ONE' }));
});

test('a map mutated between two request() calls never replays the stale cell', async (t) => {
  const { server, received, sessions } = echoServer();
  const port = await listen(server);
  const client = h2lean.connect(`http://127.0.0.1:${port}`);
  client.on('error', () => {});
  t.after(async () => {
    client.destroy();
    for (const s of sessions) {
      s.destroy();
    }
    await closeServer(server);
  });
  const map = { ':method': 'GET', ':path': '/', 'x-tag': 'ONE' };
  await body(client.request(map, { endStream: true }));
  map['x-tag'] = 'TWO';
  const s2 = client.request(map, { endStream: true });
  assert.strictEqual(s2._memoHit, false);
  await body(s2);
  map['x-tag'] = 'ONE';
  const s3 = client.request(map, { endStream: true });
  assert.strictEqual(s3._memoHit, false);
  await body(s3);
  assert.deepStrictEqual(received, [
    { 'x-tag': 'ONE' }, { 'x-tag': 'TWO' }, { 'x-tag': 'ONE' }
  ]);
});

test('MEMO_MISS_LIMIT disables the client memo on distinct maps', async (t) => {
  const { server, received, sessions } = echoServer();
  const port = await listen(server);
  const client = h2lean.connect(`http://127.0.0.1:${port}`);
  client.on('error', () => {});
  t.after(async () => {
    client.destroy();
    for (const s of sessions) {
      s.destroy();
    }
    await closeServer(server);
  });
  const expected = [];
  for (let i = 0; i < 6; i++) {
    const tag = `v${i}`;
    const s = client.request({ ':method': 'GET', ':path': '/', 'x-tag': tag },
      { endStream: true });
    assert.strictEqual(s._memoHit, false);
    await body(s);
    expected.push({ 'x-tag': tag });
  }
  assert.strictEqual(client._memo.disabled, true);
  assert.ok(client._memo.misses >= 4);
  // After auto-disable the plain normalisation path still sends the right bytes.
  await body(client.request({ ':method': 'GET', ':path': '/', 'x-tag': 'again' },
    { endStream: true }));
  expected.push({ 'x-tag': 'again' });
  assert.deepStrictEqual(received, expected);
});

test('the server-side content memo keeps its own parsed-fields shape', async (t) => {
  const map = { 'content-type': 'text/plain', 'x-value': 'one' };
  const server = h2lean.createServer();
  server.on('stream', (stream) => {
    stream.respond(map, { sendDate: false });
    stream.end('ok');
  });
  const port = await listen(server);
  const client = http2.connect(`http://127.0.0.1:${port}`);
  client.on('error', () => {});
  t.after(async () => {
    client.destroy();
    for (const s of server.sessions) {
      s.destroy();
    }
    await closeServer(server);
  });
  for (let i = 0; i < 3; i++) {
    const r = await new Promise((resolve, reject) => {
      const req = client.request({ ':path': '/' + i }, { endStream: true });
      req.on('response', (h) => resolve(h['x-value']));
      req.on('error', reject);
      req.resume();
    });
    assert.strictEqual(r, 'one');
  }
  const [session] = server.sessions;
  const m = session._memo;
  assert.strictEqual(m.disabled, false);
  assert.strictEqual(m.hit, true);
  assert.strictEqual(m.misses, 0);
  assert.ok(Array.isArray(m.parsed.fields));
  assert.strictEqual(m.parsed.list, undefined);
  assert.ok(m.bytes !== null);
  assert.deepStrictEqual(m.keys, ['content-type', 'x-value']);
  assert.deepStrictEqual(m.values, ['text/plain', 'one']);
});

// A memo hit whose bytes are not settled yet re-encodes; that send must still record the
// block bound on the cell. The committing request can be abandoned before it ever sends
// (destroyed while connecting), so a later hit replays bytes whose bound is otherwise the
// commit's 0 -- and an oversized block then skips the _sendHeaders refusal and reaches the
// wire. node refuses every oversized request at prep time (the single-request shape is
// pinned in outbound-bound.test.js); h2lean must refuse the replayed one the same way.
function oversizedMemoArm(lib) {
  const lines = [];
  return new Promise((resolve) => {
    const srv = lib.createServer({ settings: { maxHeaderListSize: 1 << 20 } });
    srv.on('error', () => {});
    srv.on('session', (s) => {
      s.on('error', () => {});
      s.on('close', () => lines.push(`sess-close ${s.goawayCode}`));
    });
    srv.on('stream', (st) => {
      st.on('error', (e) => lines.push(`srv-error ${e.code}`));
      st.on('close', () => lines.push(`srv-close ${st.rstCode}`));
      st.resume();
      st.respond({ ':status': 200 });
      st.end('ok');
    });
    listen(srv).then((port) => {
      const client = lib.connect(`http://127.0.0.1:${port}`,
        { maxSendHeaderBlockLength: 100 });
      client.on('error', () => {});
      client.on('close', () => lines.push('cli-sess-close'));
      // Estimate 12 + 5*12 + (8 + 6 + 7 + 96) + 5 = 182 > 100.
      const map = { ':method': 'GET', ':scheme': 'http', ':path': '/',
        ':authority': 'a', 'x-big': 'X'.repeat(90) };
      const track = (req) => {
        req.on('response', () => lines.push('response'));
        req.on('error', (e) => lines.push(`error ${e.code}:${e.message}`));
        req.on('frameError', (a, b, c) => lines.push(`frameError ${a}/${b}/${c}`));
        req.on('close', () => lines.push(`close ${req.rstCode}`));
        req.resume();
        req.end();
      };
      // Commits the cell at request() time, never sends: abandoned while connecting.
      client.request(map).destroy();
      track(client.request(map));
      track(client.request(map));
      const last = client.request(map);
      track(last);
      const bail = setTimeout(() => {
        lines.push('HANG');
        closeServer(srv).then(() => resolve(lines.sort()));
      }, 8000);
      last.on('close', () => {
        clearTimeout(bail);
        setTimeout(async () => {
          client.destroy();
          await closeServer(srv);
          resolve(lines.sort());
        }, 150);
      });
    });
  });
}

test('a memo hit replay after an abandoned first sighting refuses like node', async () => {
  const native = await oversizedMemoArm(http2);
  const ours = await oversizedMemoArm(h2lean);
  // The load-bearing invariant, checked on both arms: an oversized replayed block must
  // never reach the wire -- every tracked stream closes refused (7), zero responses.
  for (const lines of [native, ours]) {
    assert.ok(lines.filter((l) => l === 'response').length === 0,
      `no oversized block may reach the wire: ${lines}`);
    assert.ok(lines.every((l) => !l.startsWith('close ') || l === 'close 7'),
      `every tracked stream must close refused: ${lines}`);
  }
  // Transcript equality, with stream ids masked: an abandoned pre-connect request
  // reserves its id in h2lean but not in node (measured: node's abandoned stream has
  // id undefined and the refusals number 1/3/5, h2lean's 3/5/7). That reservation
  // divergence predates and is independent of the memo snapshot; masking keeps this
  // test scoped to the refusal invariant.
  const norm = (lines) => lines.map((l) => l.replace(/frameError 1\/6\/\d+/, 'frameError'));
  assert.deepStrictEqual(norm(native), norm(ours));
});

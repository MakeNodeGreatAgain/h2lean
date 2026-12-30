// Inbound flow control. Credit is released when the application takes the bytes,
// so an upload nobody reads costs the sender instead of our heap -- and a late
// reader must still get every byte, in order. The credit assertions are
// differential: the same handler and client script run against node:http2 and
// h2lean, and only public stream facts are compared.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const { listen, connect, request, closeServer } = require('./diff-harness');
const h2lean = require('../index');

const POST = { ':method': 'POST', ':path': '/up', ':scheme': 'http', ':authority': 'localhost' };

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

// Client-side public backpressure signal: `req.writableLength` on node's client
// stream holds the bytes not yet handed to the peer. A sender held by the
// server's credit reaches a plateau; detect that instead of guessing a delay.
async function stallPlateau(req, budgetMs = 3000) {
  const deadline = Date.now() + budgetMs;
  let last = -1;
  let stable = 0;
  while (stable < 8 && Date.now() < deadline) {
    await new Promise((r) => setImmediate(r));
    const queued = req.writableLength;
    if (queued === last) {
      stable++;
    } else {
      stable = 0;
      last = queued;
    }
  }
  return req.writableLength;
}

function waitFor(promise, label, ms = 3000) {
  let timer;
  const guard = new Promise((_, reject) => {
    timer = setTimeout(() => reject(new Error(`timeout: ${label}`)), ms);
  });
  return Promise.race([promise, guard]).finally(() => clearTimeout(timer));
}

// One arm of "a body nobody reads stalls the sender, not the server".
async function armStall(impl) {
  const facts = { endedAtStall: null, queuedAtStall: 0, received: 0, sent: 0, status: null };
  let release;
  const released = new Promise((r) => {
    release = r;
  });
  let ended;
  const endedP = new Promise((r) => {
    ended = r;
  });
  const srv = impl.createServer();
  srv.on('stream', (stream) => {
    stream.respond({ ':status': 200 }); // answer without reading the body
    stream.on('end', () => ended());
    released.then(() => {
      facts.endedAtStall = stream.readableEnded;
      stream.on('data', (d) => {
        facts.received += d.length;
      });
      stream.on('end', () => ended());
    });
  });
  const port = await listen(srv);
  const client = connect(port);
  try {
    const req = client.request(POST);
    req.on('error', () => {});
    req.on('response', (h) => {
      facts.status = h[':status'];
    });
    req.resume();
    const chunk = Buffer.alloc(256 * 1024, 0x7a);
    for (let i = 0; i < 9; i++) {
      req.write(chunk);
      facts.sent += chunk.length;
    }
    req.end();
    facts.queuedAtStall = await stallPlateau(req);
    release();
    await waitFor(endedP, 'unread body read');
    return facts;
  } finally {
    client.destroy();
    await closeServer(srv);
  }
}

// One arm of "pause() mid-body holds the sender; resume() delivers the rest intact".
async function armPause(impl) {
  const payload = Buffer.alloc(300000, 0x7c);
  const facts = { paused: null, queuedAtStall: 0, received: 0, intact: false, status: null };
  let paused;
  const pausedP = new Promise((r) => {
    paused = r;
  });
  let resume;
  const resumed = new Promise((r) => {
    resume = r;
  });
  let ended;
  const endedP = new Promise((r) => {
    ended = r;
  });
  const srv = impl.createServer();
  srv.on('stream', (stream) => {
    stream.respond({ ':status': 200 });
    const parts = [];
    stream.on('data', (d) => {
      parts.push(Buffer.from(d));
      if (facts.paused === null) {
        stream.pause();
        facts.paused = stream.isPaused();
        paused();
        resumed.then(() => stream.resume());
      }
    });
    stream.on('end', () => {
      const body = Buffer.concat(parts);
      facts.received = body.length;
      facts.intact = body.equals(payload);
      ended();
    });
  });
  const port = await listen(srv);
  const client = connect(port);
  try {
    const req = client.request(POST);
    req.on('error', () => {});
    req.on('response', (h) => {
      facts.status = h[':status'];
    });
    req.resume();
    req.end(payload);
    await waitFor(pausedP, 'first chunk pause');
    facts.queuedAtStall = await stallPlateau(req);
    resume();
    await waitFor(endedP, 'resumed body');
    return facts;
  } finally {
    client.destroy();
    await closeServer(srv);
  }
}

test('a reader that attaches late still gets every byte, in order', async (t) => {
  const srv = h2lean.createServer();
  const received = [];
  let ended = false;
  srv.on('stream', (stream) => {
    stream.respond({ ':status': 200 });
    // deliberately after the read batch that carried the body has been handled
    setTimeout(() => {
      stream.on('data', (d) => received.push(d));
      stream.on('end', () => {
        ended = true; stream.end();
      });
    }, 60);
  });
  t.after(() => srv.close());
  const port = await listen(srv);
  const client = connect(port);
  t.after(() => client.destroy());

  const payload = Buffer.alloc(40000, 0x6b);
  const res = await request(client, POST, payload);

  assert.strictEqual(ended, true);
  assert.strictEqual(Buffer.concat(received).length, payload.length);
  assert.ok(Buffer.concat(received).equals(payload), 'the replayed bytes must be intact');
  assert.strictEqual(res.headers[':status'], 200);
});

test('a body nobody reads stalls the sender, not the server', async () => {
  const native = await armStall(http2);
  const ours = await armStall(h2lean);
  // Read off the running node v26.15.0 binary: the unread body holds the whole
  // 9 x 256 KB upload in the client's writable queue, the server's readable side
  // has not ended, and reading it then delivers every byte intact.
  const sent = 9 * 256 * 1024;
  assert.deepStrictEqual(native, {
    endedAtStall: false, queuedAtStall: sent, received: sent, sent, status: 200
  });
  assert.deepStrictEqual(ours, native);
});

test('closing a stream with an unread body returns its credit to the connection', async (t) => {
  const srv = h2lean.createServer();
  let served = 0;
  srv.on('stream', (stream, headers) => {
    if (headers['x-final'] !== undefined) {
      // this one we read properly: it only completes if the connection window
      // is still intact after the six refusals
      let n = 0;
      stream.on('data', (d) => {
        n += d.length;
      });
      stream.on('end', () => {
        served++;
        stream.respond({ ':status': 200, 'x-len': String(n) });
        stream.end();
      });
      return;
    }
    served++;
    stream.respond({ ':status': 501 });
    stream.close(8); // cancel without reading the body
  });
  t.after(() => srv.close());
  const port = await listen(srv);
  const client = connect(port);
  t.after(() => client.destroy());

  for (let i = 0; i < 6; i++) {
    const req = client.request(POST);
    req.on('error', () => {});
    req.resume();
    req.end(Buffer.alloc(20480, 0x63)); // more than a whole window in total
    await sleep(40);
  }
  assert.strictEqual(served, 6);

  const res = await request(client, { ...POST, 'x-final': '1' }, Buffer.alloc(20480, 0x64));
  assert.strictEqual(res.headers['x-len'], '20480',
    'the session still works: no connection-window leak after the refusals');
});

test('pause() mid-body holds the sender; resume() delivers the rest intact', async () => {
  const native = await armPause(http2);
  const ours = await armPause(h2lean);
  // Read off the running node v26.15.0 binary: isPaused() reports the pause,
  // the 300000-byte upload is held in the client's writable queue while paused,
  // and resuming delivers the whole body intact.
  assert.deepStrictEqual(native, {
    paused: true, queuedAtStall: 300000, received: 300000, intact: true, status: 200
  });
  assert.deepStrictEqual(ours, native);
});

test('pause() before the body replays intact bytes', async (t) => {
  const payload = Buffer.alloc(50000, 0x6e);
  const srv = h2lean.createServer();
  let replayed = null;
  srv.on('stream', (stream) => {
    stream.pause(); // nothing may be delivered yet
    stream.respond({ ':status': 200 });
    setTimeout(() => {
      const chunks = [];
      stream.on('data', (d) => chunks.push(Buffer.from(d)));
      stream.on('end', () => {
        replayed = Buffer.concat(chunks); stream.end();
      });
      // measured on node: attaching a 'data' listener to an explicitly paused
      // stream delivers nothing (Readable.prototype.on resumes only when the
      // stream was not paused); starting the flow is the application's resume()
      stream.resume();
    }, 100);
  });
  t.after(() => srv.close());
  const port = await listen(srv);
  const client = connect(port);
  t.after(() => client.destroy());

  await request(client, POST, payload);

  // the buffered chunks outlive the tick they arrived in and must still be intact
  assert.ok(replayed !== null && replayed.equals(payload),
    'replayed data must not be a recycled view');
});

test('pause()/resume() cycles do not leak the connection window', async (t) => {
  const srv = h2lean.createServer();
  let completed = 0;
  srv.on('stream', (stream) => {
    stream.respond({ ':status': 200 });
    let total = 0;
    stream.on('data', (d) => {
      total += d.length;
      stream.pause(); // stop after every chunk
      setTimeout(() => stream.resume(), 1);
    });
    stream.on('end', () => {
      assert.strictEqual(total, 60000);
      completed++;
      stream.end();
    });
  });
  t.after(() => srv.close());
  const port = await listen(srv);
  const client = connect(port);
  t.after(() => client.destroy());

  // 12 uploads of 60000 bytes each on one connection: bigger than the window per
  // request, so a stalled credit would show up as a hang
  for (let i = 0; i < 12; i++) {
    await request(client, POST, Buffer.alloc(60000, 0x6d));
  }

  assert.strictEqual(completed, 12);
});

test('compat: a handler that reads late still gets the whole body', async (t) => {
  const srv = h2lean.createServer((req, res) => {
    // the body and its END_STREAM land long before the handler asks for data
    setTimeout(() => {
      const chunks = [];
      req.on('data', (d) => chunks.push(d));
      req.on('end', () => {
        res.writeHead(200, { 'x-len': String(Buffer.concat(chunks).length) });
        res.end();
      });
    }, 60);
  });
  t.after(() => srv.close());
  const port = await listen(srv);
  const client = connect(port);
  t.after(() => client.destroy());

  const res = await request(client, POST, Buffer.alloc(40000, 0x66));
  assert.strictEqual(res.headers['x-len'], '40000');
});

test('compat: an unread request gets close and end, like node', async (t) => {
  const events = [];
  const srv = h2lean.createServer((req, res) => {
    // nothing reads req here: attaching 'data' would put the Readable in flowing
    // mode and the body would be consumed, which is not the case under test
    req.on('close', () => events.push('close'));
    req.on('end', () => events.push('end'));
    res.writeHead(200, { 'x-ok': '1' });
    res.end();
  });
  t.after(() => srv.close());
  const port = await listen(srv);
  const client = connect(port);
  t.after(() => client.destroy());

  const body = Buffer.alloc(3000, 0x65);
  const res = await request(client, POST, body);

  assert.strictEqual(res.headers['x-ok'], '1');
  // node reports the 'end' as well, and after the 'close': its compat layer
  // dumps a body nobody read when the stream closes -- "If the user didn't
  // interact with incoming data and didn't pipe it, dump it for compatibility
  // with http1" (internal/http2/compat, onStreamCloseRequest) -- and a Readable
  // that nobody reads never ends until it is resumed. Measured against a live
  // node server: node reports ['close', 'end'] here.
  assert.deepStrictEqual(events, ['close', 'end'],
    'an unread request still ends, after the close, on node too');
});

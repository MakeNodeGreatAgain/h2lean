// What `stream.pipe()` does on the server `stream`-API Http2Stream, measured against a live
// node:http2 server in this same run.
//
// node's Http2Stream extends Duplex (internal/http2/core.js:2128), so a server stream is both a
// pipe SOURCE (request body -> dest) and a pipe DEST (source -> response body). h2lean's server
// stream extends `stream.Stream` (lib/Http2Stream.js) -- the legacy EventEmitter-derived base, chosen
// over Duplex on the measurement in OPTIMIZATION.md item 41 -- which supplies pipe() through
// Stream.prototype.pipe while leaving the Duplex machinery (two state objects, the nextTick read
// loop) out. The stream is also readable (data/end) and writable (write/end returning a real
// backpressure boolean, 'drain' emitted when the peer returns flow-control credit in
// lib/server/Http2ServerSession.js). The three shapes below are what that choice buys and what it does not:
//
//   * DEST side (`source.pipe(stream)`): pipe() is read off the SOURCE and drives the dest through
//     write()/end/'drain' -- already present. A body past the send window (102400 octets over the
//     65535 initial window) is delivered IN FULL and ends cleanly on BOTH stacks. Not a gap.
//   * SOURCE side (`stream.pipe(sink)`): this is what `extends Stream` fixes. The readable
//     half forwards to a dest, so the request body arrives in full and the sink finishes --
//     parity with node, where the EventEmitter base used to throw
//     `stream.pipe is not a function`.
//   * SOURCE destroyed mid-pipe: node's Duplex pipe tears the pipe down as
//     pipe,finish,unpipe,close on the dest (its _destroy pushes null unconditionally,
//     core.js:2527, and the pipe turns that EOF into dest.end() plus unpipe). lib/Http2Stream.js
//     now carries that pipe -- its own tracked-dest implementation of node's
//     Readable.prototype.pipe and the EOF-on-destroy rule -- so the dest teardown is
//     pinned as parity, not residual.
//   * unpipe(dest) / unpipe(): the tracked-dest list makes selective and blanket
//     detach behave as node's Readable.prototype.unpipe does -- the fourth arm below.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const { Readable, Writable } = require('node:stream');
const nodeHttp2 = require('node:http2');
const h2lean = require('../index');
const { closeServer } = require('./diff-harness');

const PIECE = 'x'.repeat(512);
const N = 200; // 200 * 512 = 102400 octets, past the 65535 initial send window

// The fixed client for every shape is node's own, so the only variable is the server arm.
function bigSource(n) {
  let i = 0;
  return new Readable({ read() {
    this.push(i++ < n ? PIECE : null);
  } });
}

// source-side: the handler pipes the uploaded request body into a sink and reports what the
// sink received (or that pipe threw). 12 octets are uploaded.
function driveSource(impl) {
  return new Promise((resolve) => {
    let done = false;
    const srv = impl.createServer();
    srv.on('stream', (stream) => {
      stream.on('error', () => {});
      const chunks = [];
      const sink = new Writable({ write(c, _e, cb) {
        chunks.push(c); cb();
      } });
      let finish = false;
      sink.on('finish', () => {
        finish = true;
      });
      let threw = null;
      try {
        stream.pipe(sink);
      } catch {
        threw = true; stream.resume();
      }
      setTimeout(() => {
        if (done) {
          return;
        } done = true;
        resolve({ threw, delivered: Buffer.concat(chunks).length, finish });
        if (!stream.destroyed) {
          stream.end('ack');
        }
        client.destroy(); closeServer(srv).then(() => {});
      }, 150);
    });
    let client;
    srv.listen(0, '127.0.0.1', () => {
      client = nodeHttp2.connect(`http://127.0.0.1:${srv.address().port}`);
      client.on('error', () => {});
      const r = client.request({ ':method': 'POST', ':path': '/' });
      r.on('error', () => {}); r.resume();
      r.end('hello-upload'); // 12 octets
    });
    setTimeout(() => {
      if (!done) {
        done = true; resolve({ note: 'deadline' });
      }
    }, 900);
  });
}

// dest-side: the handler pipes a body larger than the send window into the response stream;
// the client consumes it whole. Reports the bytes that arrived and whether it ended.
function driveDest(impl) {
  return new Promise((resolve) => {
    let drains = 0;
    const srv = impl.createServer();
    srv.on('stream', (stream) => {
      stream.on('drain', () => {
        drains++;
      });
      stream.on('error', () => {});
      stream.respond({ ':status': 200 });
      try {
        bigSource(N).pipe(stream);
      } catch { /* node arm never throws here */ }
    });
    srv.listen(0, '127.0.0.1', () => {
      const client = nodeHttp2.connect(`http://127.0.0.1:${srv.address().port}`);
      client.on('error', () => {});
      const r = client.request({ ':method': 'GET', ':path': '/' });
      let got = 0; let ended = false;
      r.on('data', (d) => {
        got += d.length;
      });
      r.on('end', () => {
        ended = true;
      });
      r.on('error', () => {});
      r.on('close', () => {
        client.destroy();
        closeServer(srv).then(() => resolve({ got, ended, drains }));
      });
      r.end();
    });
  });
}

// source destroyed mid-pipe: the handler pipes the request body into a sink, then destroys the
// stream after the first chunk. Reports the event the DEST (sink) observed, in order.
function driveSourceError(impl) {
  return new Promise((resolve) => {
    let done = false;
    const sinkEvents = [];
    const srv = impl.createServer();
    srv.on('stream', (stream) => {
      stream.on('error', () => {});
      const sink = new Writable({ write(_c, _e, cb) {
        cb();
      } });
      for (const ev of ['error', 'close', 'finish', 'unpipe', 'pipe']) {
        sink.on(ev, () => sinkEvents.push(ev));
      }
      let threw = null; let seen = false;
      stream.on('data', () => {
        if (seen) {
          return;
        }
        seen = true;
        try {
          stream.pipe(sink);
        } catch {
          threw = true;
        }
        if (threw === null) {
          setImmediate(() => stream.destroy());
        }
      });
      setTimeout(() => {
        if (done) {
          return;
        } done = true;
        resolve({ threw, rst: stream.rstCode, sinkEvents: sinkEvents.slice() });
        client.destroy(); closeServer(srv).then(() => {});
      }, 200);
    });
    let client;
    srv.listen(0, '127.0.0.1', () => {
      client = nodeHttp2.connect(`http://127.0.0.1:${srv.address().port}`);
      client.on('error', () => {});
      const r = client.request({ ':method': 'POST', ':path': '/' });
      r.on('error', () => {}); r.resume();
      r.write(Buffer.alloc(200000, 65)); // several frames; destroyed after the first arrives
      r.end();
    });
    setTimeout(() => {
      if (!done) {
        done = true; resolve({ note: 'deadline', sinkEvents: sinkEvents.slice() });
      }
    }, 1000);
  });
}

test('pipe as a DEST delivers a body past the send window on both stacks', async () => {
  const node = await driveDest(nodeHttp2);
  assert.strictEqual(node.got, N * PIECE.length, `node: ${JSON.stringify(node)}`);
  assert.strictEqual(node.ended, true, `node ended: ${JSON.stringify(node)}`);
  assert.ok(node.drains >= 1, `node drained: ${JSON.stringify(node)}`);
  const ours = await driveDest(h2lean);
  // Already at parity: write() + 'drain' exist, so a source piped INTO the stream works even
  // without the stream having its own pipe(). The byte total and clean end are the point.
  assert.strictEqual(ours.got, node.got, `h2lean: ${JSON.stringify(ours)}`);
  assert.strictEqual(ours.ended, true, `h2lean ended: ${JSON.stringify(ours)}`);
});

test('pipe as a SOURCE delivers the request body on both stacks', async () => {
  const node = await driveSource(nodeHttp2);
  assert.strictEqual(node.threw, null, `node threw: ${JSON.stringify(node)}`);
  assert.strictEqual(node.delivered, 12, `node delivered: ${JSON.stringify(node)}`);
  assert.strictEqual(node.finish, true, `node sink finished: ${JSON.stringify(node)}`);
  const ours = await driveSource(h2lean);
  // The gap `extends Stream` closes: Stream.prototype.pipe forwards the readable half to a dest,
  // so the uploaded body arrives in full and the sink finishes, exactly as on node.
  assert.strictEqual(ours.threw, null, `h2lean: ${JSON.stringify(ours)}`);
  assert.strictEqual(ours.delivered, node.delivered, `h2lean delivered: ${JSON.stringify(ours)}`);
  assert.strictEqual(ours.finish, true, `h2lean sink finished: ${JSON.stringify(ours)}`);
});

test('a source destroyed mid-pipe tears the dest down as node does', async () => {
  const node = await driveSourceError(nodeHttp2);
  assert.strictEqual(node.threw, null, `node threw: ${JSON.stringify(node)}`);
  assert.deepStrictEqual(node.sinkEvents, ['pipe', 'finish', 'unpipe', 'close'],
    `node sink events: ${JSON.stringify(node)}`);
  const ours = await driveSourceError(h2lean);
  assert.strictEqual(ours.threw, null, `h2lean: ${JSON.stringify(ours)}`);
  assert.strictEqual(ours.rst, node.rst, `h2lean rst: ${JSON.stringify(ours)}`);
  // node's _destroy pushes null unconditionally (core.js:2527) and its Duplex pipe
  // turns that EOF into dest.end() and unpipe: the dest sees pipe,finish,unpipe,close.
  // lib/Http2Stream.js carries that pipe itself -- the tracked dest list and the EOF-on-
  // destroy rule -- so the teardown is now the same sequence, not the legacy base's
  // pipe,close it stopped at before.
  assert.deepStrictEqual(ours.sinkEvents, ['pipe', 'finish', 'unpipe', 'close'],
    `h2lean sink events: ${JSON.stringify(ours)}`);
});

// unpipe(): two destinations, three split-arriving chunks. The handler unpipes the FIRST
// dest after the first chunk, unpipes a destination that was never piped (must be a
// silent no-op), and drops the remaining list with the no-argument form after the body
// has ended. Reports what each sink received and the events each saw, in order.
function driveUnpipe(impl) {
  return new Promise((resolve) => {
    let done = false;
    const got = { a: [], b: [], c: 0 };
    const ev = { a: [], b: [], c: [] };
    const srv = impl.createServer();
    srv.on('stream', (stream) => {
      stream.on('error', () => {});
      const a = new Writable({ write(ch, _e, cb) {
        got.a.push(ch.length);
        cb();
      } });
      const b = new Writable({ write(ch, _e, cb) {
        got.b.push(ch.length);
        cb();
      } });
      const never = new Writable({ write(ch, _e, cb) {
        got.c += ch.length;
        cb();
      } });
      for (const e of ['unpipe', 'finish', 'close']) {
        a.on(e, () => ev.a.push(e));
        b.on(e, () => ev.b.push(e));
        never.on(e, () => ev.c.push(e));
      }
      stream.pipe(a);
      stream.pipe(b);
      stream.unpipe(never); // not piped: node returns the source and does nothing
      let n = 0;
      stream.on('data', () => {
        n++;
        if (n === 1) {
          stream.unpipe(a);
        }
      });
      setTimeout(() => {
        stream.unpipe(); // the no-argument form, after the body has ended
        setTimeout(() => {
          if (done) {
            return;
          }
          done = true;
          resolve({ got, ev, rst: stream.rstCode });
          stream.end('ack');
          client.destroy();
          closeServer(srv).then(() => {});
        }, 120);
      }, 100);
    });
    let client;
    srv.listen(0, '127.0.0.1', () => {
      client = nodeHttp2.connect(`http://127.0.0.1:${srv.address().port}`);
      client.on('error', () => {});
      const r = client.request({ ':method': 'POST', ':path': '/' });
      r.on('error', () => {});
      r.resume();
      r.write(Buffer.from('aaa'));
      setTimeout(() => r.write(Buffer.from('bbb')), 30);
      setTimeout(() => r.end(Buffer.from('ccc')), 60);
    });
    setTimeout(() => {
      if (!done) {
        done = true;
        resolve({ note: 'deadline', got, ev });
      }
    }, 900);
  });
}

test('unpipe(dest) stops that dest, unpipe() drops the list, and an un-piped dest is a no-op', async () => {
  const node = await driveUnpipe(nodeHttp2);
  const ours = await driveUnpipe(h2lean);
  assert.deepStrictEqual(ours, node, `h2lean vs node: ${JSON.stringify(node)} vs ${JSON.stringify(ours)}`);
  // Pinned from the node arm as read here: the unpiped dest stops at the one chunk it
  // already received; the kept dest sees the whole body; the never-piped one sees nothing.
  assert.deepStrictEqual(node.got.a, [3], `node dest A: ${JSON.stringify(node.got)}`);
  assert.deepStrictEqual(node.got.b, [3, 3, 3], `node dest B: ${JSON.stringify(node.got)}`);
  assert.strictEqual(node.got.c, 0, `node never-piped dest: ${JSON.stringify(node.got)}`);
  assert.ok(node.ev.a.includes('unpipe'), `node A saw unpipe: ${JSON.stringify(node.ev)}`);
});

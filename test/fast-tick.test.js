// The batched tick route of lib/fast-tick.js: one pump per process, the pump
// entry paid once per event-loop turn instead of once per callback
// (bench/micro/tick-cost.js, OPTIMIZATION.md item 46). What the pump must
// reproduce from node's single queue is the FIFO order -- including callbacks
// scheduled while the pump drains, which land in the next generation, the
// tail-of-the-queue semantics node gives re-entrant ticks -- and the survivor
// behaviour after an exception (probe: ticks after a throwing one survive an
// uncaughtException handler). What it deliberately does not reproduce -- the
// position of a foreign tick between two of ours, and async-context
// propagation into deferred callbacks -- is the documented cost of
// `batchNextTick`, stated in the fast-tick.js header.
//
// The second half of the file pins the per-request event orders the suite
// already pins in the default mode, under the pump: the fuse order of the
// stream close (finish before close, item 45), the compat finish before the
// teardown, and the wantTrailers shape ('finish' precedes 'wantTrailers').
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('..');
const fastTick = require('../lib/fast-tick');

test('schedule runs callbacks in FIFO order in one pump generation', async () => {
  const order = [];
  await new Promise((resolve) => {
    setImmediate(() => {
      fastTick.schedule(() => order.push(1));
      fastTick.schedule(() => order.push(2));
      fastTick.schedule(() => order.push(3));
      // close the measurement window from outside the pump's own generation
      process.nextTick(() => setImmediate(resolve));
    });
  });
  assert.deepStrictEqual(order, [1, 2, 3]);
});

test('a re-entrant schedule lands in the next generation, keeping FIFO order', async () => {
  // node's own order for this script is one queue: ours-1, ours-2, foreign,
  // then the chained inner tick -- the pump reproduces it because the pump
  // entry for the next generation is queued at the FIRST re-entrant push,
  // ahead of the foreign tick scheduled later in the same drain.
  const order = [];
  await new Promise((resolve) => {
    setImmediate(() => {
      fastTick.schedule(function outer() {
        fastTick.schedule(() => order.push('ours-1'));
        fastTick.schedule(() => order.push('ours-2'));
        process.nextTick(() => order.push('foreign'));
        fastTick.schedule(() => fastTick.schedule(() => order.push('deep')));
      });
      process.nextTick(() => setImmediate(resolve));
    });
  });
  assert.deepStrictEqual(order, ['ours-1', 'ours-2', 'foreign', 'deep']);
});

test('a foreign tick scheduled between two of ours runs after the whole generation', async () => {
  // The documented divergence: node interleaves per entry -- ours-1, foreign,
  // ours-2 -- while the pump drains ours-1 and ours-2 as one generation and
  // only then hands the loop to the foreign tick.
  const order = [];
  await new Promise((resolve) => {
    setImmediate(() => {
      fastTick.schedule(function outer() {
        fastTick.schedule(() => order.push('ours-1'));
        process.nextTick(() => order.push('foreign'));
        fastTick.schedule(() => order.push('ours-2'));
      });
      process.nextTick(() => setImmediate(resolve));
    });
  });
  assert.deepStrictEqual(order, ['ours-1', 'ours-2', 'foreign']);
});

test('callbacks after a throwing one survive into the next turn', async () => {
  // Spawned: node:test's own uncaughtException handling turns the pump's
  // rethrow into a test failure before the survivors can be observed, so the
  // probe needs a process of its own with its own handler. Node's measured
  // shape (probed on the same binary): an exception escaping a tick aborts
  // that turn's drain and the leftovers run at the next tick phase, so the
  // probe must keep the loop alive one more turn before it prints.
  const script = `
    const fastTick = require(${JSON.stringify(require.resolve('../lib/fast-tick'))});
    const order = [];
    process.on('uncaughtException', () => {});
    fastTick.schedule(() => { throw new Error('boom'); });
    fastTick.schedule(() => order.push('survivor-1'));
    fastTick.schedule(() => order.push('survivor-2'));
    setImmediate(() => setImmediate(() => {
      console.log(JSON.stringify(order));
      process.exit(order.length === 2 ? 0 : 1);
    }));
  `;
  const child = require('node:child_process').spawnSync(
    process.execPath, ['-e', script], { encoding: 'utf8', timeout: 10000 });
  assert.strictEqual(child.status, 0, child.stderr);
  assert.deepStrictEqual(JSON.parse(child.stdout.trim()), ['survivor-1', 'survivor-2']);
});

test('resolve() honours the option, explicit false and the env override', () => {
  // starts from a known env state: the whole-suite gate sets the variable for
  // every process, so the default half of the matrix must clear it first
  const saved = process.env.H2LEAN_BATCH_TICKS;
  delete process.env.H2LEAN_BATCH_TICKS;
  try {
    assert.strictEqual(fastTick.resolve({}), process.nextTick);
    assert.strictEqual(fastTick.resolve({ batchNextTick: false }), process.nextTick);
    assert.strictEqual(fastTick.resolve({ batchNextTick: true }), fastTick.schedule);
    process.env.H2LEAN_BATCH_TICKS = '1';
    assert.strictEqual(fastTick.resolve({}), fastTick.schedule);
    // an explicit false still wins over the env
    assert.strictEqual(fastTick.resolve({ batchNextTick: false }), process.nextTick);
  } finally {
    if (saved === undefined) {
      delete process.env.H2LEAN_BATCH_TICKS;
    } else {
      process.env.H2LEAN_BATCH_TICKS = saved;
    }
  }
});

test('the option reaches session, streams and the compat layer', async () => {
  const srv = h2lean.createServer({ batchNextTick: true }, (req, res) => {
    assert.strictEqual(req._tick, fastTick.schedule);
    assert.strictEqual(res._tick, fastTick.schedule);
    res.end('ok');
  });
  const port = await new Promise((resolve) => srv.listen(0, '127.0.0.1', () => resolve(srv.address().port)));
  const session = await new Promise((resolve) => {
    const c = h2lean.connect(`http://127.0.0.1:${port}`, { batchNextTick: true }, () => resolve(c));
  });
  assert.strictEqual(session._tick, fastTick.schedule);
  const body = await new Promise((resolve) => {
    const req = session.request({ ':path': '/' });
    req.setEncoding('utf8');
    let out = '';
    req.on('data', (c) => {
      out += c;
    });
    req.on('end', () => resolve(out));
    req.end();
  });
  assert.strictEqual(body, 'ok');
  await new Promise((resolve) => session.close(resolve));
  await new Promise((resolve) => srv.close(resolve));
});

test('the default follows the env gate: native without it, the pump with it', async () => {
  // the whole-suite gate flips the default for every process, so the expected
  // default is read off the env rather than assumed unset
  const pump = process.env.H2LEAN_BATCH_TICKS === '1';
  const expected = pump ? fastTick.schedule : process.nextTick;
  const srv = h2lean.createServer({}, (req, res) => {
    assert.strictEqual(req._tick, expected);
    assert.strictEqual(res._tick, expected);
    res.end('ok');
  });
  const port = await new Promise((resolve) => srv.listen(0, '127.0.0.1', () => resolve(srv.address().port)));
  const session = await new Promise((resolve) => {
    const c = h2lean.connect(`http://127.0.0.1:${port}`, () => resolve(c));
  });
  assert.strictEqual(session._tick, expected);
  const body = await new Promise((resolve) => {
    const req = session.request({ ':path': '/' });
    req.setEncoding('utf8');
    let out = '';
    req.on('data', (c) => {
      out += c;
    });
    req.on('end', () => resolve(out));
    req.end();
  });
  assert.strictEqual(body, 'ok');
  await new Promise((resolve) => session.close(resolve));
  await new Promise((resolve) => srv.close(resolve));
});

test('the stream close order survives the pump: finish, then close', async () => {
  const events = [];
  const srv = h2lean.createServer({ batchNextTick: true });
  srv.on('stream', (stream) => {
    stream.on('finish', () => events.push('finish'));
    stream.on('close', () => {
      events.push('close');
      assert.strictEqual(stream.writableFinished, true);
      // the deferred events of the answer also ride the pump
      setImmediate(done);
    });
    stream.respond({ ':status': 200 }, { endStream: true });
    stream.end();
  });
  let done;
  const finished = new Promise((resolve) => {
    done = resolve;
  });
  const port = await new Promise((resolve) => srv.listen(0, '127.0.0.1', () => resolve(srv.address().port)));
  const c = http2.connect(`http://127.0.0.1:${port}`);
  const req = c.request({ ':path': '/' });
  await new Promise((resolve) => req.on('close', resolve));
  c.close();
  await finished;
  assert.deepStrictEqual(events, ['finish', 'close']);
  await new Promise((resolve) => srv.close(resolve));
});

test('the wantTrailers order survives the pump: finish, then wantTrailers', async () => {
  const events = [];
  const srv = h2lean.createServer({ batchNextTick: true });
  srv.on('stream', (stream) => {
    stream.on('finish', () => events.push('finish'));
    stream.on('wantTrailers', () => {
      events.push('wantTrailers');
      stream.sendTrailers({ 'x-trailer': '1' });
    });
    stream.on('close', () => setImmediate(done));
    stream.respond({ ':status': 200 }, { waitForTrailers: true });
    stream.end();
  });
  let done;
  const finished = new Promise((resolve) => {
    done = resolve;
  });
  const port = await new Promise((resolve) => srv.listen(0, '127.0.0.1', () => resolve(srv.address().port)));
  const c = http2.connect(`http://127.0.0.1:${port}`);
  const req = c.request({ ':path': '/' });
  const trailers = await new Promise((resolve) => {
    req.on('response', () => {});
    req.on('trailers', resolve);
    req.end();
  });
  assert.strictEqual(trailers['x-trailer'], '1');
  await new Promise((resolve) => req.on('close', resolve));
  c.close();
  await finished;
  assert.deepStrictEqual(events, ['finish', 'wantTrailers']);
  await new Promise((resolve) => srv.close(resolve));
});

test('the compat order survives the pump: res finish before teardown', async () => {
  const events = [];
  const srv = h2lean.createServer({ batchNextTick: true }, (req, res) => {
    res.on('finish', () => events.push('finish'));
    res.on('close', () => {
      events.push('close');
      setImmediate(done);
    });
    res.end('ok');
  });
  let done;
  const finished = new Promise((resolve) => {
    done = resolve;
  });
  const port = await new Promise((resolve) => srv.listen(0, '127.0.0.1', () => resolve(srv.address().port)));
  const c = http2.connect(`http://127.0.0.1:${port}`);
  const req = c.request({ ':path': '/' });
  await new Promise((resolve) => {
    req.on('response', () => {});
    req.on('data', () => {});
    req.on('end', () => {
      c.close(); resolve();
    });
    req.end();
  });
  await finished;
  assert.deepStrictEqual(events, ['finish', 'close']);
  await new Promise((resolve) => srv.close(resolve));
});

// What the async-iteration and helper surface of the server `stream`-API Http2Stream does,
// measured against a live node:http2 server in the same run.
//
// node's Http2Stream extends Duplex (internal/http2/core.js:2128), so an application can
// `for await` the request body and reach the whole Readable helper family on the stream.
// h2lean carries that surface as a shim over the hand-rolled core (OPTIMIZATION.md item 41
// measured the real Duplex base at ~+1.2-1.4 us/req): [Symbol.asyncIterator], iterator(),
// map/filter/flatMap/drop/take/reduce/forEach/toArray/some/every/find, compose() and wrap(),
// ported member-by-member from node v26's readable.js createAsyncIterator (1576-1804),
// internal/streams/operators.js and internal/streams/compose.js. The rules that decided the
// port, all measured off live node servers on 22.21.1, 24.22.3 and 26.12.1 with the same
// result on all three:
//
//   * finalize (readable.js:1690): node reads `stream._readableState.autoDestroy`, and
//     core.js:2132 sets `options.autoDestroy = false` for Http2Stream -- so the condition
//     `(error || destroyOnReturn !== false) && (error === undefined || autoDestroy)`
//     reduces to `error === undefined`: only a still-active return()/break destroys the
//     stream, with AbortError -> RST_STREAM(NGHTTP2_CANCEL=8) through core.js:2516; a
//     natural end, an errored end and destroyOnReturn:false only DETACH. Measured: break
//     gives destroyed true with rstCode 8 immediately after the loop; toArray finishing
//     the body leaves destroyed false with rstCode 0.
//   * the chunking the iterator inherits: a same-tick write+end arrives as ONE coalesced
//     chunk in data mode and in pull mode alike ([300] for 100+200), split writes stay
//     [100,200], and read(50) always slices 50. h2lean's delivery already merges frames of
//     one read batch, so no read()/delivery change was needed for parity -- the four
//     shapes are pinned together below.
//   * the transform-family ops (map/filter/flatMap/drop/take) return a NEW object-mode
//     Readable (Readable.from of the generator); validation errors (map('nope'),
//     iterator('nope')) throw ERR_INVALID_ARG_TYPE SYNCHRONOUSLY, while the promise-family
//     ops (reduce/forEach/toArray/some/every/find) reject instead -- reduce on an empty
//     stream without an initial value rejects ERR_MISSING_ARGS with node's own message.
//   * the raw iterator object carries `.stream` and its prototype resolves
//     [Symbol.asyncIterator] to itself. Node's own iterator is NOT the same object across
//     majors (22/24 return an async-generator instance, 26 the custom queue iterator), so
//     the prototype IDENTITY is unportable and only the behaviour is pinned here.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const { Duplex, Readable, Transform } = require('node:stream');
const { EventEmitter } = require('node:events');
const nodeHttp2 = require('node:http2');
const h2lean = require('../index');
const { closeServer } = require('./diff-harness');
const { COMPOSE_24_SHAPE } = require('./node-version');

// One server, one request per scenario; the handler runs `body(stream)` and the drive
// resolves with whatever it reports (or the code of what it threw). The client always
// uploads 'aaa','bbb',end'ccc' in one tick unless the scenario says otherwise, so the
// body arrives as a single coalesced 9-octet chunk -- the shape every pin below assumes.
function drive(impl, body, upload) {
  return new Promise((resolve) => {
    let report;
    let done = false;
    const finishOnce = (value) => {
      if (done) {
        return;
      }
      done = true;
      resolve(value);
      client.destroy();
      closeServer(srv).then(() => {});
    };
    const srv = impl.createServer();
    srv.on('stream', (stream) => {
      stream.on('error', () => {});
      body(stream).then((r) => {
        report = r;
        if (!stream.destroyed && !stream.closed) {
          stream.respond({ ':status': 200 });
          stream.end('x');
        } else {
          finishOnce(report);
        }
      }).catch((e) => {
        report = { threw: e.code || e.message };
        if (!stream.destroyed && !stream.closed) {
          stream.respond({ ':status': 200 });
          stream.end('x');
        } else {
          finishOnce(report);
        }
      });
    });
    let client;
    srv.listen(0, '127.0.0.1', () => {
      client = nodeHttp2.connect(`http://127.0.0.1:${srv.address().port}`);
      client.on('error', () => {});
      const r = client.request({ ':method': 'POST', ':path': '/' });
      r.on('error', () => {});
      r.on('end', () => {
        // only complete here when the scenario ran to a response; a report
        // still pending at this point means the stream ended by itself and
        // the body's resolution path will arrive on its own tick.
        if (report !== undefined) {
          setImmediate(() => finishOnce(report));
        }
      });
      r.on('close', () => {
        if (report !== undefined) {
          setImmediate(() => finishOnce(report));
        }
      });
      r.resume();
      if (upload) {
        upload(r);
      } else {
        r.write(Buffer.from('aaa'));
        r.write(Buffer.from('bbb'));
        r.end(Buffer.from('ccc'));
      }
    });
    srv.on('close', () => finishOnce(report === undefined ? { note: 'closed' } : report));
    setTimeout(() => finishOnce(report === undefined ? { note: 'deadline' } : report), 4000);
  });
}

// Runs the same scenario on both stacks in this process and asserts the reports agree,
// then applies the pin to the node arm's own report -- so a moved node verdict fails the
// node arm first, exactly as it should.
async function both(label, body, pin, upload) {
  const node = await drive(nodeHttp2, body, upload);
  const ours = await drive(h2lean, body, upload);
  assert.deepStrictEqual(ours, node, `${label}: node ${JSON.stringify(node)}`);
  if (pin) {
    pin(node, label);
  }
  return node;
}

test('allowHalfOpen reads true, node\'s measured value on the server stream', async () => {
  await both('server allowHalfOpen', async (stream) => ({ allowHalfOpen: stream.allowHalfOpen }),
    (r) => {
      assert.strictEqual(r.allowHalfOpen, true,
        'live node v26.15.0 server streams report true');
    });
});

test('a break destroys with CANCEL, a natural end leaves the stream alive', async () => {
  const seen = [];
  const pin = (r) => {
    if (r.seen !== undefined) {
      assert.strictEqual(r.destroyed, true, `break must destroy: ${JSON.stringify(r)}`);
      assert.strictEqual(r.rst, 8, `break must RST with NGHTTP2_CANCEL: ${JSON.stringify(r)}`);
    }
  };
  seen.push(await both('for-await break', async (stream) => {
    const chunks = [];
    for await (const c of stream) {
      chunks.push(c.toString());
      break;
    }
    return { seen: chunks, destroyed: stream.destroyed, rst: stream.rstCode };
  }, (r) => {
    assert.deepStrictEqual(r.seen, ['aaabbbccc'], `body as one chunk: ${JSON.stringify(r)}`);
    pin(r);
  }));
  seen.push(await both('natural end', async (stream) => {
    const arr = await stream.toArray();
    return { arr: arr.map((c) => c.toString()), destroyed: stream.destroyed,
      rst: stream.rstCode };
  }, (r) => {
    assert.deepStrictEqual(r.arr, ['aaabbbccc'], `toArray: ${JSON.stringify(r)}`);
    assert.strictEqual(r.destroyed, false,
      `a completed read must NOT destroy (autoDestroy is false on Http2Stream): ${JSON.stringify(r)}`);
    assert.strictEqual(r.rst, 0, `natural end resets nothing: ${JSON.stringify(r)}`);
  }));
});

test('the iterator return()/throw protocol matches node, destroyOnReturn:false included', async () => {
  await both('next then return', async (stream) => {
    const it = stream.iterator();
    const first = await it.next();
    const second = await it.return();
    const third = await it.return();
    return { firstValue: first.value && first.value.toString(), firstDone: first.done,
      retDone: second.done, againDone: third.done,
      destroyed: stream.destroyed, rst: stream.rstCode };
  }, (r) => {
    assert.strictEqual(r.destroyed, true, `an active return() destroys: ${JSON.stringify(r)}`);
    assert.strictEqual(r.rst, 8, `...with CANCEL: ${JSON.stringify(r)}`);
    assert.strictEqual(r.againDone, true, `return() is idempotent once complete: ${JSON.stringify(r)}`);
  });
  await both('destroyOnReturn false', async (stream) => {
    const it = stream.iterator({ destroyOnReturn: false });
    await it.next();
    await it.return();
    return { destroyed: stream.destroyed, rst: stream.rstCode };
  }, (r) => {
    assert.strictEqual(r.destroyed, false, `destroyOnReturn:false only detaches: ${JSON.stringify(r)}`);
    assert.strictEqual(r.rst, 0, `...and resets nothing: ${JSON.stringify(r)}`);
  });
  await both('throw before start', async (stream) => {
    const it = stream.iterator();
    try {
      await it.throw(new Error('boom'));
      return { settled: true };
    } catch (e) {
      return { threw: e.message, destroyed: stream.destroyed };
    }
  }, (r) => {
    assert.strictEqual(r.threw, 'boom', `a not-started throw() rejects with the bare error: ${JSON.stringify(r)}`);
    assert.strictEqual(r.destroyed, false, `...and does not destroy: ${JSON.stringify(r)}`);
  });
});

test('the break-path event order matches node turn for turn', async () => {
  const order = await both('break order', (stream) => new Promise((resolve) => {
    const seen = [];
    for (const ev of ['aborted', 'end', 'close', 'finish']) {
      stream.on(ev, () => seen.push(ev));
    }
    stream.on('error', (e) => seen.push('error:' + e.code));
    stream.respond({ ':status': 200 });
    (async () => {
      for await (const c of stream) {
        seen.push('got' + c.length);
        break;
      }
      const state = { destroyed: stream.destroyed, closed: stream.closed, rst: stream.rstCode };
      setTimeout(() => resolve({ seen, state }), 60);
    })();
  }));
  assert.deepStrictEqual(order.seen,
    ['got9', 'aborted', 'error:ABORT_ERR', 'close'],
    `measured on live node: ${JSON.stringify(order.seen)}`);
  assert.deepStrictEqual(order.state, { destroyed: true, closed: true, rst: 8 },
    `state read immediately after the break: ${JSON.stringify(order.state)}`);
});

// The four chunking shapes that the iterator inherits through read()/push(): same-tick
// write+end coalesces into ONE 300-octet chunk in data mode AND pull mode, split writes
// stay [100,200], and an explicit read(50) always slices 50. Pinned per shape on both arms.
test('chunk coalescing is identical in data and pull mode', async () => {
  const tick = (r) => {
    r.write(Buffer.alloc(100, 65));
    r.end(Buffer.alloc(200, 65));
  };
  const split = (r) => {
    r.write(Buffer.alloc(100, 65));
    setTimeout(() => r.end(Buffer.alloc(200, 65)), 60);
  };
  const dataMode = (stream, out) => new Promise((resolve) => {
    stream.on('data', (c) => out.push(c.length));
    stream.on('end', () => resolve(out));
  });
  const pullMode = (stream, out, size) => new Promise((resolve) => {
    stream.on('readable', () => {
      let c;
      while ((c = stream.read(size)) !== null) {
        out.push(c.length);
      }
    });
    stream.on('end', () => resolve(out));
  });
  const shape = (name, collect, upload) => both('chunks ' + name, async (stream) => {
    const out = [];
    return collect(stream, out);
  }, (o) => o, upload);
  const a = await shape('data-tick', dataMode, tick);
  const b = await shape('pull-tick', pullMode, tick);
  assert.deepStrictEqual(a, [300], `data mode, same tick: ${JSON.stringify(a)}`);
  assert.deepStrictEqual(b, [300], `pull mode, same tick: ${JSON.stringify(b)}`);
  const c = await shape('data-split', dataMode, split);
  const d = await shape('pull-split', pullMode, split);
  assert.deepStrictEqual(c, [100, 200], `data mode, split writes: ${JSON.stringify(c)}`);
  assert.deepStrictEqual(d, [100, 200], `pull mode, split writes: ${JSON.stringify(d)}`);
  const pull50 = (stream, out) => pullMode(stream, out, 50);
  const e = await shape('read50', pull50, tick);
  assert.deepStrictEqual(e, [50, 50, 50, 50, 50, 50], `read(50) slices 50: ${JSON.stringify(e)}`);
});

test('the operator helpers report exactly what node reports', async () => {
  await both('map', async (stream) => {
    const out = [];
    const m = stream.map((c) => c.toString());
    m.on('data', (c) => out.push(c));
    await new Promise((res) => m.on('end', res));
    return { out, objMode: m.readableObjectMode, isReadable: m instanceof Readable };
  }, (r) => {
    assert.deepStrictEqual(r.out, ['aaabbbccc'], `map: ${JSON.stringify(r)}`);
    assert.strictEqual(r.objMode, true, `the op returns an object-mode Readable: ${JSON.stringify(r)}`);
  });
  await both('filter', async (stream) => {
    const out = [];
    const f = stream.filter((c) => c.length === 3);
    f.on('data', (c) => out.push(c.toString()));
    await new Promise((res) => f.on('end', res));
    return { out };
  });
  await both('flatMap', async (stream) => {
    const out = [];
    const fm = stream.flatMap((c) => [c.toString(), c.toString().toUpperCase()]);
    fm.on('data', (c) => out.push(c));
    await new Promise((res) => fm.on('end', res));
    return { out };
  });
  await both('drop', async (stream) => {
    const out = [];
    const dd = stream.drop(1);
    dd.on('data', (c) => out.push(c.toString()));
    await new Promise((res) => dd.on('end', res));
    return { out };
  });
  await both('take', async (stream) => {
    const out = [];
    const tt = stream.take(2);
    tt.on('data', (c) => out.push(c.toString()));
    await new Promise((res) => tt.on('end', res));
    return { out, srcDestroyed: stream.destroyed, srcRst: stream.rstCode };
  }, (r) => {
    assert.deepStrictEqual(r.out, ['aaa', 'bbb'], `take(2) of three: ${JSON.stringify(r)}`);
    assert.strictEqual(r.srcDestroyed, true,
      `the early return() this triggers destroys the source: ${JSON.stringify(r)}`);
    assert.strictEqual(r.srcRst, 8, `...with CANCEL: ${JSON.stringify(r)}`);
  }, (r) => {
    // three separate arrivals: take(2) can then hit its limit while the
    // source still has a chunk left, which is the only shape where its early
    // return() is an ABRUPT one. (With the default coalesced single chunk,
    // take(2) ends naturally on the stream's own EOF and destroys nothing --
    // measured on both arms.)
    r.write(Buffer.from('aaa'));
    setTimeout(() => r.write(Buffer.from('bbb')), 40);
    setTimeout(() => r.end(Buffer.from('ccc')), 80);
  });
  await both('reduce', async (stream) => {
    const acc = await stream.reduce((a, c) => a + c.toString(), '');
    return { acc };
  }, (r) => assert.strictEqual(r.acc, 'aaabbbccc', `reduce: ${JSON.stringify(r)}`));
  await both('reduce empty no init', async (stream) => {
    const z = stream.take(0);
    try {
      await z.reduce((a, b) => a + b);
      return { nothrow: true };
    } catch (e) {
      return { code: e.code, msg: e.message };
    }
  }, (r) => {
    assert.strictEqual(r.code, 'ERR_MISSING_ARGS', `empty reduce: ${JSON.stringify(r)}`);
    assert.strictEqual(r.msg, 'Reduce of an empty stream requires an initial value',
      `node's own message: ${JSON.stringify(r)}`);
  });
  await both('forEach', async (stream) => {
    const out = [];
    await stream.forEach((c) => out.push(c.toString()));
    return { out };
  });
  await both('some every find', async (stream) => {
    const s = await stream.some((c) => c.toString() === 'aaabbbccc');
    const e = await stream.map((c) => c).every((c) => c.length === 9);
    const f = await stream.map((c) => c.toString()).find((s2) => s2.startsWith('aab'));
    return { s, e, f };
  });
});

test('validation is synchronous where node is synchronous', async () => {
  await both('map validation', async (stream) => {
    try {
      stream.map('nope');
      return { nothrow: true };
    } catch (e) {
      return { code: e.code };
    }
  }, (r) => assert.strictEqual(r.code, 'ERR_INVALID_ARG_TYPE',
    `transform-family validation throws out of the call: ${JSON.stringify(r)}`));
  await both('iterator validation', async (stream) => {
    try {
      stream.iterator('nope');
      return { nothrow: true };
    } catch (e) {
      return { code: e.code };
    }
  });
  await both('reduce validation', async (stream) => {
    try {
      return { later: await stream.reduce('nope', 'x') };
    } catch (e) {
      return { code: e.code };
    }
  }, (r) => assert.strictEqual(r.code, 'ERR_INVALID_ARG_TYPE',
    `promise-family validation rejects instead: ${JSON.stringify(r)}`));
});

test('the signal option behaves as node behaves', async () => {
  await both('pre-aborted map', async (stream) => {
    const ac = new AbortController();
    ac.abort();
    const m = stream.map((c) => c.toString(), { signal: ac.signal });
    const out = [];
    try {
      m.on('data', (c) => out.push(c));
      await new Promise((res, rej) => {
        m.on('end', res);
        m.on('error', rej);
      });
      return { out, ended: true };
    } catch (e) {
      return { out, code: e.code };
    }
  });
  await both('pre-aborted reduce', async (stream) => {
    const ac = new AbortController();
    ac.abort();
    try {
      await stream.reduce((a, c) => a + c, '', { signal: ac.signal });
      return { settled: true };
    } catch (e) {
      return { code: e.code };
    }
  });
  await both('pre-aborted toArray', async (stream) => {
    const ac = new AbortController();
    ac.abort();
    try {
      const arr = await stream.toArray({ signal: ac.signal });
      return { n: arr.length };
    } catch (e) {
      return { code: e.code };
    }
  });
});

test('the raw iterator carries .stream and resolves [Symbol.asyncIterator]', async () => {
  await both('raw iterator', async (stream) => {
    const it = stream[Symbol.asyncIterator]();
    const r1 = await it.next();
    const self = it[Symbol.asyncIterator] ? it[Symbol.asyncIterator]() === it : 'no-method';
    const protoHasAI = typeof Object.getPrototypeOf(it)[Symbol.asyncIterator] === 'function';
    await it.return();
    return { hasStream: it.stream === stream, v: r1.value.toString(), done: r1.done,
      self, protoHasAI };
  }, (r) => {
    assert.strictEqual(r.hasStream, true, `iter.stream is the stream: ${JSON.stringify(r)}`);
    assert.strictEqual(r.self, true, `[Symbol.asyncIterator]() returns the same object: ${JSON.stringify(r)}`);
    assert.strictEqual(r.protoHasAI, true,
      'the prototype resolves [Symbol.asyncIterator] (the %AsyncIteratorPrototype% anchor)');
  });
});

test('compose() chains exactly as node composes a Node-stream tail', async () => {
  const chain = async (stream) => {
    const up = new Transform({ transform(c, _e, cb) {
      cb(null, c.toString().toUpperCase());
    } });
    const d = stream.compose(up);
    const out = [];
    await new Promise((res) => {
      d.on('data', (c) => out.push(c.toString()));
      d.on('end', res);
    });
    return { out, isDuplex: d instanceof Duplex, roMode: d.readableObjectMode };
  };
  const node = await drive(nodeHttp2, chain);
  const ours = await drive(h2lean, chain);
  assert.deepStrictEqual(ours.out, node.out, `composed readable half: ${JSON.stringify(node)}`);
  assert.deepStrictEqual(node.out, ['AAABBBCCC'], `measured node chain: ${JSON.stringify(node)}`);
  if (COMPOSE_24_SHAPE) {
    assert.deepStrictEqual(ours, node,
      `composed stream shape: node ${JSON.stringify(node)} vs h2lean ${JSON.stringify(ours)}`);
    assert.strictEqual(node.isDuplex, true, `node composes a Duplex on 24+: ${JSON.stringify(node)}`);
  } else {
    // node 22 composes something that is NOT the public Duplex and reports the
    // readable half in objectMode (measured with the identical tail); h2lean
    // follows the 24/26 shape, so only the chain result is comparable here.
    assert.strictEqual(ours.isDuplex, true, `h2lean composes a Duplex: ${JSON.stringify(ours)}`);
  }
  await both('compose validation', async (stream) => {
    try {
      stream.compose(42);
      return { nothrow: true };
    } catch (e) {
      return { code: e.code };
    }
  });
});

test('KNOWN DIVERGENCE: compose() refuses a web stream where node composes it', async () => {
  // node's compose detects web streams and bridges them; h2lean's port drives the chain
  // with its own pipe() over the Node-stream base and throws instead. Stated in
  // lib/Http2Stream.js; pinned so the decision cannot rot into a surprise.
  const body = async (stream) => {
    const { TransformStream } = require('node:stream/web');
    try {
      const d = stream.compose(new TransformStream());
      d.destroy();
      return { composed: true };
    } catch (e) {
      return { code: e.code };
    }
  };
  const node = await drive(nodeHttp2, body);
  const ours = await drive(h2lean, body);
  assert.strictEqual(node.composed, true, `node composes the web stream: ${JSON.stringify(node)}`);
  assert.strictEqual(ours.code, 'ERR_INVALID_ARG_TYPE',
    `h2lean refuses it with pipeline's own code: ${JSON.stringify(ours)}`);
});

test('wrap() turns a legacy event source into data on the stream, like node', async () => {
  await both('wrap source', async (stream) => {
    const legacy = new EventEmitter();
    legacy.label = () => 'tagged';
    stream.wrap(legacy);
    const out = [];
    const got = new Promise((res) => {
      stream.on('data', (c) => out.push(c.toString()));
      stream.on('end', res);
    });
    legacy.emit('data', Buffer.from('one'));
    legacy.emit('data', Buffer.from('two'));
    setTimeout(() => legacy.emit('end'), 20);
    await got;
    return { out, copied: typeof stream.label === 'function' ? stream.label() : 'none' };
  }, (r) => {
    // Both chunks must be emitted before the listener wait: the request's
    // END_STREAM makes the EOF known while the source is still speaking, and
    // a push() that lands after it is dropped -- measured on live node,
    // where a setImmediate-delayed second chunk never reached the consumer.
    assert.deepStrictEqual(r.out, ['one', 'two'], `wrapped chunks: ${JSON.stringify(r)}`);
    assert.strictEqual(r.copied, 'tagged', `function keys are copied: ${JSON.stringify(r)}`);
  }, (r) => r.end()); // no request body: the data comes only from the wrapped source
});

test('server stream close(): the callback, the guard and the validation match node', async () => {
  // node's server-side close() (core.js:2474 -> closeStream:2071) on a stream whose
  // response writable never ended: the stream aborts (aborted flag, 'aborted' event),
  // the writable end() takes, and the RST goes out with the code at once -- the
  // !ending branch of closeStream. The JS teardown pair ('error' for a code past 0
  // and 8, then 'close') lands on later ticks; the callback rides 'close' with no
  // arguments (measured: cb(0)).
  await both('server close(8, cb) on an unresponded stream', async (stream) => {
    const events = [];
    let cbArgs = 'not called';
    stream.on('aborted', () => events.push('aborted'));
    stream.on('error', (e) => events.push(`error:${e.code}`));
    stream.on('finish', () => events.push('finish'));
    stream.on('close', () => events.push('close'));
    stream.close(8, (...a) => {
      cbArgs = a.length;
    });
    const sameTick = { closed: stream.closed, rst: stream.rstCode };
    await new Promise((res) => stream.once('close', res));
    return {
      events, cbArgs, sameTick, aborted: stream.aborted,
      writableEnded: stream.writableEnded, closedAfter: stream.closed, rstAfter: stream.rstCode
    };
  }, (r) => {
    assert.deepStrictEqual(r.events, ['aborted', 'finish', 'close'],
      `an unended writable aborts and finishes: ${JSON.stringify(r)}`);
    assert.strictEqual(r.cbArgs, 0, `the callback ran with no arguments: ${JSON.stringify(r)}`);
    assert.strictEqual(r.sameTick.closed, true, 'closed synchronously');
    assert.strictEqual(r.sameTick.rst, 8, 'rstCode is the code, synchronously');
    assert.strictEqual(r.aborted, true, 'aborted true');
    assert.strictEqual(r.writableEnded, true, 'the end() took');
    assert.strictEqual(r.rstAfter, 8, 'rstCode stands');
  });

  // A second close() on a closed stream is a silent no-op -- the first code stands,
  // no second teardown, and a callback hung on the second call never rides.
  await both('a second server close() is a no-op', async (stream) => {
    const events = [];
    stream.on('error', (e) => events.push(`error:${e.code}`));
    stream.on('close', () => events.push('close'));
    stream.close(0);
    stream.close(2);
    let cbCalls = 0;
    stream.close(0, () => {
      cbCalls += 1;
    });
    await new Promise((res) => stream.once('close', res));
    return { events, rst: stream.rstCode, cbCalls };
  }, (r) => {
    assert.deepStrictEqual(r.events, ['close'], `one teardown: ${JSON.stringify(r)}`);
    assert.strictEqual(r.rst, 0, 'the first code stands');
    assert.strictEqual(r.cbCalls, 0, 'a callback on a closed stream never rides');
  });

  // The same validateInteger/validateFunction verdicts node's close() runs -- the
  // throws come out of the handler synchronously and the drive reports the codes
  // and message texts verbatim, both arms deep-compared first.
  await both('server close() argument validation', async (stream) => {
    const out = [];
    for (const v of ['x', true, null, {}, [], () => {}, function named() {}, 0.5, -1,
      4294967296]) {
      try {
        stream.close(v);
        out.push(`no-throw:${v}`);
      } catch (e) {
        out.push(`${e.code}|${e.message}`);
      }
    }
    for (const cb of ['not-a-fn', null, 5]) {
      try {
        stream.close(0, cb);
        out.push('no-throw:cb');
      } catch (e) {
        out.push(`${e.code}|${e.message}`);
      }
    }
    return out;
  }, (r) => {
    assert.deepStrictEqual(r, [
      "ERR_INVALID_ARG_TYPE|The \"code\" argument must be of type number. Received type string ('x')",
      'ERR_INVALID_ARG_TYPE|The "code" argument must be of type number. Received type boolean (true)',
      'ERR_INVALID_ARG_TYPE|The "code" argument must be of type number. Received null',
      'ERR_INVALID_ARG_TYPE|The "code" argument must be of type number. Received an instance of Object',
      'ERR_INVALID_ARG_TYPE|The "code" argument must be of type number. Received an instance of Array',
      'ERR_INVALID_ARG_TYPE|The "code" argument must be of type number. Received function ',
      'ERR_INVALID_ARG_TYPE|The "code" argument must be of type number. Received function named',
      'ERR_OUT_OF_RANGE|The value of "code" is out of range. It must be an integer. Received 0.5',
      'ERR_OUT_OF_RANGE|The value of "code" is out of range. It must be >= 0 && <= 4294967295. Received -1',
      'ERR_OUT_OF_RANGE|The value of "code" is out of range. It must be >= 0 && <= 4294967295. Received 4294967296',
      "ERR_INVALID_ARG_TYPE|The \"callback\" argument must be of type function. Received type string ('not-a-fn')",
      'ERR_INVALID_ARG_TYPE|The "callback" argument must be of type function. Received null',
      'ERR_INVALID_ARG_TYPE|The "callback" argument must be of type function. Received type number (5)'
    ], `the measured verdicts, verbatim: ${JSON.stringify(r, null, 1)}`);
  });
});

// The ported async-iteration / pipe / helper surface of the CLIENT stream, measured
// against a live node:http2 client in the same run -- the client-side counterpart of
// test/duplex-surface.test.js. h2lean's Http2ClientStream extends stream.Stream with
// hand-written halves (OPTIMIZATION.md item 42 measured the Duplex base at the same
// end-to-end cost as the server's, item 41), and the surface below is ported
// member-by-member from the same vetted shapes: node's readable.js
// createAsyncIterator (1576-1804), internal/streams/operators.js, the
// Readable.prototype.pipe port (test/pipe-parity.test.js pins the server twin).
// The rules the differential pins, measured against node v26.12.1 in this suite:
//
//   * a still-active return()/break destroys the stream with AbortError ->
//     RST_STREAM(NGHTTP2_CANCEL=8) (readable.js finalize: Http2Stream's
//     autoDestroy is false, so only `error === undefined` destroys); a natural
//     end, an errored end and destroyOnReturn:false only DETACH. On the CLIENT
//     a completed GET still ends `destroyed: true, rstCode: 0` -- the wire close
//     of a fully-finished stream destroys it (core.js onStreamClose), unlike the
//     server-side stream which stays alive.
//   * a destroy that races a natural 'end' does not turn into an unhandled
//     'error': node's eos keeps its 'error' listener attached through the
//     teardown and the once-wrapped callback swallows the second verdict
//     (find() short-circuit after a complete response -- measured rstCode 8,
//     destroyed true, no crash, with NO application error listener).
//   * the transform family returns a NEW object-mode Readable (Readable.from of
//     the generator); validation errors throw ERR_INVALID_ARG_TYPE
//     synchronously out of the call, the promise family rejects, and reduce on
//     an empty stream without an initial value rejects ERR_MISSING_ARGS with
//     node's own message.
//   * the raw iterator object carries `.stream` and its prototype resolves
//     [Symbol.asyncIterator] to itself; the prototype IDENTITY itself is
//     unportable across majors (22/24 return an async-generator instance, 26
//     the custom queue iterator) and only the behaviour is pinned.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const { Writable, Transform, PassThrough } = require('node:stream');
const nodeHttp2 = require('node:http2');
const h2lean = require('../../index');
const { closeServer } = require('../diff-harness');
const { CLOSE0_TEARS_DOWN } = require('../node-version');

// The close of a stream whose exchange already finished can land before the
// scenario's next await on either stack -- h2lean closes at the EOF that ends
// the read, node defers its destroy a tick or two (both shapes were measured).
// Every post-completion wait and state read goes through this so the report is
// not a race against that close.
const settleClose = (stream) => new Promise((res) => {
  if (stream.closed === true || stream.destroyed === true) {
    res();
  } else {
    stream.once('close', res);
  }
});

// One server, one request per scenario; the handler runs `respond(stream)` and the
// drive resolves with whatever the client-side scenario reports. The request is a GET
// (END_STREAM on HEADERS -- the shape node's fresh getters are measured on) unless the
// scenario passes a different headers object. The default response body is
// 'alpha','bravo','charlie-charlie' written one per timer tick and ended: node's
// no-argument read() merges whatever the queue holds at the pump (howMuchToRead
// answers state.length), so same-tick frame bursts merge into one chunk on timing
// that differs per stack -- the tick separation makes per-frame delivery
// deterministic on both, and that is the shape the boundary pins below assume.
function drive(impl, body, respond, headers) {
  return new Promise((resolve) => {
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
      const res = respond || ((s) => {
        s.respond({ ':status': 200 });
        s.write('alpha');
        setTimeout(() => s.write('bravo'), 5);
        setTimeout(() => {
          s.write('charlie-charlie');
          s.end();
        }, 10);
      });
      res(stream);
    });
    let client;
    srv.listen(0, '127.0.0.1', () => {
      client = impl.connect(`http://127.0.0.1:${srv.address().port}`);
      client.on('error', () => {});
      const r = client.request(headers || { ':path': '/' });
      r.on('error', () => {});
      Promise.resolve(body(r, client)).then(
        (v) => finishOnce(v),
        (e) => finishOnce({ threw: e.code || e.name || String(e) }));
    });
    srv.on('close', () => finishOnce({ note: 'closed' }));
    setTimeout(() => finishOnce({ note: 'deadline' }), 4000);
  });
}

// Runs the same scenario on both stacks in this process and asserts the reports agree,
// then applies the pin to the node arm's own report -- so a moved node verdict fails the
// node arm first, exactly as it should.
async function both(label, body, pin, respond, headers) {
  const node = await drive(nodeHttp2, body, respond, headers);
  const ours = await drive(h2lean, body, respond, headers);
  assert.deepStrictEqual(ours, node, `${label}: node ${JSON.stringify(node)}`);
  if (pin) {
    pin(node, label);
  }
  return node;
}

test('allowHalfOpen reads true, node\'s measured value on the client stream', async () => {
  await both('client allowHalfOpen', async (stream) => ({ allowHalfOpen: stream.allowHalfOpen }),
    (r) => {
      assert.strictEqual(r.allowHalfOpen, true,
        'live node v26.15.0 client streams report true');
    });
});

test('for-await: a break destroys with CANCEL, a natural end rides the wire close', async () => {
  await both('for-await natural end', async (stream) => {
    const chunks = [];
    const events = [];
    stream.on('close', () => events.push('close'));
    for await (const c of stream) {
      chunks.push(c.toString());
    }
    await settleClose(stream);
    return { chunks, destroyed: stream.destroyed, rst: stream.rstCode, closed: stream.closed };
  }, (r) => {
    assert.deepStrictEqual(r.chunks, ['alpha', 'bravo', 'charlie-charlie'],
      `three DATA frames, one chunk each: ${JSON.stringify(r)}`);
    assert.strictEqual(r.rst, 0, `a completed GET resets nothing: ${JSON.stringify(r)}`);
    assert.strictEqual(r.destroyed, true,
      `the wire close of a finished GET destroys the stream: ${JSON.stringify(r)}`);
  });

  await both('for-await break', async (stream) => {
    const chunks = [];
    const events = [];
    stream.on('aborted', () => events.push('aborted'));
    stream.on('error', (e) => events.push(`error:${e.code}`));
    stream.on('close', () => events.push('close'));
    for await (const c of stream) {
      chunks.push(c.toString());
      break;
    }
    await settleClose(stream);
    // The abort pair is a nextTick on both stacks and lands after the
    // scenario's microtask drain (node's fires between the report and the
    // return; ours a drain later, since the helpers' generator unwinding
    // defers the destroy), so a report built at settle time reads [] on both.
    // Waiting for the 'close' event makes the capture deterministic on both
    // stacks -- the pair is the first thing that fires it.
    if (events.length === 0) {
      await new Promise((res) => stream.once('close', res));
    }
    return { chunks, events: events.slice(), destroyed: stream.destroyed,
      rst: stream.rstCode, aborted: stream.aborted };
  }, (r) => {
    assert.deepStrictEqual(r.chunks, ['alpha'], `first chunk only: ${JSON.stringify(r)}`);
    assert.strictEqual(r.rst, 8, `break must RST with NGHTTP2_CANCEL: ${JSON.stringify(r)}`);
    assert.strictEqual(r.destroyed, true, `break must destroy: ${JSON.stringify(r)}`);
    // a GET's writable ended with its HEADERS, so node's onStreamClose finds
    // writableEnded true and reports no 'aborted' (the server-side stream,
    // whose writable was open, is the aborted-true shape).
    assert.deepStrictEqual(r.events, ['error:ABORT_ERR', 'close'],
      `events after a GET break: ${JSON.stringify(r)}`);
  });
});

test('iterator(destroyOnReturn:false) breaks without touching the stream', async () => {
  await both('iterator destroyOnReturn:false', async (stream) => {
    const chunks = [];
    for await (const c of stream.iterator({ destroyOnReturn: false })) {
      chunks.push(c.toString());
      break;
    }
    return { chunks, destroyed: stream.destroyed, rst: stream.rstCode };
  }, (r) => {
    assert.deepStrictEqual(r.chunks, ['alpha'], `first chunk: ${JSON.stringify(r)}`);
    assert.strictEqual(r.destroyed, false,
      `destroyOnReturn:false must only DETACH: ${JSON.stringify(r)}`);
    assert.strictEqual(r.rst, 0, `no RST without a destroy: ${JSON.stringify(r)}`);
  });
});

test('take(2) destroys its source with CANCEL', async () => {
  await both('take(2)', async (stream) => {
    const chunks = [];
    for await (const c of stream.take(2)) {
      chunks.push(c.toString());
    }
    await settleClose(stream);
    return { chunks, destroyed: stream.destroyed, rst: stream.rstCode };
  }, (r) => {
    assert.deepStrictEqual(r.chunks, ['alpha', 'bravo'], `two chunks: ${JSON.stringify(r)}`);
    assert.strictEqual(r.rst, 8, `a short take must RST CANCEL: ${JSON.stringify(r)}`);
  });
});

test('map -> toArray, filter, flatMap, forEach, some, every, find, reduce', async () => {
  await both('map/toArray', async (stream) => {
    const arr = await stream.map((c) => c.toString().toUpperCase()).toArray();
    return { arr };
  }, (r) => {
    assert.deepStrictEqual(r.arr, ['ALPHA', 'BRAVO', 'CHARLIE-CHARLIE'],
      `map uppercases: ${JSON.stringify(r)}`);
  });

  await both('filter', async (stream) => {
    const arr = await stream.filter((c) => c.toString().startsWith('bravo')).toArray();
    return { arr: arr.map((c) => c.toString()) };
  }, (r) => {
    assert.deepStrictEqual(r.arr, ['bravo'], `filter: ${JSON.stringify(r)}`);
  });

  await both('flatMap', async (stream) => {
    const arr = await stream.flatMap((c) => c.toString().split('')).toArray();
    return { arr };
  }, (r) => {
    assert.deepStrictEqual(r.arr,
      ['a', 'l', 'p', 'h', 'a', 'b', 'r', 'a', 'v', 'o', 'c', 'h', 'a', 'r', 'l', 'i', 'e',
        '-', 'c', 'h', 'a', 'r', 'l', 'i', 'e'],
      `flatMap per octet: ${JSON.stringify(r)}`);
  });

  await both('forEach', async (stream) => {
    let n = 0;
    await stream.forEach(() => {
      n++;
    });
    await settleClose(stream);
    return { n, destroyed: stream.destroyed };
  }, (r) => {
    assert.strictEqual(r.n, 3, `forEach runs per chunk: ${JSON.stringify(r)}`);
  });

  await both('some/every', async (stream) => {
    const some = await stream.some((c) => c.toString().startsWith('bravo'));
    // some()'s short-circuit reaches the plain iterator's finalize through the
    // pump's inner for-await break; node's destroyer invents AbortError while
    // the readable is open (destroy.js:328), the stream ends errored, and a
    // helper started on it afterwards rejects with that same error instead of
    // iterating. Measured on node v26.12.1: every() rejects ABORT_ERR.
    let every;
    try {
      every = await stream.every((c) => c.toString().startsWith('bravo'));
    } catch (e) {
      every = e.code;
    }
    await settleClose(stream);
    return { some, every, rst: stream.rstCode };
  }, (r) => {
    assert.strictEqual(r.some, true, `some finds bravo: ${JSON.stringify(r)}`);
    assert.strictEqual(r.every, 'ABORT_ERR',
      `every() after the short-circuit rejects the abort error: ${JSON.stringify(r)}`);
    assert.strictEqual(r.rst, 8, `the short-circuit resets with CANCEL: ${JSON.stringify(r)}`);
  });

  await both('find short-circuits and destroys its source', async (stream) => {
    const found = await stream.find((c) => c.toString().startsWith('bravo'));
    await settleClose(stream);
    return { found: found.toString(), destroyed: stream.destroyed, rst: stream.rstCode };
  }, (r) => {
    assert.strictEqual(r.found, 'bravo', `find: ${JSON.stringify(r)}`);
    assert.strictEqual(r.rst, 8, `find must RST CANCEL: ${JSON.stringify(r)}`);
  });

  await both('reduce with initial value', async (stream) => {
    const total = await stream.reduce((acc, c) => acc + c.length, 0);
    return { total };
  }, (r) => {
    assert.strictEqual(r.total, 25, `5+5+15 octets: ${JSON.stringify(r)}`);
  });

  await both('reduce without initial value', async (stream) => {
    const total = await stream.reduce((acc, c) => acc + c.length);
    return { total };
  }, (r) => {
    // node seeds the accumulator with the first VALUE itself -- a Buffer here,
    // and Buffer + number string-concats ('alpha' + 5 + 15). Measured on
    // node v26.12.1; both stacks answer the same string.
    assert.strictEqual(r.total, 'alpha515',
      `first chunk seeds: ${JSON.stringify(r)}`);
  });

  await both('reduce on an empty body without initial value', async (stream) => {
    let threw;
    try {
      await stream.reduce((acc, c) => acc + c.length);
    } catch (e) {
      threw = e.code;
    }
    return { threw };
  }, (r) => {
    assert.strictEqual(r.threw, 'ERR_MISSING_ARGS',
      `empty reduce without seed: ${JSON.stringify(r)}`);
  }, (s) => {
    s.respond({ ':status': 200 });
    s.end();
  });
});

test('sync validation throws where node throws, the promise family rejects', async () => {
  await both('map(non-function) throws', (stream) => {
    try {
      stream.map('nope');
      return { threw: null };
    } catch (e) {
      return { threw: e.code, sync: true };
    }
  }, (r) => {
    assert.deepStrictEqual(r, { threw: 'ERR_INVALID_ARG_TYPE', sync: true },
      `map('nope') throws ERR_INVALID_ARG_TYPE: ${JSON.stringify(r)}`);
  });

  await both('iterator(non-object) throws', (stream) => {
    try {
      stream.iterator('nope');
      return { threw: null };
    } catch (e) {
      return { threw: e.code, sync: true };
    }
  }, (r) => {
    assert.deepStrictEqual(r, { threw: 'ERR_INVALID_ARG_TYPE', sync: true },
      `iterator('nope') throws ERR_INVALID_ARG_TYPE: ${JSON.stringify(r)}`);
  });

  await both('toArray with a pre-aborted signal', async (stream) => {
    const ac = new AbortController();
    ac.abort();
    let threw;
    try {
      await stream.toArray({ signal: ac.signal });
    } catch (e) {
      threw = e.code;
    }
    await settleClose(stream);
    return { threw, rst: stream.rstCode };
  }, (r) => {
    assert.strictEqual(r.threw, 'ABORT_ERR', `pre-aborted signal: ${JSON.stringify(r)}`);
    assert.strictEqual(r.rst, 8, `the abort must RST CANCEL: ${JSON.stringify(r)}`);
  });
});

test('the raw iterator object carries .stream and self-resolves as its own iterator', async () => {
  await both('raw iterator shape', async (stream) => {
    const it = stream[Symbol.asyncIterator]();
    const first = await it.next();
    return {
      streamIsStream: it.stream === stream,
      protoHasAI: typeof Object.getPrototypeOf(it)[Symbol.asyncIterator] === 'function',
      first: first.value.toString()
    };
  }, (r) => {
    assert.deepStrictEqual(r, { streamIsStream: true, protoHasAI: true, first: 'alpha' },
      `raw iterator: ${JSON.stringify(r)}`);
  });
});

test('pipe() into a Writable: chunks, end-on-source-end, unpipe at finish', async () => {
  await both('pipe to a Writable', async (stream) => {
    const events = [];
    const sink = [];
    const dest = new Writable({
      write(c, enc, cb) {
        sink.push(c.toString());
        cb();
      }
    });
    dest.on('pipe', () => events.push('pipe'));
    dest.on('unpipe', () => events.push('unpipe'));
    stream.pipe(dest);
    await new Promise((res) => dest.once('finish', res));
    await settleClose(stream);
    return { sink, events, closed: stream.closed };
  }, (r) => {
    assert.deepStrictEqual(r.sink, ['alpha', 'bravo', 'charlie-charlie'],
      `sink got every chunk: ${JSON.stringify(r)}`);
    assert.deepStrictEqual(r.events, ['pipe', 'unpipe'],
      `pipe then unpipe at finish: ${JSON.stringify(r)}`);
  });
});

test('compose() with a Transform tail streams through it', async () => {
  await both('compose a Transform', async (stream) => {
    const out = [];
    const composed = stream.compose(new Transform({
      transform(c, enc, cb) {
        this.push(c.toString().toUpperCase());
        cb();
      }
    }));
    for await (const c of composed) {
      out.push(c.toString());
    }
    return { out };
  }, (r) => {
    assert.deepStrictEqual(r.out, ['ALPHA', 'BRAVO', 'CHARLIE-CHARLIE'],
      `composed transform: ${JSON.stringify(r)}`);
  });
});

test('wrap() reads from the wrapped event source', async () => {
  await both('wrap a PassThrough', async (stream) => {
    // node's wrap() turns THIS stream into a readable over the wrapped
    // source's events (internal/streams/readable.js:1503: src 'data' ->
    // push(), src 'end' -> push(null), src 'close' -> this.destroy()). The
    // source has to stay open while the wrapper iterates: a PassThrough that
    // already ended parks push(null) behind the buffered chunk and its
    // 'close' then destroys the wrapper mid-delivery, which node answers
    // ERR_STREAM_PREMATURE_CLOSE with zero chunks for (measured on
    // node v26.12.1 across four respond variants, headers-only through body
    // + end). A source that ends after the consumer has read delivers the
    // chunk on every respond shape measured, so the respond here stays
    // headers-only and open; the drive's session destroy reaps it.
    const pt = new PassThrough();
    pt.write('wrapped');
    setTimeout(() => pt.end(), 30);
    const chunks = [];
    for await (const c of stream.wrap(pt)) {
      chunks.push(c.toString());
    }
    return { chunks };
  }, (r) => {
    assert.deepStrictEqual(r.chunks, ['wrapped'], `wrapped source: ${JSON.stringify(r)}`);
  }, (s) => {
    s.respond({ ':status': 200 });
  });
});

test('push() delivers ahead of the wire and refuses after EOF', async () => {
  await both('push before consumption', async (stream) => {
    const ok = stream.push('manually-pushed');
    const chunks = [];
    for await (const c of stream) {
      chunks.push(c.toString());
    }
    return { ok, chunks };
  }, (r) => {
    assert.strictEqual(r.ok, true, `push before EOF answers true: ${JSON.stringify(r)}`);
    // the pushed chunk comes first; the wire body follows. The chunks after the push
    // are content-pinned rather than boundary-pinned: node's pump reads whatever the
    // queue holds per tick, so whether the wire frames merge is timing, not contract.
    assert.strictEqual(r.chunks[0], 'manually-pushed',
      `pushed chunk first: ${JSON.stringify(r)}`);
    assert.strictEqual(r.chunks.slice(1).join(''), 'alphabravocharlie-charlie',
      `wire body after the pushed chunk: ${JSON.stringify(r)}`);
  });

  await both('push after EOF destroys with push-after-EOF', async (stream) => {
    const events = [];
    for await (const c of stream) {
      events.push(c.toString());
    }
    // the wire body has been consumed; the EOF is known
    const ok = stream.push('too-late');
    await settleClose(stream);
    return { ok, chunks: events, destroyed: stream.destroyed, rst: stream.rstCode };
  }, (r) => {
    assert.strictEqual(r.ok, false, `push after EOF answers false: ${JSON.stringify(r)}`);
    assert.strictEqual(r.chunks.join(''), 'alphabravocharlie-charlie',
      `the wire body first: ${JSON.stringify(r)}`);
    assert.strictEqual(r.destroyed, true,
      `push after EOF destroys: ${JSON.stringify(r)}`);
  });
});

test('cork()/uncork() count; writableCorked reads the count', async () => {
  await both('cork counting', async (stream) => {
    const before = stream.writableCorked;
    stream.cork();
    const one = stream.writableCorked;
    stream.cork();
    const two = stream.writableCorked;
    stream.uncork();
    stream.uncork();
    const after = stream.writableCorked;
    return { before, one, two, after };
  }, (r) => {
    assert.deepStrictEqual(r, { before: 0, one: 1, two: 2, after: 0 },
      `cork counts, uncork drains: ${JSON.stringify(r)}`);
  });
});

test('read() takes whole chunks; read(n) slices and parks the remainder', async () => {
  await both('read whole / read(5) exact / read(5) sliced', async (stream) => {
    const steps = [];
    // paused mode: every frame arrives in its own tick (staggered default body),
    // so each 'readable' precedes exactly one queue entry
    await new Promise((res) => stream.once('readable', res));
    steps.push(String(stream.read()));
    await new Promise((res) => stream.once('readable', res));
    steps.push(String(stream.read(5)));
    await new Promise((res) => stream.once('readable', res));
    const sliced = stream.read(5);
    steps.push(String(sliced));
    steps.push(String(stream.read()));
    return { steps, typesOk: sliced instanceof Buffer };
  }, (r) => {
    assert.deepStrictEqual(r.steps, ['alpha', 'bravo', 'charl', 'ie-charlie'],
      'no-arg read() takes a whole chunk, read(5) of a 5-octet ask is exact, ' +
      `read(5) of a longer chunk slices and parks the remainder: ${JSON.stringify(r)}`);
    assert.strictEqual(r.typesOk, true, `octets out of a byte-mode stream: ${JSON.stringify(r)}`);
  });
});

test('the state getters read the same numbers node reports', async () => {
  await both('fresh request getters', (stream) => JSON.stringify({
    readableFlowing: stream.readableFlowing,
    isPaused: stream.isPaused(),
    readable: stream.readable,
    readableEnded: stream.readableEnded,
    readableDidRead: stream.readableDidRead,
    readableAborted: stream.readableAborted,
    readableEncoding: stream.readableEncoding,
    readableHighWaterMark: stream.readableHighWaterMark,
    readableObjectMode: stream.readableObjectMode,
    readableLength: stream.readableLength,
    writable: stream.writable,
    writableEnded: stream.writableEnded,
    writableFinished: stream.writableFinished,
    writableNeedDrain: stream.writableNeedDrain,
    writableHighWaterMark: stream.writableHighWaterMark,
    writableLength: stream.writableLength,
    writableCorked: stream.writableCorked,
    writableObjectMode: stream.writableObjectMode,
    bufferSize: stream.bufferSize,
    closed: stream.closed,
    errored: stream.errored,
    destroyed: stream.destroyed,
    endAfterHeaders: stream.endAfterHeaders
  }), (r) => {
    const o = JSON.parse(r);
    // node's client stream on a GET: the writable ended with the HEADERS
    // (request() frames END_STREAM), the readable is live with nothing read.
    assert.strictEqual(o.readableFlowing, null, 'flowing is null until touched');
    assert.strictEqual(o.isPaused, false, 'isPaused is false while untouched');
    assert.strictEqual(o.readable, true, 'readable before the response');
    assert.strictEqual(o.readableEnded, false, 'no end yet');
    assert.strictEqual(o.readableDidRead, false, 'nothing read');
    assert.strictEqual(o.readableAborted, false, 'not aborted');
    assert.strictEqual(o.writable, false, 'writable already ended by the GET');
    assert.strictEqual(o.writableEnded, true, 'writableEnded with the HEADERS');
    assert.strictEqual(o.writableFinished, false, 'finish not yet');
    assert.strictEqual(o.writableNeedDrain, false, 'no drain pending');
    assert.strictEqual(o.readableHighWaterMark, o.writableHighWaterMark,
      'both HWMs are the machinery defaults');
    assert.strictEqual(o.closed, false, 'not closed');
    assert.strictEqual(o.errored, null, 'no error');
    assert.strictEqual(o.destroyed, false, 'alive');
    assert.strictEqual(o.endAfterHeaders, false,
      'node sets endAfterHeaders only on inbound streams');
  });

  await both('post-consumption getters', async (stream) => {
    const flowing = [];
    stream.on('data', (c) => flowing.push(c.toString()));
    await new Promise((res) => stream.once('close', res));
    return JSON.stringify({
      readableFlowing: stream.readableFlowing,
      isPaused: stream.isPaused(),
      readable: stream.readable,
      readableEnded: stream.readableEnded,
      readableDidRead: stream.readableDidRead,
      readableEncoding: stream.readableEncoding,
      closed: stream.closed,
      destroyed: stream.destroyed,
      writableFinished: stream.writableFinished,
      errored: stream.errored
    });
  }, (r) => {
    const o = JSON.parse(r);
    assert.strictEqual(o.readableFlowing, true, 'flowing after on(data)');
    assert.strictEqual(o.isPaused, false, 'not paused');
    assert.strictEqual(o.readable, false, 'readable false after end');
    assert.strictEqual(o.readableEnded, true, 'end delivered');
    assert.strictEqual(o.readableDidRead, true, 'data was read');
    assert.strictEqual(o.readableEncoding, null, 'no setEncoding');
    assert.strictEqual(o.closed, true, 'closed after the wire close');
    assert.strictEqual(o.destroyed, true, 'destroyed');
    assert.strictEqual(o.writableFinished, true, 'the GET finished');
    assert.strictEqual(o.errored, null, 'no error on a clean teardown');
  });
});

test('setEncoding delivers decoded strings, split chars intact', async () => {
  await both('a char split across two frames merges in the decoder', async (stream) => {
    const chunks = [];
    stream.setEncoding('utf8');
    for await (const c of stream) {
      chunks.push(c);
    }
    return { chunks, allString: chunks.every((c) => typeof c === 'string') };
  }, (r) => {
    assert.deepStrictEqual(r.chunks, ['caf', 'é!'],
      `the partial byte never emits; the merge completes with the next frame: ${JSON.stringify(r)}`);
    assert.strictEqual(r.allString, true, `decoded chunks: ${JSON.stringify(r)}`);
  }, (s) => {
    // one frame per tick: same-tick frames sit in the queue together and
    // node's no-argument read() gathers the whole queue into one chunk
    // (howMuchToRead answers state.length), which would merge the split
    // char before the decoder ever sees the boundary
    s.respond({ ':status': 200 });
    s.write(Buffer.from('caf'));
    setTimeout(() => s.write(Buffer.from([0xC3])), 5); // the 'é' split mid-char
    setTimeout(() => {
      s.write(Buffer.from([0xA9, 0x21]));
      s.end();
    }, 10);
  });

  await both('a body ending mid-char ends with the replacement character', async (stream) => {
    const chunks = [];
    stream.setEncoding('utf8');
    for await (const c of stream) {
      chunks.push(c);
    }
    return { chunks };
  }, (r) => {
    assert.deepStrictEqual(r.chunks, ['ok', '\uFFFD'],
      `node's onEofChunk tail reaches pull-mode consumers too: ${JSON.stringify(r)}`);
  }, (s) => {
    s.respond({ ':status': 200 });
    s.write(Buffer.from('ok'));
    setTimeout(() => {
      s.write(Buffer.from([0xC3]));
      s.end();
    }, 5);
  });
});

test('the state getter reports the same six numbers node reports', async () => {
  // A request made before the session finished connecting has no wire life yet:
  // node's pending stream (id undefined) and h2lean's unopened one (the id is
  // reserved only at _openStream) both read the empty shape -- the divergence is
  // only what comes after, node's one-turn IDLE shape between the flush and the
  // first frame, which has no stable differential moment and stays documented.
  await both('pending request state', (stream) => JSON.stringify({
    state: stream.state, headRequest: stream.headRequest
  }), (r) => {
    const o = JSON.parse(r);
    assert.deepStrictEqual(o.state, {}, `pending reads {} on both: ${r}`);
    assert.strictEqual(o.headRequest, false,
      'headRequest is a server-side-only construction flag');
  });

  // The stable full shape: a GET is half-closed local the moment its HEADERS
  // (END_STREAM) went out -- state 5, localClose 1, weight 16, nothing consumed.
  await both('GET on-response state', (stream) => new Promise((res) => {
    stream.on('response', () => res(JSON.stringify({
      state: stream.state, closed: stream.closed, destroyed: stream.destroyed
    })));
  }), (r) => {
    const o = JSON.parse(r);
    assert.deepStrictEqual(o.state, {
      state: 5, weight: 16, sumDependencyWeight: 0,
      localClose: 1, remoteClose: 0, localWindowSize: 65535
    }, `GET on-response: ${r}`);
    assert.strictEqual(o.closed, false, 'not closed at response time');
    assert.strictEqual(o.destroyed, false, 'alive at response time');
  });

  // An open POST body keeps the writable half alive: state 2 (open), localClose 0.
  await both('POST open-body state', (stream) => new Promise((res) => {
    stream.on('response', () => res(JSON.stringify({
      state: stream.state
    })));
  }), (r) => {
    const o = JSON.parse(r);
    assert.deepStrictEqual(o.state, {
      state: 2, weight: 16, sumDependencyWeight: 0,
      localClose: 0, remoteClose: 0, localWindowSize: 65535
    }, `POST on-response: ${r}`);
  }, null, { ':method': 'POST', ':path': '/' });

  // 16 KiB consumed with no credit released on either stack (half-window step is
  // 32768): the window reads initial minus consumed. The snapshot rides the LAST
  // data event -- after 'end' the wire close of a finished GET may already have
  // destroyed the stream, which reads {} and would race.
  await both('16 KiB window arithmetic', (stream) => new Promise((res) => {
    let total = 0;
    let snapshot = null;
    stream.on('data', (c) => {
      total += c.length;
      snapshot = stream.state;
    });
    stream.on('end', () => res(JSON.stringify({ total, state: snapshot })));
  }), (r) => {
    const o = JSON.parse(r);
    assert.strictEqual(o.total, 16384, `the whole body arrived: ${r}`);
    assert.strictEqual(o.state.localWindowSize, 49151,
      `65535 minus the 16384 consumed octets: ${r}`);
    assert.strictEqual(o.state.state, 5, 'still half-closed local');
  }, (s) => {
    s.respond({ ':status': 200 });
    s.end(Buffer.alloc(16384));
  });

  // After the teardown the getter is the empty shape again, node's destroyed rule.
  await both('state reads {} after the teardown', async (stream) => {
    for await (const c of stream) {
      void c;
    }
    await settleClose(stream);
    return JSON.stringify({ state: stream.state });
  }, (r) => {
    assert.deepStrictEqual(JSON.parse(r).state, {}, `after teardown: ${r}`);
  });
});

test('close() closes with the code, defers the teardown, validates like node', async () => {
  // CANCEL on a half-closed-local GET: no 'error' (node's _destroy exempts 0 and 8
  // from ERR_HTTP2_STREAM_ERROR), the RST goes out at once, the JS teardown lands a
  // turn later, and the same-tick reads still see the full stream -- node's native
  // close destroys a tick behind closeStream, which is the shape the deferral keeps.
  // The response-moment state is read inside the handler: an await between the event
  // and the read lets the alpha DATA frame of the same batch arrive first, and the
  // unread octets already sit in h2lean's window counter where node consumes only on
  // delivery (the divergence documented at the state getter).
  await both('close(8) after response', async (stream) => {
    const events = [];
    const before = await new Promise((res) => stream.once('response', () => {
      res(stream.state);
    }));
    stream.on('aborted', () => events.push('aborted'));
    stream.on('error', (e) => events.push(`error:${e.code}`));
    stream.on('end', () => events.push('end'));
    stream.on('close', () => events.push('close'));
    const closed = new Promise((res) => stream.once('close', res));
    stream.close(8);
    const sameTick = {
      closed: stream.closed, rst: stream.rstCode,
      stateFull: JSON.stringify(stream.state) !== '{}', destroyed: stream.destroyed
    };
    await closed;
    return {
      stateOnResponse: JSON.stringify(before), sameTick,
      events, closed: stream.closed, rst: stream.rstCode
    };
  }, (r) => {
    assert.strictEqual(JSON.parse(r.stateOnResponse).state, 5, 'alive at response time');
    assert.strictEqual(JSON.parse(r.stateOnResponse).localWindowSize, 65535,
      'nothing consumed at response time');
    assert.strictEqual(r.sameTick.closed, true, 'closed synchronously');
    assert.strictEqual(r.sameTick.rst, 8, 'rstCode is the code, synchronously');
    assert.strictEqual(r.sameTick.stateFull, true,
      `the same-tick state read stays full: ${JSON.stringify(r)}`);
    assert.strictEqual(r.sameTick.destroyed, false,
      'the destroy is deferred, node\'s closeStream does not tear down inline');
    assert.deepStrictEqual(r.events, ['close'],
      `CANCEL earns no error and no aborted on an ended GET: ${JSON.stringify(r)}`);
    assert.strictEqual(r.rst, 8, 'rstCode stands');
  });

  // A code past the CANCEL exemption synthesizes ERR_HTTP2_STREAM_ERROR.
  await both('close(2) after response', async (stream) => {
    await new Promise((res) => stream.once('response', res));
    const events = [];
    stream.on('error', (e) => events.push(`error:${e.code}`));
    stream.on('close', () => events.push('close'));
    const closed = new Promise((res) => stream.once('close', res));
    stream.close(2);
    await closed;
    return { events, rst: stream.rstCode, errored: String(stream.errored && stream.errored.code) };
  }, (r) => {
    assert.deepStrictEqual(r.events, ['error:ERR_HTTP2_STREAM_ERROR', 'close'],
      `the teardown pair: ${JSON.stringify(r)}`);
    assert.strictEqual(r.rst, 2, 'rstCode 2');
    assert.strictEqual(r.errored, 'ERR_HTTP2_STREAM_ERROR', 'stream.errored carries it');
  });

  // An open POST body is not ended: closeStream flags aborted, ends the writable
  // (which finishes -- nothing pending), and the transcript is the pair plus the
  // unread-body EOF ('end' -- node's push(null) on a JS buffer empty at the close)
  // and close.
  // On 24 node's own client submits the RST(NO_ERROR) -- the peer sees it -- but never
  // finishes the JS teardown (test/node-version.js CLOSE0_TEARS_DOWN: the deferred
  // SubmitRstStream path sends the frame and skips the stream-close destroy), so the
  // drive deadline answers and there is no node report to agree with. On that major
  // h2lean is driven alone and pinned against the 26-measured shape directly; the
  // differential still runs on 22 and 26.
  const close0Body = async (stream) => {
    await new Promise((res) => stream.once('response', res));
    const events = [];
    stream.on('aborted', () => events.push('aborted'));
    stream.on('finish', () => events.push('finish'));
    stream.on('error', (e) => events.push(`error:${e.code}`));
    stream.on('end', () => events.push('end'));
    stream.on('close', () => events.push('close'));
    const closed = new Promise((res) => stream.once('close', res));
    stream.close(0);
    await closed;
    return {
      events, rst: stream.rstCode, aborted: stream.aborted,
      writableFinished: stream.writableFinished
    };
  };
  const close0Pin = (r) => {
    assert.deepStrictEqual(r.events, ['aborted', 'finish', 'end', 'close'],
      `an open body aborts, finishes and delivers the unread EOF: ${JSON.stringify(r)}`);
    assert.strictEqual(r.rst, 0, 'NO_ERROR');
    assert.strictEqual(r.aborted, true, 'aborted true');
    assert.strictEqual(r.writableFinished, true, 'the end() took');
  };
  if (CLOSE0_TEARS_DOWN) {
    await both('close(0) on a POST with an open body', close0Body, close0Pin,
      null, { ':method': 'POST', ':path': '/' });
  } else {
    close0Pin(await drive(h2lean, close0Body, null, { ':method': 'POST', ':path': '/' }));
  }

  // The second call is a silent no-op on a closed stream: no second RST, no second
  // teardown, the first code stands.
  // The first call here is close(0), which on 24 never finishes the JS teardown
  // (CLOSE0_TEARS_DOWN above), so the node arm would ride to the deadline; on that
  // major h2lean is driven alone against the 26-measured shape.
  const secondCloseBody = async (stream) => {
    await new Promise((res) => stream.once('response', res));
    const events = [];
    stream.on('error', (e) => events.push(`error:${e.code}`));
    stream.on('close', () => events.push('close'));
    const closed = new Promise((res) => stream.once('close', res));
    stream.close(0);
    stream.close(2);
    let cbCalls = 0;
    stream.close(0, () => {
      cbCalls += 1;
    });
    await closed;
    return { events, rst: stream.rstCode, cbCalls };
  };
  const secondClosePin = (r) => {
    assert.deepStrictEqual(r.events, ['close'], `one teardown: ${JSON.stringify(r)}`);
    assert.strictEqual(r.rst, 0, 'the first code stands');
    assert.strictEqual(r.cbCalls, 0, 'a callback on a closed stream never rides');
  };
  if (CLOSE0_TEARS_DOWN) {
    await both('a second close() is a no-op', secondCloseBody, secondClosePin);
  } else {
    secondClosePin(await drive(h2lean, secondCloseBody));
  }

  // The callback rides 'close' and receives no arguments (measured: cb(0) on node).
  await both('close(code, callback) rides close with no arguments', async (stream) => {
    await new Promise((res) => stream.once('response', res));
    let cbArgs = 'not called';
    const closed = new Promise((res) => stream.once('close', res));
    stream.close(8, (...a) => {
      cbArgs = a.length;
    });
    await closed;
    return { cbArgs, closed: stream.closed };
  }, (r) => {
    assert.strictEqual(r.cbArgs, 0, `the callback ran with no arguments: ${JSON.stringify(r)}`);
    assert.strictEqual(r.closed, true, 'closed by then');
  });

  // Every verdict and message text, measured against the live node arm in this run.
  await both('close() argument validation', (stream) => {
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

test('pending and sentInfoHeaders read what node reads, queued and after the response', async () => {
  // The drive() helper issues the request synchronously after connect(), so the
  // stream is still queued at body() entry: node's id does not exist yet
  // (pending true), h2lean has reserved the id but not opened the stream
  // (the pending getter answers from _opened). The server arm sends a 103
  // before the 200: node's sentInfoHeaders reads kInfoHeaders, which only the
  // server's own additionalHeaders() populates -- receiving a 1xx writes
  // nothing there, so the client getter reads undefined through the whole
  // exchange on both stacks.
  await both('pending and sentInfoHeaders', async (stream) => {
    const queued = {
      pending: stream.pending,
      sentInfoHeaders: stream.sentInfoHeaders === undefined ? 'undef' : 'set',
      pendingIn: 'pending' in stream,
      infoIn: 'sentInfoHeaders' in stream
    };
    const status = await new Promise((resolve) => {
      stream.on('response', (h) => resolve(h[':status']));
    });
    // the body is nobody's business here, but the close is: an unread response
    // body keeps the stream open on both stacks, so release it before waiting
    stream.resume();
    await settleClose(stream);
    return {
      queued,
      status,
      after: {
        pending: stream.pending,
        sentInfoHeaders: stream.sentInfoHeaders === undefined ? 'undef' : 'set'
      }
    };
  }, (node, label) => {
    assert.strictEqual(node.queued.pending, true, `${label}: a queued request is pending`);
    assert.strictEqual(node.queued.sentInfoHeaders, 'undef',
      `${label}: no sentInfoHeaders before the response`);
    assert.strictEqual(node.queued.pendingIn, true, `${label}: pending is on the prototype`);
    assert.strictEqual(node.queued.infoIn, true,
      `${label}: sentInfoHeaders is on the prototype`);
    assert.strictEqual(node.status, 200, `${label}: the 103 did not end the exchange`);
    assert.strictEqual(node.after.pending, false, `${label}: an opened stream is not pending`);
    assert.strictEqual(node.after.sentInfoHeaders, 'undef',
      `${label}: a received 103 does not fill sentInfoHeaders`);
  }, (s) => {
    s.additionalHeaders({ ':status': 103 });
    s.respond({ ':status': 200 });
    s.end('ok');
  });
});

test('a queued stream destroyed before it opens reads pending true, like node', async () => {
  // The comment on the pending getter carries this claim; here it is pinned:
  // node's queued stream has no kID, and destroying it before requestOnConnect
  // runs never assigns one, so pending stays true through the teardown;
  // h2lean's _opened stays false for the same reason. The server arm never
  // responds -- the reset is the client's doing.
  await both('queued destroy pending', async (stream) => {
    const queued = stream.pending;
    stream.destroy();
    await settleClose(stream);
    return { queued, after: stream.pending };
  }, (node, label) => {
    assert.strictEqual(node.queued, true, `${label}: queued and pending at entry`);
    assert.strictEqual(node.after, true,
      `${label}: a stream destroyed before it opens never stops being pending`);
  }, () => {
    // no response: the client reset is the whole scenario
  });
});

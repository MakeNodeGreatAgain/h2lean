// Http2ClientStream: the stream node hands back from `session.request()`.
//
// This mirrors `ClientHttp2Stream` in node's bundled `internal/http2/core.js`.
// It is a hand-written stream over `stream.Stream` -- the server's option-A
// shape (lib/Http2Stream.js) -- not a Duplex: OPTIMIZATION.md item 41 measured the
// Duplex machinery end-to-end on the server (+1.19 us/req at 0 B, x1.54) and
// item 42 measured the same construction on the client with a full
// hand-written replacement that passed the whole client suite (the 0 B arm
// x0.868 of the Duplex, the 16 KiB/256 KiB/upload arms x0.94-0.98 -- a real
// but bounded win that does not buy out the surface the contract needs, which
// is why the surface is ported below rather than dropped). Everything the
// session drives keeps the name and semantics node's session expects:
//  * it extends `stream.Stream` with `allowHalfOpen` observable true, so
//    ending the request body (writable) does not close the response
//    (readable), and the common `req.pipe(...)` / `for await` idioms work;
//  * the protocol work (DATA framing, flow control, HPACK) belongs to the
//    session, not here. This file only moves bytes between the two hand-built
//    halves and the session, and emits the events the application subscribes
//    to ('response', 'trailers', 'close', 'error', informational 'headers').
//
// Deliberate divergences from node's Duplex, each carried on purpose:
//  * `read()` follows node's howMuchToRead/fromList (readable.js): no argument
//    drains the whole queue as one merged chunk, a finite ask gathers across
//    entries and splits the overshooting remainder by slicing (a view of the
//    buffer the session read off the socket, never a copy). What is NOT
//    reproduced is the watermark prefetch machinery -- no maybeReadMore runs
//    ahead of the ask, the queue only grows from the wire. The decoder merge
//    for a split multibyte char is reproduced (decode after the gather,
//    fromList's order), and the decoder tail at a mid-char EOF is queued for
//    pull-mode consumers the way node's onEofChunk pushes it -- with the
//    'readable' wake deferred one tick (readable.js emitReadable), because
//    this is the one path that queues from inside read(), before the
//    consumer's waiter has registered.
//  * Writable backpressure is the queue length, not node's highWaterMark
//    arithmetic: write() returns false while a chunk is parked or queued and
//    'drain' fires once when the queue empties. `writableLength`,
//    `writableBuffer` and `bufferSize` report the octets still queued in the
//    writable queue; the one chunk in flight lives in the session's `_pending`
//    slot (write-through), which is where node's nghttp2 queue would hold it.
//  * `cork()`/`uncork()` are counting stubs like the server's; the cross-tick
//    deferral node's Writable.cork does is a known divergence (pinned
//    server-side by test/cork-parity.test.js).
//  * `once('data')` does not flip flowing -- the same gap the server's on()
//    override carries; `on('data')` does.
//  * destroy() defers the teardown one tick by hand; 'error' then 'close' fire
//    from that tick instead of the machinery's destroy chain. The forced EOF on
//    a flowing consumer is delivered in that same tick, before 'close', the
//    order the machinery produces (push(null) inside _destroy, endReadable
//    ahead of the destroy chain).
//  * setEncoding decodes at the delivery sites instead of at push() time; the
//    observable contract -- every 'data' and every read() past the call yields
//    decoded strings, a split multibyte char never emits '' and its tail comes
//    out of the EOF as U+FFFD -- is the same shape (measured against node).
//  * `endAfterHeaders` stays false on requests: node's client sets the flag
//    only on an inbound stream whose HEADERS carried END_STREAM (core.js
//    onSessionHeaders), and a PUSH_PROMISE cannot carry that flag (RFC 9113
//    6.6), so it never reads true here. h2lean's own "HEADERS already carried
//    END_STREAM" knowledge lives in `_endOnHeaders`, which the request pump
//    reads to suppress an empty trailing DATA.
//  * `state`, `headRequest` and `close(code, callback)` are node's Http2Stream
//    surface, provided here too. Three divergences, all on shapes node can
//    observe and h2lean cannot produce: node spends one loop turn reporting
//    state:1/weight:0/localWindowSize:0 between request() and the session's
//    first flush -- the HEADERS are framed inside the call here, so the getter
//    reports the post-HEADERS state immediately; a close() on a request queued
//    behind a still-connecting session destroys it without anything going out,
//    where node sends the HEADERS once the session is ready and resets the
//    stream right after; and `state.localWindowSize` shrinks when DATA ARRIVES
//    rather than when the application consumes it (node consumes inside
//    nghttp2_session_consume, called at delivery), so an unread body already
//    counts against the reported number -- a reading that also stands behind
//    the client's no-partial-credit accounting, the same deliberate shape the
//    server documents in lib/server/compat.js.
//
// The ported surface below -- pipe()/unpipe() (the Readable.prototype.pipe
// port, not the legacy base pipe), push(), compose(), wrap(),
// [Symbol.asyncIterator] with the fourteen helpers, setTimeout() and
// priority() -- is member-by-member from lib/Http2Stream.js, where the same shapes
// were measured against live node servers across majors
// (test/duplex-surface.test.js, test/pipe-parity.test.js).
'use strict';

const {
  Stream, Writable, Readable, Duplex, finished, addAbortSignal,
  destroy: destroyStream
} = require('node:stream');
const { StringDecoder } = require('node:string_decoder');
const { inspect, deprecate } = require('node:util');
const { NO_ERROR, CANCEL, INTERNAL_ERROR, ST_OPEN, ST_HALF_CLOSED_LOCAL } = require('../frames');
const { requestView } = require('../headers');
const { errorOf, streamErrorOf, validateRstCode } = require('../Http2Stream');

// node's Http2Stream sets no highWaterMark on either side, so the values an
// application reads are the machinery defaults -- 16384 on node 20, 65536 from
// 22 on, measured on live streams of all four majors and equal to
// `new Readable()/.writable().<side>HighWaterMark` on each (lib/Http2Stream.js
// carries the same constants for the server).
const WRITABLE_HWM = new Writable().writableHighWaterMark;
const READABLE_HWM = new Readable().readableHighWaterMark;

// node's request() destroys an aborted stream with an instance of the internal
// AbortError class (core.js:1920 `stream.destroy(new AbortError(undefined, { cause:
// signal.reason }))`), and _destroy tests `err instanceof AbortError` (core.js:2516) --
// not err.name. The distinction is observable: measured on a live node client against a
// raw peer, the signal path frames RST_STREAM(8) and reports rstCode 8, while a plain
// Error an application merely *names* 'AbortError' frames RST_STREAM(2) and reports
// rstCode 2. A class is what keeps the two apart here; the message, name, code and the
// cause-only-when-defined rule are internal/errors AbortError's.
class AbortError extends Error {
  constructor(reason) {
    super('The operation was aborted');
    this.name = 'AbortError';
    this.code = 'ABORT_ERR';
    if (reason !== undefined) {
      this.cause = reason;
    }
  }
}

// The parked end() callback when the application passed none: the session's pump
// branches on `_finalCb !== null` and _writableDone calls it, so the slot needs a
// callable even when there is nothing to answer. One shared closure, never per-stream.
const EMPTY_CB = () => {};

// --- the async-iteration machinery ---------------------------------------------
// Ported from lib/Http2Stream.js, which reproduces node's
// internal/streams/readable.js:1552-1805 (streamToAsyncIterator/createAsyncIterator)
// and internal/streams/operators, read from the binary in the same session as the
// measurements cited at the methods. The one adaptation is in the iterator's
// finalize(): the server stream's internal destroy entry is called directly with
// the derived pair, while this stream's destroy(err) is the measured client
// teardown route -- the AbortError instance reaches _destroyBody and derives
// RST_STREAM(CANCEL) there (client-destroy-code.test.js pins the transcript).

const kEmpty = Symbol('kEmpty');
const kEof = Symbol('kEof');
// %AsyncIteratorPrototype% in V8: the function's .prototype is an INSTANCE of
// the (shared) async-generator prototype, so the intrinsic with
// [Symbol.asyncIterator]/[Symbol.asyncDispose] and no own methods sits TWO
// levels up. Verified identity with the proto of a live node v26 iterator
// object; the single getPrototypeOf lands on the generator prototype instead.
// Node's own iterator is NOT this shape on every major: 22 and 24 hand back a
// real async-generator instance, whose proto has no own keys at all. The
// intrinsic is the only anchor stable across majors, and the behaviour that
// depends on it ([Symbol.asyncIterator] resolving through the chain,
// self-identical) is verified per major; exact proto identity is unportable.
const ASYNC_ITERATOR_PROTO =
  Object.getPrototypeOf(Object.getPrototypeOf(async function* () {}.prototype));

function noop() {}

function validateObjectArg(value, name) {
  if (value === null || typeof value !== 'object') {
    throw errorOf('ERR_INVALID_ARG_TYPE',
      `The "${name}" argument must be of type object. Received ${inspect(value)}`);
  }
}

function validateFunctionArg(value, name) {
  if (typeof value !== 'function') {
    throw errorOf('ERR_INVALID_ARG_TYPE',
      `The "${name}" argument must be of type function. Received ${inspect(value)}`);
  }
}

// node's pair in every operator: validateObject(options) then
// validateAbortSignal(options.signal).
function validateSignalArg(options) {
  if (options != null && options.signal != null && !(options.signal instanceof AbortSignal)) {
    throw errorOf('ERR_INVALID_ARG_TYPE',
      'The "options.signal" argument must be an instance of type AbortSignal.');
  }
}

function validateOperatorOptions(options) {
  if (options != null) {
    validateObjectArg(options, 'options');
  }
  validateSignalArg(options);
}

// node's toIntegerOrInfinity (operators:298): Number coercion per the
// iterator-helpers proposal, then the range refusal.
function toIntegerOrInfinity(number) {
  number = Number(number);
  if (Number.isNaN(number)) {
    return 0;
  }
  if (number < 0) {
    throw errorOf('ERR_OUT_OF_RANGE',
      `The value of "number" is out of range. It must be >= 0. Received ${number}`);
  }
  return number;
}

// node's createAsyncIterator (readable.js:1576). The request protocol -- next
// fast path, queue behind an inFlight request, return/throw draining through
// the same pump -- is reproduced member by member; the wake is the 'readable'
// event (node's emitReadable, same coalescing) and the end verdict comes from
// the error/end/close trio standing in for eos(stream, { writable: false }).
function createStreamIterator(stream, options) {
  let callback = noop;
  let error; // undefined: active, null: ended cleanly, else: the Error
  let started = false;
  let completed = false;
  let inFlight = false; // an asynchronous request is outstanding
  let queue = null; // requests received while inFlight
  let draining = false;
  let detach = noop;

  function fire() {
    const cb = callback;
    callback = noop;
    cb();
  }

  function wait() {
    return new Promise((resolve) => {
      callback = resolve;
    });
  }

  function start() {
    started = true;
    stream.on('readable', fire);
    // node's eos(stream, { writable: false }, cb), adapted: the verdict
    // handlers record the FIRST verdict and wake the pump (node's once-wrapped
    // callback suppresses the rest -- an 'end' followed by a destroy(err) is
    // swallowed on node, measured off a live client), and the LISTENERS stay
    // attached until finalize's detach branch -- the part that matters here:
    // node's eos keeps its 'error' handler attached through the teardown, so a
    // destroy that races a natural end does not turn into an unhandled
    // 'error'. A close with neither end nor error is node's eos verdict
    // ERR_STREAM_PREMATURE_CLOSE ('Premature close', read out of
    // internal/errors with --expose-internals).
    const settle = (err) => {
      if (error !== undefined) {
        return;
      }
      error = err;
      fire();
    };
    const onEnd = () => {
      settle(null);
    };
    const onClose = () => {
      settle(errorOf('ERR_STREAM_PREMATURE_CLOSE', 'Premature close'));
    };
    stream.on('error', settle);
    stream.on('end', onEnd);
    stream.on('close', onClose);
    detach = () => {
      stream.removeListener('readable', fire);
      stream.removeListener('error', settle);
      stream.removeListener('end', onEnd);
      stream.removeListener('close', onClose);
    };
    // node's eos settles immediately when the stream has ALREADY reached its
    // verdict at start() (end-of-stream.js:158-166): on a closed stream the
    // verdict is getEosOnCloseError -- the tracked error FIRST, then
    // ERR_STREAM_PREMATURE_CLOSE for an unfinished readable (the eos was
    // created with writable:false, so the writable side is never premature
    // here), else a clean verdict. A stream that ended without closing yet
    // does not settle early: the 'end' listener only records
    // readableFinished and the verdict waits for 'close' (eos.js onend holds
    // a GET whose writable already ended). Measured on live node v26.12.1: a
    // second iterator over an ended-and-closed GET answers {done:true}, and
    // every() after some() on the same stream rejects the ABORT_ERR the
    // short-circuit's destroyer handed to destroy().
    if (stream._destroyFlag === true || stream._closed === true) {
      if (stream._errored !== undefined) {
        stream._tick(() => settle(stream._errored));
      } else if (stream.readableEnded !== true) {
        stream._tick(() => settle(errorOf('ERR_STREAM_PREMATURE_CLOSE', 'Premature close')));
      } else {
        stream._tick(() => settle(null));
      }
    }
  }

  function finalize() {
    completed = true;
    // node's finalize (readable.js:1609) reads autoDestroy off the state
    // object; Http2Stream fixes it false (core.js:2132), so the second
    // clause reduces to `error === undefined`: only a still-active
    // return()/break destroys -- node's destroyer(stream, null) on a
    // not-finished stream is destroy(new AbortError()), which core.js:2516
    // turns into RST CANCEL. The client destroy(err) derives exactly that
    // from an AbortError instance; a natural end, an errored end and
    // destroyOnReturn:false only DETACH. Measured on the server stream:
    // break -- destroyed true, rstCode 8, aborted, error:ABORT_ERR, close;
    // natural end -- destroyed stays false.
    if ((error || options?.destroyOnReturn !== false) && error === undefined) {
      stream.destroy(new AbortError());
    } else {
      stream.removeListener('readable', fire);
      detach();
    }
  }

  function drain() {
    // node's guard: requests settled synchronously call back into drain(),
    // and one loop runs instead of one recursion per request.
    if (draining) {
      return;
    }
    draining = true;
    try {
      while (!inFlight && queue !== null && queue.length > 0) {
        const req = queue.shift();
        if (req.type === 'next') {
          processNext(req.resolve, req.reject);
        } else if (req.type === 'return') {
          processReturn(req.value, req.resolve);
        } else {
          processThrow(req.value, req.reject);
        }
      }
    } finally {
      draining = false;
    }
  }

  function pump(resolve, reject) {
    const chunk = stream.destroyed ? null : stream.read();
    if (chunk !== null) {
      inFlight = false;
      resolve({ done: false, value: chunk });
      if (queue !== null) {
        drain();
      }
    } else if (error) {
      inFlight = false;
      finalize();
      reject(error);
      if (queue !== null) {
        drain();
      }
    } else if (error === null) {
      inFlight = false;
      finalize();
      resolve({ done: true, value: undefined });
      if (queue !== null) {
        drain();
      }
    } else {
      // nothing buffered yet: wait for the next 'readable' or end verdict
      // and retry, node's wakeup-promise tail.
      wait().then(() => pump(resolve, reject));
    }
  }

  function processNext(resolve, reject) {
    if (completed) {
      resolve({ done: true, value: undefined });
      return;
    }
    if (!started) {
      start();
    }
    inFlight = true;
    pump(resolve, reject);
  }

  function processReturn(value, resolve) {
    if (!completed) {
      if (started) {
        finalize();
      } else {
        // never started: complete without touching the stream.
        completed = true;
      }
    }
    resolve({ done: true, value });
  }

  function processThrow(err, reject) {
    if (completed || !started) {
      completed = true;
      reject(err);
      return;
    }
    error = err;
    finalize();
    reject(err);
  }

  const iter = {
    __proto__: ASYNC_ITERATOR_PROTO,
    next() {
      if (!inFlight && !completed) {
        if (!started) {
          start();
        }
        const chunk = stream.destroyed ? null : stream.read();
        if (chunk !== null) {
          return Promise.resolve({ done: false, value: chunk });
        }
        if (error) {
          finalize();
          return Promise.reject(error);
        }
        if (error === null) {
          finalize();
          return Promise.resolve({ done: true, value: undefined });
        }
        inFlight = true;
        return new Promise((resolve, reject) => {
          wait().then(() => pump(resolve, reject));
        });
      }
      return new Promise((resolve, reject) => {
        if (inFlight) {
          (queue ??= []).push({ __proto__: null, type: 'next', value: undefined, resolve, reject });
        } else {
          resolve({ done: true, value: undefined });
        }
      });
    },
    return(value) {
      return new Promise((resolve) => {
        if (inFlight) {
          (queue ??= []).push({ __proto__: null, type: 'return', value, resolve, reject: null });
        } else {
          processReturn(value, resolve);
        }
      });
    },
    throw(err) {
      return new Promise((resolve, reject) => {
        if (inFlight) {
          (queue ??= []).push({ __proto__: null, type: 'throw', value: err, resolve, reject });
        } else {
          processThrow(err, reject);
        }
      });
    }
  };
  // node's streamToAsyncIterator hangs the source on the iterator object
  // (readable.js:1563-1565); measured raw.stream === rd on a live node.
  iter.stream = stream;
  return iter;
}

// node's operators (internal/streams/operators). Each is a plain function or
// async function mirroring the original's argument shape, so the synchronous
// validation the transform family performs (measured: map('nope') throws
// ERR_INVALID_ARG_TYPE out of the call) and the rejection the promise family
// produces land exactly where node puts them. The abort error is the client's
// own AbortError class -- the one destroy() maps onto RST_STREAM(CANCEL).

function opMap(stream, fn, options) {
  validateFunctionArg(fn, 'fn');
  validateOperatorOptions(options);
  let concurrency = 1;
  if (options?.concurrency != null) {
    concurrency = Math.floor(options.concurrency);
  }
  let highWaterMark = concurrency - 1;
  if (options?.highWaterMark != null) {
    highWaterMark = Math.floor(options.highWaterMark);
  }
  if (!Number.isInteger(concurrency) || concurrency < 1) {
    throw errorOf('ERR_OUT_OF_RANGE',
      `The value of "options.concurrency" is out of range. It must be >= 1. Received ${concurrency}`);
  }
  if (!Number.isInteger(highWaterMark) || highWaterMark < 0) {
    throw errorOf('ERR_OUT_OF_RANGE',
      `The value of "options.highWaterMark" is out of range. It must be >= 0. Received ${highWaterMark}`);
  }
  highWaterMark += concurrency;
  // node builds its always-present signal with AbortSignal.any([...]) --
  // any([]) is a fresh never-aborted signal, which a never-aborted
  // controller's signal is byte-equivalent to for everything the operator
  // reads off it.
  const signal = options?.signal ?? new AbortController().signal;

  return (async function* map() {
    const queue = [];
    const signalOpt = { signal };
    let next = null;
    let resume = null;
    let done = false;
    let cnt = 0;

    function onCatch() {
      done = true;
      afterItemProcessed();
    }

    function afterItemProcessed() {
      cnt -= 1;
      maybeResume();
    }

    function maybeResume() {
      if (resume && !done && cnt < concurrency && queue.length < highWaterMark) {
        const r = resume;
        resume = null;
        r();
      }
    }

    async function pump() {
      try {
        for await (let val of stream) {
          if (done) {
            return;
          }
          if (signal.aborted) {
            throw new AbortError();
          }
          try {
            val = fn(val, signalOpt);
            if (val === kEmpty) {
              continue;
            }
            val = Promise.resolve(val);
          } catch (err) {
            val = Promise.reject(err);
          }
          cnt += 1;
          val.then(afterItemProcessed, onCatch);
          queue.push(val);
          if (next) {
            const n = next;
            next = null;
            n();
          }
          if (!done && (queue.length >= highWaterMark || cnt >= concurrency)) {
            await new Promise((resolve) => {
              resume = resolve;
            });
          }
        }
        queue.push(kEof);
      } catch (err) {
        const val = Promise.reject(err);
        val.then(afterItemProcessed, onCatch);
        queue.push(val);
      } finally {
        done = true;
        if (next) {
          const n = next;
          next = null;
          n();
        }
      }
    }

    pump();

    try {
      while (true) {
        while (queue.length > 0) {
          const val = await queue[0];
          if (val === kEof) {
            return;
          }
          if (signal.aborted) {
            throw new AbortError();
          }
          if (val !== kEmpty) {
            yield val;
          }
          queue.shift();
          maybeResume();
        }
        await new Promise((resolve) => {
          next = resolve;
        });
      }
    } finally {
      done = true;
      if (resume) {
        const r = resume;
        resume = null;
        r();
      }
    }
  })();
}

function opFilter(stream, fn, options) {
  validateFunctionArg(fn, 'fn');
  async function filterFn(value, opt) {
    if (await fn(value, opt)) {
      return value;
    }
    return kEmpty;
  }
  return opMap(stream, filterFn, options);
}

async function opForEach(stream, fn, options) {
  validateFunctionArg(fn, 'fn');
  async function forEachFn(value, opt) {
    await fn(value, opt);
    return kEmpty;
  }
  // node drains the mapped generator with an empty for-await body. The same
  // descent is spelled out here -- an fn error propagates out of the mapped
  // generator's own body, so its cleanup runs at the throw point and no
  // abrupt-close return() call from this loop would add anything.
  const it = opMap(stream, forEachFn, options)[Symbol.asyncIterator]();
  let res = await it.next();
  while (!res.done) {
    res = await it.next();
  }
}

function opFlatMap(stream, fn, options) {
  const values = opMap(stream, fn, options);
  return (async function* flatMap() {
    for await (const val of values) {
      yield* val;
    }
  })();
}

function opDrop(stream, number, options) {
  validateOperatorOptions(options);
  const limit = toIntegerOrInfinity(number);
  return (async function* drop() {
    if (options?.signal?.aborted) {
      throw new AbortError();
    }
    let numberLeft = limit;
    for await (const val of stream) {
      if (options?.signal?.aborted) {
        throw new AbortError();
      }
      if (numberLeft-- <= 0) {
        yield val;
      }
    }
  })();
}

function opTake(stream, number, options) {
  validateOperatorOptions(options);
  const limit = toIntegerOrInfinity(number);
  return (async function* take() {
    if (options?.signal?.aborted) {
      throw new AbortError();
    }
    let numberLeft = limit;
    for await (const val of stream) {
      if (options?.signal?.aborted) {
        throw new AbortError();
      }
      if (numberLeft-- > 0) {
        yield val;
      }
      // Don't get another item from iterator in case we reached the end --
      // node's comment; the return() this early exit triggers on the source
      // iterator is what destroys a stream taken short of its EOF.
      if (numberLeft <= 0) {
        return;
      }
    }
  })();
}

async function opSome(stream, fn, options) {
  for await (const unused of opFilter(stream, fn, options)) {
    return true;
  }
  return false;
}

async function opEvery(stream, fn, options) {
  validateFunctionArg(fn, 'fn');
  // https://en.wikipedia.org/wiki/De_Morgan%27s_laws -- node's comment.
  return !(await opSome(stream, async (...args) => !(await fn(...args)), options));
}

async function opFind(stream, fn, options) {
  for await (const result of opFilter(stream, fn, options)) {
    return result;
  }
  return undefined;
}

async function opReduce(stream, hasInitial, reducer, initialValue, options) {
  validateFunctionArg(reducer, 'reducer');
  validateOperatorOptions(options);
  if (options?.signal?.aborted) {
    const err = new AbortError(options.signal.reason);
    stream.once('error', () => {}); // the error is already propagated
    // node awaits its internal eos, which RESOLVES on the errored teardown;
    // the callback form wrapped here is that promise, since the public
    // callback-less `finished` refuses instead.
    await new Promise((resolve) => {
      // the stream's destroy() returns nothing, unlike node's, so the stream
      // is handed to eos on its own line.
      stream.destroy(err);
      finished(stream, resolve);
    });
    throw err;
  }
  const ac = new AbortController();
  const signal = ac.signal;
  if (options?.signal) {
    options.signal.addEventListener('abort', () => ac.abort(), { once: true });
  }
  let gotAnyItemFromStream = false;
  try {
    for await (const value of stream) {
      gotAnyItemFromStream = true;
      if (options?.signal?.aborted) {
        throw new AbortError();
      }
      if (!hasInitial) {
        initialValue = value;
        hasInitial = true;
      } else {
        initialValue = await reducer(initialValue, value, { signal });
      }
    }
    if (!gotAnyItemFromStream && !hasInitial) {
      // node's ReduceAwareErrMissingArgs: same code, same custom message.
      throw errorOf('ERR_MISSING_ARGS', 'Reduce of an empty stream requires an initial value');
    }
  } finally {
    ac.abort();
  }
  return initialValue;
}

async function opToArray(stream, options) {
  validateOperatorOptions(options);
  const result = [];
  for await (const val of stream) {
    if (options?.signal?.aborted) {
      throw new AbortError(options.signal.reason);
    }
    result.push(val);
  }
  return result;
}

// `sentHeaders`/`sentTrailers` and the state flags node exposes through symbols
// are kept as plain fields here; they are not part of the documented client
// surface an application is expected to touch. The inbound response/trailer
// objects node does not keep on the stream at all (they pass through the events
// only, core.js emitStreamEvent) are prototype getters over the unbuilt field
// list: the object comes into being at the first read, which is what keeps a
// body-only client free of per-response allocations (OPTIMIZATION.md item 48).
class Http2ClientStream extends Stream {
  constructor(session, id, _opts) {
    super();
    this.id = id;
    this.session = session;
    // The session's one tick route -- node's queue or the batched pump of
    // lib/fast-tick.js; see stream.js.
    this._tick = session._tick;
    // Per-stream flow-control state; the connection window lives on the session.
    // Both start at the peer's advertised initial window (65535 until its SETTINGS
    // land) exactly as the server side does. The value written here is the
    // default one: the session overwrites it with the peer's number when the
    // stream is actually opened (RFC 9113 6.9.2), which may be later than this
    // construction.
    this._sendWin = session.remoteSettings.initialWindowSize;
    this._recvUsed = 0;
    // The stream is not on the session's map until the request actually opens --
    // a request queued behind a still-connecting session or a concurrency slot
    // reads {} from the state getter and true from the pending getter below
    // (node's queued shape: pending true, id undefined; the id itself is
    // reserved here at request() time, which is the one queued-shape
    // divergence and it is carried on the id, not on pending).
    this._opened = false;
    // Whether this stream is already in the session's _debt list, i.e. whether the
    // next credit pass has to visit it. Declared here so every stream shares one
    // V8 object shape; only lib/client/Http2ClientSession.js reads or writes it.
    this._debtMarked = false;
    // Bytes the application has written but that flow control has not yet let us
    // frame; kept by reference so a stalled upload costs no copy.
    this._pending = null;
    this._pendingOff = 0;
    this._writeCb = null;
    this._finalCb = null;
    // The hand-written writable half's queue: chunks waiting behind the one parked
    // in `_pending`, plus the end() bookkeeping node keeps in _writableState.
    this._wq = null;
    this._endQueued = false; // node's _writableState.ending; `aborted` reads it
    this._endCb = undefined;
    this._needDrain = false;
    this._finishScheduled = false;
    // The two stubs the session pokes: `_writableState.finished` settled
    // synchronously on the push path (client-session.js, node settles it at the
    // 'stream' event) and `errorEmitted` read by the captureRejection routing.
    // Two small objects instead of the machinery's two large ones -- that share
    // of the remaining cost is what this hand-written construction still saves.
    this._writableState = { finished: false, errorEmitted: false };
    this._readableState = { errorEmitted: false };
    // Whether the request HEADERS frame has been committed to the outbound queue.
    // _pump() returns early until this is true, so a write() that lands before the
    // 'connect' event (or before the queued request is framed) cannot put DATA on
    // the wire ahead of its stream's HEADERS -- nghttp2 reads that as INTERNAL_ERROR.
    this._headersSent = false;
    // Whether the request message is over. `endAfterHeaders` is the GET case:
    // HEADERS already carried END_STREAM, so the parked `_finalCb` must not
    // produce an empty DATA.
    this._endSent = false;
    this.endAfterHeaders = false;
    // The request-side record that the request HEADERS carried END_STREAM. The
    // public `endAfterHeaders` above is node's flag, which only inbound streams
    // get (header above); the pump reads THIS one (client-session.js).
    this._endOnHeaders = false;
    // The readable half has seen END_STREAM (server finished the response body).
    this._remoteEnded = false;
    // The hand-written readable half: flowing emits synchronously, paused buffers.
    // undefined until anything touches the readable side -- node's tri-state
    // flowing (readable.js:1901), read back by the readableFlowing getter.
    this._flowing = undefined;
    this._rbuf = null;
    // the deferred 'readable' wake guard (node's kEmittedReadable coalescing)
    this._readableScheduled = false;
    // setEncoding() state: null (octets) or the StringDecoder the chunks run
    // through at delivery. Constructing it is the validation -- an unknown name
    // throws ERR_UNKNOWN_ENCODING with StringDecoder's message, the same error
    // node's readable.setEncoding surfaces (measured on live node).
    this._decoder = null;
    this._encoding = null;
    // EOF known to the readable half, and whether 'end' itself has been
    // delivered. node's endEmitted bit flips at the emission, not at the
    // scheduling, so `readable`/`readableEnded` read the delivered flag while
    // the internal end machinery reads the scheduled one.
    this._rEof = false;
    this._endEmitted = false;
    this._endDelivered = false;
    // node's readableDidRead is the dataEmitted bit (readable.js:1857): true
    // once any delivery of octets happened.
    this._dataRead = false;
    // node's STREAM_FLAGS_ABORTED, exposed through the `aborted` getter
    // (internal/http2/core.js:2289). Set once, by the reset that found the writable
    // half still open; closeStream guards the event on it.
    this.aborted = false;
    // The peer reset this stream. nghttp2 refuses DATA and HEADERS on a closed
    // stream, so _pump must settle the writable half without framing.
    this._reset = false;
    // node keeps rstCode in the stream's C-side state, initialised with
    // NGHTTP2_NO_ERROR (internal/http2/core.js:2152), so a stream that closed
    // without a reset reports 0 -- the upstream max-reserved-streams test reads
    // exactly that off the parent request. closeStream overwrites it with the code
    // the stream closes with, whether that came from the peer, from a refusal or
    // from the destroy derivation below.
    this.rstCode = 0;
    // node's STREAM_FLAGS_CLOSED (core.js:2074, set by closeStream). It is what lets
    // _destroy tell "the wire life already ended with a code" from "this destroy is the
    // first thing to end it": the former keeps rstCode, the latter derives a code from
    // the error and the session (core.js:2512). The public `closed` getter reads it.
    this._closed = false;
    this.headersSent = false; // node flips this once HEADERS are sent
    // What request() was given, for the sentHeaders getter below. node keeps the caller's
    // map as kRawHeaders and folds it on the first read (internal/http2/core.js:2225).
    this._sentSrc = undefined;
    this._sentView = undefined;
    this.sentStatus = null;
    this.responseEmitted = false;
    // Set by the session for a stream created from PUSH_PROMISE: the first final
    // response block emits 'push' instead of 'response' (node's event model,
    // measured v26.12.1).
    this._pushed = false;
    this.additionalHeaders = [];
    // The response and trailer objects are built at the first read, not when
    // the block arrives -- the getters below. The slots start undefined so the
    // object shape is stable from construction.
    this._respFields = undefined;
    this._respFcount = 0;
    this._respSensitive = undefined;
    this._responseObject = undefined;
    this._trailerFields = undefined;
    this._trailerFcount = 0;
    this._trailerSensitive = undefined;
    this._trailersObject = undefined;
    // Set by session.request() when the application passed waitForTrailers: the last
    // DATA on the wire does not carry END_STREAM; instead 'wantTrailers' fires and
    // the app is expected to call sendTrailers() (or close()) to finish the message.
    // Matches node's STREAM_FLAGS_HAS_TRAILERS on a client stream.
    this._waitForTrailers = false;
    // node's `state.trailersReady`, and the same rule as on the server: the permission
    // to call sendTrailers() comes from the 'wantTrailers' callback, not from the
    // option. sendTrailers() is defined on the shared Http2Stream base in node
    // (internal/http2/core.js), so a client stream answers with the same three errors.
    this._trailersReady = false;
    // undefined until a trailer block is sent, the way node's kSentTrailers reads before
    // sendTrailers() (measured on a live node client); the server stream's field is the same.
    this.sentTrailers = undefined;
    // The hand-written halves' own destroy bookkeeping. allowHalfOpen stays
    // observable: ending the request body never closes the response half, and the
    // auto-close (node's autoDestroy) waits for both halves like the machinery's
    // does.
    this.allowHalfOpen = true;
    this._destroyFlag = false;
    this._defaultEnc = 'utf8';
    this._corked = 0;
    // The errored slot the public `errored` getter reads: the Error the
    // teardown carries, set when destroy runs with one (destroy.js checkError),
    // not when the event fires.
    this._errored = undefined;
    // The pipe surface's bookkeeping (node's Readable.prototype.pipe port): the
    // destinations and the await-drain record, both read by pipe/unpipe below.
    this._pipes = null;
    this._awaitDrain = null;
    // Assigned by the session right after construction: the origin the request
    // goes to (421 answers prune it from session.originSet) and node's kSID.
    this._origin = undefined;
    this._sid = 0;
  }

  // node's client sentHeaders is the request map with the pseudo-headers request() resolved
  // -- ':method' GET, ':authority' from the connect authority, ':scheme' from the transport,
  // ':path' '/' -- folded out of what the application passed (prepareRequestHeadersObject /
  // ...Array, internal/http2/util.js:717/:627, read through the getter at core.js:2225).
  // Resolved against the session as it stood when the request was made, and built on the
  // first read so a request nobody inspects pays no copy.
  get sentHeaders() {
    // A stream created from PUSH_PROMISE has neither kSentHeaders nor kRawHeaders,
    // so node's getter answers undefined (core.js:2226; measured on a live node client).
    // A request() with no headers argument is not that case: node prepares `{}` and
    // resolves the four pseudo-headers out of it (core.js:1871-1878).
    if (this._pushed) {
      return undefined;
    }
    if (this._sentView === undefined) {
      this._sentView = requestView(this._sentSrc, this.session._scheme, this.session._authority);
    }
    return this._sentView;
  }

  // node's client keeps no response object on the stream at all -- core.js
  // emitStreamEvent passes the objects through the events only -- so these two
  // are prototype getters over the raw field list: the object comes into being
  // at the first read (an event argument when a listener exists, or the getter),
  // and one build serves every later read. A body-only client pays no
  // per-response object (OPTIMIZATION.md item 48).
  get responseHeaders() {
    if (this._responseObject !== undefined) {
      return this._responseObject;
    }
    const fields = this._respFields;
    if (fields === undefined) {
      return undefined;
    }
    const o = this.session._toObject(fields, this._respFcount, this._respSensitive);
    this._respFields = undefined;
    this._respSensitive = undefined;
    this._responseObject = o;
    return o;
  }

  get trailers() {
    if (this._trailersObject !== undefined) {
      return this._trailersObject;
    }
    const fields = this._trailerFields;
    if (fields === undefined) {
      return null;
    }
    const o = this.session._toObject(fields, this._trailerFcount, this._trailerSensitive);
    this._trailerFields = undefined;
    this._trailerSensitive = undefined;
    this._trailersObject = o;
    return o;
  }

  // ---- writable side -----------------------------------------------------------
  // node's Writable.write, reduced to the shapes the client surface uses: the
  // chunk is queued, _driveW parks it in the session's `_pending` slot and the
  // session's pump frames it when the windows allow; the callback answers when
  // the octets left (the moment the machinery's _write cb answered before).
  // Backpressure is the queue itself: false while anything is parked or queued,
  // 'drain' once when it empties -- node's highWaterMark arithmetic is not
  // reproduced (documented above).
  write(chunk, encoding, cb) {
    if (typeof encoding === 'function') {
      cb = encoding; encoding = undefined;
    }
    if (this._endQueued || this._endSent || this._destroyFlag) {
      // node: write after end answers ERR_STREAM_WRITE_AFTER_END through the
      // callback and errorOrDestroy -- which destroys a LIVE stream and is a
      // no-op on one already destroyed (internal/streams/writable.js); after
      // destroy the callback carries ERR_STREAM_DESTROYED and nothing is emitted.
      const afterEnd = this._endQueued || this._endSent;
      const err = afterEnd
        ? errorOf('ERR_STREAM_WRITE_AFTER_END', 'write after end')
        : errorOf('ERR_STREAM_DESTROYED', 'Cannot call write after a stream was destroyed');
      if (cb !== undefined) {
        this._tick(cb, err);
      }
      if (afterEnd && !this._destroyFlag) {
        this.destroy(err);
      }
      return false;
    }
    const buf = typeof chunk === 'string'
      ? Buffer.from(chunk, encoding || this._defaultEnc) : chunk;
    if (this._wq === null) {
      this._wq = [];
    }
    this._wq.push([buf, cb]);
    this._driveW();
    if (this._pending !== null || this._wq.length > 0) {
      this._needDrain = true;
      return false;
    }
    return true;
  }

  end(chunk, encoding, cb) {
    if (typeof chunk === 'function') {
      cb = chunk; chunk = null;
    } else if (typeof encoding === 'function') {
      cb = encoding; encoding = null;
    }
    if (this._destroyFlag) {
      // node: end() after destroy() answers the callback with ERR_STREAM_DESTROYED
      // (internal/streams/writable.js) and changes nothing on the wire.
      if (cb !== undefined) {
        this._tick(cb, errorOf('ERR_STREAM_DESTROYED',
          'Cannot call end after a stream was destroyed'));
      }
      return this;
    }
    if (this._endQueued) {
      // node: end() on an ended writable is a no-op that still answers the
      // callback (internal/streams/writable.js end() -> writableEnded checks).
      if (cb !== undefined) {
        this._tick(cb);
      }
      return this;
    }
    // node's Writable.end flips ending here, before anything is sent -- even when
    // the body is still parked on window credit. 'aborted' reads it.
    this._endQueued = true;
    if (chunk != null) {
      const buf = typeof chunk === 'string'
        ? Buffer.from(chunk, encoding || this._defaultEnc) : chunk;
      if (this._wq === null) {
        this._wq = [];
      }
      this._wq.push([buf, undefined]);
    }
    this._endCb = cb === undefined ? EMPTY_CB : cb;
    this._driveW();
    return this;
  }

  // The pump contract (lib/client/Http2ClientSession.js _pump): exactly one chunk parked in
  // `_pending` with its `_writeCb`, settled by the session when the windows let it
  // frame; `_finalCb` parked for the END_STREAM behind the body. The hand-written
  // half keeps that shape and adds the serialization the Writable machinery used to
  // do: one chunk in flight, the rest of the queue waiting, end() parking `_finalCb`
  // behind them. When the pump settles a chunk it calls the wrapper, which answers
  // the application's callback and drives the next queue entry -- re-entrant with
  // the pump's own loop, which re-checks `_pending` after the call and so never
  // frames a chunk twice.
  _driveW() {
    if (this._pending !== null) {
      return;
    }
    if (this._wq !== null && this._wq.length > 0) {
      const [buf, cb] = this._wq.shift();
      this._pending = buf;
      this._pendingOff = 0;
      this._writeCb = () => {
        if (cb !== undefined) {
          cb();
        }
        this._driveW();
        if ((this._wq === null || this._wq.length === 0) && this._pending === null &&
            this._needDrain) {
          this._needDrain = false;
          this._tick(() => {
            if (!this._destroyFlag) {
              this.emit('drain');
            }
          });
        }
      };
      this.session._pump(this);
      return;
    }
    if (this._endQueued && this._finalCb === null && !this._endSent) {
      this._finalCb = this._endCb;
      this._endCb = undefined;
      this.session._pump(this);
    }
  }

  // Called by the session once the writable half has been fully framed and
  // END_STREAM put on the wire. 'finish' fires one tick later, in node's order:
  // writableFinished true, then the event (the machinery's prefinish/finish pair
  // collapsed into one tick -- a documented simplification).
  _writableDone() {
    this._endSent = true;
    const cb = this._finalCb;
    if (cb !== null) {
      this._finalCb = null; cb();
    }
    // node fires 'finish' only for an end() accepted on a live writable. The
    // teardown routes end a destroyed stream: an application destroy whose
    // closeStream runs inside the destroy chain reports 'close' and no 'finish'
    // (client-destroy-code.test.js 'an open request body'), while an inbound
    // reset closes the writable before destroy() is called and 'finish' fires
    // for every reset code (client-rst.test.js). The two routes still differ by
    // the flag at this point -- the framing is synchronous inside _closeStream
    // -- so the decision is made here, not in the tick.
    if (!this._finishScheduled && !this._destroyFlag) {
      this._finishScheduled = true;
      this._tick(() => {
        this._writableState.finished = true;
        this.emit('finish');
        this._maybeAutoClose();
      });
    }
  }

  // Writable-side corking, as a counting stub -- the server's shape (lib/Http2Stream.js
  // cork()): node's Writable.cork buffers write()/end() and defers the DATA to the
  // wire until corked reaches 0; the wire here sends straight through. Only the count
  // is observable.
  cork() {
    this._corked++;
  }

  uncork() {
    if (this._corked > 0) {
      this._corked--;
    }
  }

  // node's Writable.setDefaultEncoding: the WRITABLE half's default -- what an
  // encoding-less write(string) encodes with. The lowercase fold and the
  // ERR_UNKNOWN_ENCODING refusal are node's (lib/Http2Stream.js, measured).
  setDefaultEncoding(encoding) {
    if (typeof encoding === 'string') {
      encoding = encoding.toLowerCase();
    }
    if (!Buffer.isEncoding(encoding)) {
      const err = new TypeError(`Unknown encoding: ${encoding}`);
      err.code = 'ERR_UNKNOWN_ENCODING';
      throw err;
    }
    this._defaultEnc = encoding;
    return this;
  }

  // node's readable.setEncoding: the decoder runs at delivery, so chunks buffered
  // before the call decode like chunks after it (node decodes at push() time and
  // re-decodes on encoding change; the observable contract -- every 'data' and
  // every read() past the call yields decoded strings -- is the same shape here,
  // decoded at the delivery site instead). The delivery sites are the flowing
  // emit in _onData, read(), _flushBuffered, push() and the decoder.end() tail in
  // _scheduleEnd; a decoder holding a partial multibyte char returns '' and
  // nothing is delivered for it (measured: node pushes one 'data' for a char
  // split across two chunks, never an empty string).
  setEncoding(encoding) {
    this._decoder = new StringDecoder(encoding);
    this._encoding = encoding;
    return this;
  }

  // ---- readable half -----------------------------------------------------------
  // Flowing mode is the synchronous emit('data') the server's _recvData uses -- the
  // fast path item 42 gated, with no readableState and no nextTick flow loop. Paused
  // mode buffers and serves read(); 'end' is scheduled one tick after the queue
  // drains at a known EOF, the one nextTick the delivery pays (node's endReadable).
  // The 'end'-waits-for-the-drain rule and the node-kick (an unconsumed response
  // still reaches 'end') both carry over from _endRead.
  _onData(buf) {
    this._remoteEnded = false;
    // The session can hand over an empty DATA payload (_onDataFrame delivers
    // buf.subarray(p, p + l) even when l === 0); node's push() is a no-op for an
    // empty buffer, so no 'data' reaches the application -- the hand-written half
    // has to drop it explicitly.
    if (this._destroyFlag || buf.length === 0) {
      return;
    }
    if (this._flowing === true) {
      const d = this._decoder;
      if (d !== null) {
        const s = d.write(buf);
        if (s.length !== 0) {
          this._dataRead = true;
          this.emit('data', s);
        }
        return;
      }
      this._dataRead = true;
      this.emit('data', buf);
      return;
    }
    if (this._rbuf === null) {
      this._rbuf = [];
    }
    this._rbuf.push(buf);
    this.emit('readable');
  }

  read(n) {
    if (n === undefined) {
      n = NaN;
    } else if (!Number.isInteger(n)) {
      n = Number.parseInt(n, 10);
    }
    if (this._destroyFlag) {
      return null;
    }
    const rbuf = this._rbuf;
    let ret = null;
    if (rbuf !== null && rbuf.length > 0 && (Number.isNaN(n) || n > 0)) {
      const first = rbuf.shift();
      if (typeof first === 'string') {
        // the decoder tail _scheduleEnd queued: already decoded, never merged
        ret = first;
      } else if (Number.isNaN(n)) {
        // node's no-argument read() drains the whole queue as one chunk:
        // howMuchToRead(undefined) answers state.length and fromList concats
        if (rbuf.length === 0) {
          ret = first;
        } else {
          const parts = [first];
          while (rbuf.length > 0) {
            parts.push(rbuf.shift());
          }
          ret = parts.length === 1 ? first : Buffer.concat(parts);
        }
      } else if (first.length > n) {
        // the whole-first-chunk slice: a view of the buffer the session read
        // off the socket, never a copy (AGENTS.md 5: an issued buffer stays
        // valid under the application).
        rbuf.unshift(first.subarray(n));
        ret = first.subarray(0, n);
      } else if (first.length === n || rbuf.length === 0 ||
                 typeof rbuf[0] === 'string') {
        ret = first;
      } else {
        // node's fromList gathers n octets across queue entries
        const parts = [first];
        let got = first.length;
        while (got < n && rbuf.length > 0 && typeof rbuf[0] !== 'string') {
          const next = rbuf.shift();
          if (got + next.length <= n) {
            parts.push(next);
            got += next.length;
          } else {
            parts.push(next.subarray(0, n - got));
            rbuf.unshift(next.subarray(n - got));
            got = n;
          }
        }
        ret = parts.length === 1 ? first : Buffer.concat(parts);
      }
      const d = this._decoder;
      if (d !== null && typeof ret !== 'string') {
        // the decoder tail queued by _scheduleEnd arrives as a string -- the
        // only string in the queue -- and must not be decoded again
        ret = d.write(ret);
        // a partial multibyte char at the queue head: node's fromList keeps
        // pulling until it has a string, so this read() cannot answer '' --
        // the queue drains through the decoder (the decode happens after the
        // gather, the way fromList decodes the concatenated buffer).
        while (ret.length === 0 && rbuf.length > 0) {
          ret = d.write(rbuf.shift());
        }
        if (ret.length === 0) {
          ret = null;
        }
      }
      if (ret !== null) {
        this._dataRead = true;
        this.emit('data', ret);
      }
    }
    if ((this._rbuf === null || this._rbuf.length === 0) && this._rEof === true) {
      // the tail of node's read(): the queue drained at a known EOF -- end-of-stream
      this._scheduleEnd();
    }
    return ret;
  }

  _scheduleEnd(force) {
    if (this._endEmitted || (this._destroyFlag && force !== true)) {
      return;
    }
    // The decoder tail node's onEofChunk delivers before 'end': the octets a
    // partial multibyte char held come out as the replacement character
    // (measured: StringDecoder.end() at a mid-char EOF answers '\uFFFD').
    // node pushes the tail into the queue -- so a pull-mode consumer reads it
    // as a chunk and 'end' waits behind it -- while a flowing consumer gets it
    // as one more 'data'.
    if (this._decoder !== null) {
      const tail = this._decoder.end();
      if (tail.length !== 0) {
        if (this._flowing === true) {
          this._dataRead = true;
          this.emit('data', tail);
        } else {
          if (this._rbuf === null) {
            this._rbuf = [];
          }
          // already decoded: read() must not run it through the decoder again
          this._rbuf.push(tail);
          // node's onEofChunk push lands the tail in the queue and the
          // 'readable' wake fires on the NEXT tick (readable.js emitReadable,
          // kEmittedReadable coalescing). The wake must not be synchronous
          // here: this path queues the tail from inside read(), before the
          // consumer's own waiter (the iterator's promise executor) has
          // registered, so a synchronous emit would be lost.
          if (this._readableScheduled !== true) {
            this._readableScheduled = true;
            this._tick(() => {
              this._readableScheduled = false;
              if (this._destroyFlag || this._flowing === true ||
                  this.listenerCount('readable') === 0) {
                return;
              }
              if (this._rbuf === null || this._rbuf.length === 0) {
                return;
              }
              this.emit('readable');
            });
          }
          return;
        }
      }
    }
    this._endEmitted = true;
    this._tick(() => {
      // node's endReadableNT emits 'end' only while the readable half never
      // errored (internal/streams/readable.js:2145, kErrored in the state
      // mask): a destroy(err) landing between the schedule and the tick
      // suppresses the queued 'end'. Without the delivery-time check an
      // iterator's settle(null) outruns the destroy's 'error' pair and a
      // helper started mid-teardown answers a clean done (the some/every
      // shape, measured on node v26.12.1: every() rejects ABORT_ERR).
      if (this._errored !== undefined) {
        return;
      }
      this._endDelivered = true;
      this.emit('end');
      this._maybeAutoClose();
    });
  }

  // The session decoded END_STREAM for this stream (or a destroy forces the EOF).
  _endRead() {
    if (this._remoteEnded) {
      return;
    }
    this._remoteEnded = true;
    this._rEof = true;
    if (this._rbuf !== null && this._rbuf.length > 0) {
      // buffered octets a paused consumer has not pulled yet: 'end' waits for the
      // drain, the way node's push(null) parks the EOF behind the buffer.
      return;
    }
    // Empty queue at a known EOF: node kicks the readable half here -- its
    // onStreamClose calls stream.read(0) on the client branch
    // (internal/http2/core.js:641), so an unconsumed response still reaches 'end'
    // (and, with the writable finished, auto-destroy's 'close'): a request the
    // application never resumed -- the upstream capture-rejection shape, an empty
    // 500 body -- never closed without it (measured on live node).
    this._scheduleEnd();
  }

  // node's Readable.push, at this stream's delivery fidelity: flowing delivers
  // synchronously through the decoder, paused queues and wakes 'readable'. The
  // decision order is node's readableAddChunkPushByteMode: convert, then the
  // empty-chunk branch, and only after it the after-EOF error and the destroyed
  // silence (lib/Http2Stream.js push(), measured against node). An empty chunk queues
  // nothing and there is no watermark, so the canPushMore verdict is always true.
  push(chunk, encoding) {
    if (chunk === null) {
      // push(null) is the EOF into the readable queue: silent when the EOF is
      // already known (node's onEofChunk early return), parked behind the buffer
      // like the wire's END_STREAM (_endRead).
      if (this._rEof !== true && this._endEmitted !== true) {
        this._rEof = true;
        if (this._rbuf === null || this._rbuf.length === 0) {
          this._scheduleEnd();
        }
      }
      return false;
    }
    if (chunk === undefined) {
      // node's byte-mode chain lets undefined fall past the type error into the
      // empty-chunk branch: no queueing, no event.
      return true;
    }
    let buf = chunk;
    if (typeof buf === 'string') {
      buf = Buffer.from(buf, encoding || 'utf8'); // the readable side keeps its own 'utf8'
    } else if (buf instanceof Buffer) {
      // keep
    } else if (ArrayBuffer.isView(buf)) {
      buf = Buffer.from(buf.buffer, buf.byteOffset, buf.byteLength);
    } else {
      this.destroy(errorOf('ERR_INVALID_ARG_TYPE',
        'The "chunk" argument must be of type string or an instance of Buffer, ' +
        'ArrayBufferView, or DataView'));
      return false;
    }
    if (buf.length === 0) {
      return true;
    }
    if (this._rEof === true || this._endDelivered === true) {
      const err = errorOf('ERR_STREAM_PUSH_AFTER_EOF', 'push() after EOF');
      if (!this._destroyFlag) {
        // node's errorOrDestroy destroys the stream through its autoDestroy, so
        // this arrives as 'error' then 'close' on the next ticks -- the same
        // route the write-after-end shape takes in write() above.
        this.destroy(err);
      }
      return false;
    }
    if (this._destroyFlag || this._readableState.errorEmitted === true) {
      return false; // node: kDestroyed|kErrored is the silent false
    }
    if (this._flowing === true) {
      const d = this._decoder;
      if (d !== null) {
        const s = d.write(buf);
        if (s.length !== 0) {
          this._dataRead = true;
          this.emit('data', s);
        }
        return true;
      }
      this._dataRead = true;
      this.emit('data', buf);
      return true;
    }
    if (this._rbuf === null) {
      this._rbuf = [];
    }
    this._rbuf.push(buf);
    this.emit('readable');
    return true;
  }

  pause() {
    this._flowing = false;
    return this;
  }

  resume() {
    if (this._flowing !== true) {
      this._flowing = true;
      const rbuf = this._rbuf;
      if (rbuf !== null && rbuf.length > 0) {
        // node's resume() flips the flowing bit synchronously but the delivery
        // itself runs on the kResumeScheduled next tick (readable.js).
        this._tick(() => {
          if (this._flowing === true && !this._destroyFlag) {
            this._flushBuffered();
          }
        });
      }
    }
    return this;
  }

  // node's isPaused reads flowing === false (measured: false on a fresh stream,
  // true after pause(), false again after resume()).
  isPaused() {
    return this._flowing === false;
  }

  _flushBuffered() {
    const rbuf = this._rbuf;
    const d = this._decoder;
    while (this._flowing === true && !this._destroyFlag && rbuf !== null &&
           rbuf.length > 0) {
      let s = rbuf.shift();
      if (d !== null && typeof s !== 'string') {
        s = d.write(s);
        if (s.length === 0) {
          continue;
        }
      }
      this._dataRead = true;
      this.emit('data', s);
    }
    if (this._flowing === true && !this._destroyFlag &&
        (this._rbuf === null || this._rbuf.length === 0) && this._rEof === true) {
      this._scheduleEnd();
    }
  }

  // node: attaching 'data' flips the stream flowing and flushes whatever buffered
  // on the resume tick (readable.js data-listener resume). once('data') misses
  // this -- the same gap the server's on() override carries.
  on(name, fn) {
    if (name === 'data' && this._flowing !== true && !this._destroyFlag) {
      this._flowing = true;
      const rbuf = this._rbuf;
      if (rbuf !== null && rbuf.length > 0) {
        this._tick(() => {
          if (this._flowing === true && !this._destroyFlag) {
            this._flushBuffered();
          }
        });
      }
    }
    return super.on(name, fn);
  }

  // node's autoDestroy: the stream closes itself when both halves are done. The
  // gate reads the two flags the machinery would have -- the readable side's
  // scheduled 'end' and the writable side's END_STREAM on the wire. A GET whose
  // request writable the application never ended never auto-closes (node's
  // machinery does not close it either; the session dropped the id already).
  _maybeAutoClose() {
    if (this._destroyFlag || this._endEmitted !== true || this._endSent !== true) {
      return;
    }
    this.destroy();
  }

  // node's closeStream (core.js:2071) minus the RST submission, which each caller
  // decides for itself: _destroy forces one, the session's outbound refusal submits the
  // refusal's own code, and an inbound reset submits none (kNoRstStream). What is shared
  // is the record and the writable half -- 'aborted' turns on whether end() was *called*,
  // not whether the octets went out, so a request body still open is 'aborted' and then
  // ended, and the stream reports 'finish' and writableEnded like node's (measured on
  // v26.12.1 for codes 0, 1 and 8 against a raw peer, with and without END_STREAM).
  // The ending flip is done directly instead of through public end(): _destroy's
  // closeStream runs after destroy() already flagged the stream, and node's
  // closeStream ends the writable during teardown without the application-facing
  // destroyed guard.
  _closeStream(code, errored) {
    this._closed = true;
    this.rstCode = code;
    if (!this.writableEnded) {
      if (!this.aborted) {
        this.aborted = true;
        this.emit('aborted');
      }
      // node's closeStream calls end() in both routes, but whether it takes
      // effect is the machinery's decision: a clean destroy accepts it --
      // writableEnded true afterwards (client-destroy-code.test.js 'an open
      // request body') -- while an errored destroy refuses it the way
      // end() on an errored stream answers ERR_STREAM_DESTROYED without setting
      // ending, and writableEnded stays false ('an open request body and an
      // error'). 'aborted' fires in both.
      if (errored !== true) {
        this._endQueued = true;
        // node's closeStream ends the writable with no application callback:
        // the machinery's end(undefined) parks a nop, and _writableDone settles
        // it -- park the same EMPTY_CB here, or _driveW promotes undefined into
        // _finalCb and the pump crashes.
        this._endCb = EMPTY_CB;
        this._driveW();
      }
    }
  }

  // The peer reset this stream. node runs two steps in this order -- closeStream, then
  // the readable decision in onStreamClose (internal/http2/core.js:607) -- and both are
  // observable: the writable half is closed first, and a clean reset waits for the
  // buffered body instead of discarding it. onStreamClose then calls `stream.destroy()`
  // with NO error (core.js:624): the error the application sees is the one _destroy
  // synthesizes from rstCode, which is why the code has to be recorded before it.
  _onRst(code) {
    this._reset = true;
    this._closeStream(code);
    // NO_ERROR is a clean end, not a reset that discards: node pushes null and destroys
    // on 'end' ("Preserve buffered reads after a clean reset"), so 'end' fires once the
    // body is consumed. A body nobody consumes keeps the stream open on node too --
    // measured, no 'close' until a read -- so the wait is parity, not a leak we invent.
    if (code === NO_ERROR && this.readable) {
      this._endRead();
      this.once('end', () => this.destroy());
      return;
    }
    this.destroy();
  }

  // Destroying the stream is how the application abandons a request
  // (`stream.destroy()`, or `close()`). node derives the code here
  // (core.js:2503-2522) rather than fixing it: a stream whose wire life already
  // ended keeps the code it closed with, otherwise the session's goaway/destroy
  // code is the starting point, and an error overrides it -- the session's code
  // first, then CANCEL for node's own AbortError, then INTERNAL_ERROR. Measured on
  // a live node client against a raw peer: destroy() frames RST_STREAM(0) and
  // reports rstCode 0, destroy(new Error()) frames RST_STREAM(2) and reports
  // rstCode 2, and an aborted options.signal frames RST_STREAM(8) and reports
  // rstCode 8. The old unconditional rstStream(id) framed CANCEL for all three
  // and left rstCode at 0. The teardown runs one tick after the call (node's
  // destroy chain defers _destroy the same way); 'error' then 'close' fire from
  // that tick, one tick earlier than the machinery's emitErrorNT pair.
  destroy(err) {
    if (this._destroyFlag) {
      // streams.destroy() silently drops an error handed to an already-destroyed
      // stream (internal/streams/destroy.js)
      return;
    }
    this._destroyFlag = true;
    // node's destroy() runs _destroy inline -- the constructed branch calls
    // _destroy synchronously (internal/streams/destroy.js:49), so the destroyed
    // flag, the RST and the forced EOF are all settled before the caller's next
    // await; deferring the body here made a return() that resumes in a
    // microtask read rstCode before the teardown reached the wire, a shape node
    // does not have.
    this._destroyBody(err);
  }

  _destroyBody(err) {
    const session = this.session;
    const sessionCode = session.goawayCode || session._destroyCode;
    let code = this._closed ? this.rstCode : sessionCode;
    if (err != null) {
      if (sessionCode) {
        code = sessionCode;
      } else if (err instanceof AbortError) {
        code = CANCEL;
      } else {
        code = INTERNAL_ERROR;
      }
    }
    // The error the teardown carries, whether the caller's own or the one
    // synthesized from the code. Derived ahead of closeStream on purpose: the
    // machinery decides at closeStream time whether end() takes effect, so
    // closeStream needs the verdict, not just the code.
    const verdict = err != null ? err
      : (code !== NO_ERROR && code !== CANCEL ? streamErrorOf(code) : null);
    if (!this._closed) {
      this._closeStream(code, verdict != null);
      // A stream the session never opened has no id on the wire: rstStream finds nothing
      // and submits nothing, which is node's kNoRstStream for a pending stream.
      session.rstStream(this.id, code);
    }
    // node's _destroy pushes null unconditionally, after closeStream and before the
    // handle goes -- but its readable machinery only delivers that EOF as 'end' when
    // the stream did not error: an errored destroy errors the readable half and
    // endReadableNT suppresses 'end' for it. The transcript rule (client-rst.test.js,
    // client-fatal.test.js): NO_ERROR and CANCEL reach 'end', an error code does not --
    // so a CANCEL reset -- and an application destroy() with the body already consumed
    // -- reports 'end' (measured on v26.12.1), while the fatal-frame teardown and an
    // application destroy(err) end with the error/close pair only. The machinery
    // delivers its 'end' before 'close' (push(null) inside _destroy, endReadable
    // ahead of the destroy chain), so the forced EOF is emitted in the same tick
    // instead of scheduled behind. node's unread DATA lives in nghttp2's handle
    // buffer, invisible to the JS readable until the first _read() pulls it
    // (core.js:2417 flags didRead), so a stream nobody read has an EMPTY JS buffer
    // at the push(null) and 'end' fires (measured: close(0) at the response tick
    // reports aborted, finish, end, close); only a stream that read and then paused
    // -- with delivered bytes parked in the JS buffer -- keeps 'end' waiting for a
    // consumer that never comes. _dataRead is that didRead here. The extension is
    // bound to NO_ERROR alone: node reaches onStreamClose's push(null) only through
    // the NO_ERROR else-branch (core.js:615-631) -- every other code, including
    // CANCEL, destroys directly and _destroy's push(null) is a no-op behind the
    // destroyed flag, so a close(8) on an unread body stops at aborted+finish
    // (measured both stacks), and a never-read inbound CANCEL keeps the stream open
    // for a consumer (measured: finish only, no close, on both stacks).
    if (verdict == null && this._rEof !== true && this._endEmitted !== true &&
        (this._flowing === true || (code === NO_ERROR &&
         (this._dataRead !== true || this._rbuf === null || this._rbuf.length === 0)))) {
      this._rEof = true;
      this._endEmitted = true;
      let tail = null;
      if (this._decoder !== null) {
        tail = this._decoder.end();
        if (tail.length !== 0) {
          this._dataRead = true;
        }
      }
      this._endDelivered = true;
      // The delivery rides _tick so it lands behind the 'finish' the teardown's
      // writable end scheduled ahead of it -- node's transcript for an inbound
      // reset is aborted, finish, then the readable verdict (client-rst.test.js),
      // and a synchronous 'end' would invert that pair now that destroy() runs
      // its body inline.
      this._tick(() => {
        if (tail !== null && tail.length !== 0) {
          this.emit('data', tail);
        }
        this.emit('end');
      });
    }
    // The error/close pair is one nextTick behind the teardown body the way
    // node's is: onDestroy schedules emitErrorCloseNT/emitCloseNT
    // (internal/streams/destroy.js _destroy), so a destroy(err) arrives as
    // 'error' then 'close' on the next ticks while the destroyed flag and the
    // wire rst are already synchronous. The pair stays one tick -- a surface
    // test that settles on the destroyed flag reads its report before the
    // events, exactly as the same shape reads on node.
    if (verdict != null) {
      this._errored = verdict;
      this._readableState.errorEmitted = true;
      this._writableState.errorEmitted = true;
      process.nextTick(() => {
        this.emit('error', verdict);
        this.emit('close');
      });
    } else {
      process.nextTick(() => {
        this.emit('close');
      });
    }
  }

  // node: Http2Stream.close (internal/http2/core.js:2474) -- validateInteger 0..2^32-1,
  // validateFunction; a second call on a closed stream is a silent no-op; the callback
  // rides 'close' and receives no arguments (measured: cb(0)). closeStream's RST default
  // is kSubmitRstStream (core.js:2071): it goes out at once unless the writable was
  // already ending, not finished, and the code is NO_ERROR -- that shape rides 'finish'
  // (core.js:2095-2101; the `ending` there is destructured BEFORE closeStream's own
  // end() flips it, which is why a POST with an open body RSTs at once). Measured on a
  // live node v26.12.1 client: a GET (auto-ended and finished) and that open-body POST
  // -- which 'aborted's, its writable never having ended -- both RST at once, and the
  // JS teardown ('error' for a code past 0 and 8, then 'close') lands a turn later,
  // with the full state object still readable in the same tick. destroy() itself runs
  // its body inline here; close() defers the destroy one tick to keep that same-tick
  // state read.
  close(code = NO_ERROR, callback) {
    validateRstCode(code, callback);
    if (this.closed) {
      return;
    }
    if (callback !== undefined) {
      this.once('close', callback);
    }
    const ending = this._endQueued === true;
    this._closeStream(code);
    if (ending && this.writableFinished !== true && code === NO_ERROR) {
      this.once('finish', () => {
        this.session.rstStream(this.id, code);
        this._tick(() => this.destroy());
      });
      return;
    }
    this.session.rstStream(this.id, code);
    this._tick(() => this.destroy());
  }

  // node's Http2Stream.sendTrailers(headers) -- the same base method the server stream
  // exposes, so the same three guards in the same order, all synchronous throws:
  // destroyed -> ERR_HTTP2_INVALID_STREAM, already sent -> ERR_HTTP2_TRAILERS_ALREADY_SENT,
  // and 'wantTrailers' not yet emitted -> ERR_HTTP2_TRAILERS_NOT_READY.
  sendTrailers(trailers) {
    if (this._destroyFlag) {
      const err = new Error('The stream has been destroyed');
      err.code = 'ERR_HTTP2_INVALID_STREAM';
      throw err;
    }
    if (this.sentTrailers) {
      const err = new Error('Trailing headers have already been sent');
      err.code = 'ERR_HTTP2_TRAILERS_ALREADY_SENT';
      throw err;
    }
    if (!this._trailersReady) {
      const err = new Error(
        'Trailing headers cannot be sent until after the wantTrailers event is emitted');
      err.code = 'ERR_HTTP2_TRAILERS_NOT_READY';
      throw err;
    }
    // node drops the permission flag before touching the wire so a second
    // sendTrailers() hits the ALREADY_SENT guard. The bytes are built inside the
    // session, which also puts HEADERS+END_STREAM on the wire for this stream id.
    this._waitForTrailers = false;
    this._trailersReady = false;
    this.session._sendTrailers(this, trailers);
    // node records a null-prototype copy, not the caller's map
    // (`headers = ObjectAssign({ __proto__: null }, headers)` then
    // `this[kSentTrailers] = headers`, internal/http2/core.js sendTrailers), and only
    // once the block has been built -- a trailer map the encoder refuses leaves
    // sentTrailers unset on both stacks.
    this.sentTrailers = Object.assign({ __proto__: null }, trailers);
  }

  // node's Readable.prototype.pipe (internal/streams/readable.js:978), not the
  // legacy Stream.prototype.pipe the bare base would supply: the tracked
  // destination list, the unpipe() surface, and the teardown that makes a
  // destroyed or finished source end and unpipe its destinations -- measured
  // on a live node the sink of a stream destroyed mid-pipe reports
  // pipe,finish,unpipe,close where the legacy base stops at pipe,close
  // (test/pipe-parity.test.js). The await-drain bookkeeping is node's
  // single-dest fast value promoted to a Set for the second destination.
  pipe(dest, options) {
    const src = this;
    if (src._pipes === null) {
      src._pipes = [];
    }
    src._pipes.push(dest);

    const doEnd = (!options || options.end !== false) &&
                  dest !== process.stdout && dest !== process.stderr;
    const endFn = doEnd ? onend : unpipe;
    if (src._endDelivered === true) {
      src._tick(endFn);
    } else {
      src.once('end', endFn);
    }

    dest.on('unpipe', onunpipe);
    function onunpipe(readable, unpipeInfo) {
      if (readable === src) {
        if (unpipeInfo && unpipeInfo.hasUnpiped === false) {
          unpipeInfo.hasUnpiped = true;
          cleanup();
        }
      }
    }

    function onend() {
      dest.end();
    }

    let ondrain;
    let cleanedUp = false;
    function cleanup() {
      dest.removeListener('close', onclose);
      dest.removeListener('finish', onfinish);
      if (ondrain) {
        dest.removeListener('drain', ondrain);
      }
      dest.removeListener('error', onerror);
      dest.removeListener('unpipe', onunpipe);
      src.removeListener('end', onend);
      src.removeListener('end', unpipe);
      src.removeListener('data', ondata);
      cleanedUp = true;
      // a dest that errored or closed while the source waited on its drain
      // must not leave the flow parked for a writer that is gone
      if (ondrain && src._awaitDrain !== null) {
        ondrain();
      }
    }

    function pause() {
      if (!cleanedUp) {
        if (src._pipes.length === 1 && src._pipes[0] === dest) {
          src._awaitDrain = dest;
        } else if (src._pipes.includes(dest)) {
          if (!(src._awaitDrain instanceof Set)) {
            src._awaitDrain = new Set(src._awaitDrain === null ? [] : [src._awaitDrain]);
          }
          src._awaitDrain.add(dest);
        }
        src.pause();
      }
      if (!ondrain) {
        ondrain = pipeOnDrain;
        dest.on('drain', ondrain);
      }
    }

    function pipeOnDrain() {
      const a = src._awaitDrain;
      if (a === dest) {
        src._awaitDrain = null;
      } else if (a instanceof Set) {
        a.delete(dest);
      }
      const still = src._awaitDrain;
      if ((still === null || still.size === 0) && src.listenerCount('data') > 0) {
        src.resume();
      }
    }

    src.on('data', ondata);
    function ondata(chunk) {
      try {
        if (dest.write(chunk) === false) {
          pause();
        }
      } catch (error) {
        dest.destroy(error);
      }
    }

    // If the dest has an error, then stop piping into it. However, don't
    // suppress the throwing behavior for this (node's comment, verbatim rule).
    function onerror(er) {
      unpipe();
      dest.removeListener('error', onerror);
      if (dest.listenerCount('error') === 0) {
        const s = dest._writableState || dest._readableState;
        if (s && !s.errorEmitted) {
          dest.destroy(er);
        } else {
          dest.emit('error', er);
        }
      }
    }
    dest.prependListener('error', onerror);

    // Both close and finish should trigger unpipe, but only once.
    function onclose() {
      dest.removeListener('finish', onfinish);
      unpipe();
    }
    dest.once('close', onclose);
    function onfinish() {
      dest.removeListener('close', onclose);
      unpipe();
    }
    dest.once('finish', onfinish);

    function unpipe() {
      src.unpipe(dest);
    }

    dest.emit('pipe', src);

    if (dest.writableNeedDrain === true) {
      pause();
    } else if (src._flowing !== true) {
      src.resume();
    }
    return dest;
  }

  // node's Readable.prototype.unpipe (readable.js:1180): no argument removes
  // every destination and stops the flow; one argument removes that
  // destination if it is piped to, and the call is its own 'unpipe' event
  // onto the dest with the hasUnpiped record the pipe closure cleans up on.
  unpipe(dest) {
    const pipes = this._pipes;
    if (pipes === null || pipes.length === 0) {
      return this;
    }
    if (!dest) {
      const dests = pipes;
      this._pipes = [];
      this.pause();
      for (let i = 0; i < dests.length; i++) {
        dests[i].emit('unpipe', this, { hasUnpiped: false });
      }
      return this;
    }
    const index = pipes.indexOf(dest);
    if (index === -1) {
      return this;
    }
    pipes.splice(index, 1);
    if (pipes.length === 0) {
      this.pause();
    }
    dest.emit('unpipe', this, { hasUnpiped: false });
    return this;
  }

  // node's Readable.prototype.compose (readable.js:1810 plus
  // internal/streams/compose.js, the Node-stream branch): the composed Duplex
  // writes into this and reads out of the chain behind it. h2lean drives the
  // two-stream chain with its own pipe() above -- the port of
  // Readable.prototype.pipe -- where node uses internal/streams/pipeline; for
  // the prototype method's single argument those are the same chain (src
  // 'end' -> dest.end(), src error -> dest teardown), and the rest is node's
  // wiring verbatim: d._write into head with the drain callback, d._final =
  // head.end(), tail 'data'/'end' into d.push, teardown destroying the tail.
  // Web streams (TransformStream and friends) are refused here where node
  // composes them -- KNOWN DIVERGENCE, stated in the header.
  compose(stream, options) {
    if (options != null) {
      validateObjectArg(options, 'options');
    }
    validateSignalArg(options);
    const tail = typeof stream === 'function' ? Duplex.from(stream) : stream;
    if (tail === null || typeof tail !== 'object' ||
        typeof tail.pipe !== 'function' || typeof tail.write !== 'function') {
      // node's internal compose SKIPS non-streams in its own loop (the
      // "TODO: add checks for non streams" branch) and the refusal actually
      // comes from pipeline's `body` validation -- measured code:
      // ERR_INVALID_ARG_TYPE, not ERR_INVALID_ARG_VALUE.
      throw errorOf('ERR_INVALID_ARG_TYPE',
        'The "body" argument must be of type function or an instance of Stream. ' +
        `Received type ${typeof stream} (${inspect(stream)}).`);
    }
    let ondrain = null;
    let onfinish = null;
    let onclose = undefined;
    const src = this;
    const d = new Duplex({
      writableObjectMode: !!src.writableObjectMode,
      readableObjectMode: !!tail.readableObjectMode,
      writable: true,
      readable: true
    });

    function onfinished(err) {
      const cb = onclose;
      onclose = null;
      if (cb) {
        cb(err);
      } else if (err) {
        d.destroy(err);
      }
    }

    // the writable half, node's d._write/d._final over head = this.
    d._write = function (chunk, encoding, callback) {
      if (src.write(chunk, encoding)) {
        callback();
      } else {
        ondrain = callback;
      }
    };
    d._final = function (callback) {
      src.end();
      onfinish = callback;
    };
    src.on('drain', () => {
      if (ondrain) {
        const cb = ondrain;
        ondrain = null;
        cb();
      }
    });

    // node's pipeline([head, tail], onfinished): the chain is this pipe, and
    // any chain error reaches onfinished the way the pipeline callback takes
    // it (the pipe's own dest-side teardown is already node's behaviour).
    src.pipe(tail);
    src.on('error', onfinished);
    tail.on('error', onfinished);

    // node's eos(toRead, cb) that releases d._final's callback.
    finished(tail, () => {
      if (onfinish) {
        const cb = onfinish;
        onfinish = null;
        cb();
      }
    });

    // the readable half, node's tail 'data'/'end' push.
    d._read = function () {
      tail.resume();
    };
    tail.on('data', (chunk) => {
      if (!d.push(chunk)) {
        tail.pause();
      }
    });
    tail.on('end', () => {
      d.push(null);
    });

    d._destroy = function (err, callback) {
      if (!err && onclose !== null) {
        err = new AbortError();
      }
      ondrain = null;
      onfinish = null;
      destroyStream(tail, err);
      if (onclose === null) {
        callback(err);
      } else {
        onclose = callback;
      }
    };

    if (options && options.signal) {
      addAbortSignal(options.signal, d);
    }
    return d;
  }

  // node's legacy Readable.prototype.wrap (readable.js:1503) -- the "ugly
  // unfortunate mess of history" that turns any event source into readable
  // data on this stream. It is honest machinery here because push() is node's
  // and the pull-side resume hook fires where node's maybeReadMore would call
  // _read.
  wrap(stream) {
    let paused = false;
    stream.on('data', (chunk) => {
      if (!this.push(chunk) && stream.pause) {
        paused = true;
        stream.pause();
      }
    });
    stream.on('end', () => {
      this.push(null);
    });
    stream.on('error', (err) => {
      if (!this.destroyed) {
        this.destroy(err);
      }
    });
    stream.on('close', () => {
      if (!this.destroyed) {
        this.destroy();
      }
    });
    stream.on('destroy', () => {
      if (!this.destroyed) {
        this.destroy();
      }
    });
    this._read = () => {
      if (paused && stream.resume) {
        paused = false;
        stream.resume();
      }
    };
    const streamKeys = Object.keys(stream);
    for (let j = 0; j < streamKeys.length; j++) {
      const i = streamKeys[j];
      if (this[i] === undefined && typeof stream[i] === 'function') {
        this[i] = stream[i].bind(stream);
      }
    }
    return this;
  }

  // --- the async-iteration surface ---------------------------------------------
  // node's readable-iteration protocol and the fourteen helpers the public
  // `stream` module bolts onto the same prototype (lib/Http2Stream.js carries the
  // server-side port and the measurements): the transform family returns
  // `Readable.from(generator)` -- measured on a live node stream: `map(fn)`
  // yields an objectMode Readable -- and the promise family returns the
  // operation's promise. The iterator itself is a pull machine over read();
  // break over for-await destroys through the iterator's return() (the
  // AbortError into destroy(), RST CANCEL(8), events aborted, error:ABORT_ERR,
  // close), while a natural end leaves the stream alive -- node reaches
  // finalize() in both cases, but Http2Stream sets autoDestroy false
  // (core.js:2132), so only the still-active return() branch satisfies
  // finalize's second clause.
  [Symbol.asyncIterator]() {
    return createStreamIterator(this, undefined);
  }

  iterator(options) {
    if (options !== undefined) {
      validateObjectArg(options, 'options');
    }
    return createStreamIterator(this, options);
  }

  map(fn, options) {
    return Readable.from(opMap(this, fn, options));
  }

  filter(fn, options) {
    return Readable.from(opFilter(this, fn, options));
  }

  flatMap(fn, options) {
    return Readable.from(opFlatMap(this, fn, options));
  }

  drop(number, options) {
    return Readable.from(opDrop(this, number, options));
  }

  take(number, options) {
    return Readable.from(opTake(this, number, options));
  }

  reduce(reducer, initialValue, options) {
    // node's reduce tests `arguments.length > 1` inside the operator to tell
    // "no initial value" from "initial value undefined"; the arity has to be
    // read at the call, which is here.
    return opReduce(this, arguments.length > 1, reducer, initialValue, options);
  }

  forEach(fn, options) {
    return opForEach(this, fn, options);
  }

  toArray(options) {
    return opToArray(this, options);
  }

  some(fn, options) {
    return opSome(this, fn, options);
  }

  every(fn, options) {
    return opEvery(this, fn, options);
  }

  find(fn, options) {
    return opFind(this, fn, options);
  }

  // node maps a per-stream timeout onto the connection's idle timeout.
  setTimeout(ms, cb) {
    this.session.setTimeout(ms, cb);
    return this;
  }

  // RFC 9218 deprecates the priority scheme; node still accepts the call but
  // refuses a destroyed stream (internal/http2/core.js:2617). Returning true
  // without reordering anything is the honest v1 answer. The DEP0194 warning
  // is attached below the class, byte-identical to node's (typo included).
  priority() {
    if (this._destroyFlag) {
      throw errorOf('ERR_HTTP2_INVALID_STREAM', 'The stream has been destroyed');
    }
    return true;
  }

  // --- the state node exposes through its machinery ----------------------------
  // Measured member-by-member off a live node client stream (v26.12.1: a fresh
  // GET request reads readableFlowing null, isPaused false, writable false with
  // writableEnded true because the request HEADERS carried END_STREAM, both
  // high-water marks at the machinery defaults; after 'close': destroyed true,
  // closed true, readableEnded true, readableDidRead true). Every getter is
  // computed from state this file already keeps, plus the five lazily-written
  // flags (_rEof, _endEmitted, _endDelivered, _dataRead, _flowing) written at
  // the delivery/decision points above -- no per-request allocation beyond the
  // two stub state objects the session pokes.

  get destroyed() {
    return this._destroyFlag;
  }

  // node's STREAM_FLAGS_CLOSED through Http2Stream.closed (core.js), set by
  // closeStream: false until the wire life ended with a code.
  get closed() {
    return this._closed;
  }

  // node: Http2Stream.pending (core.js:2264) reads `this[kID] === undefined` --
  // the id does not exist until requestOnConnect submits the request. h2lean
  // reserves the id in request() and queues the whole request behind the
  // connecting session or a concurrency slot, so the same question is answered
  // from _opened: true until _openStream() frames the HEADERS, false afterwards,
  // and false stays through close the way node's assigned id stays assigned
  // (a queued stream destroyed before it opens reads true on both stacks).
  get pending() {
    return !this._opened;
  }

  // node: Http2Stream.sentInfoHeaders (core.js:2260) reads kInfoHeaders, which
  // only the SERVER additionalHeaders() populates (core.js:3284); the client
  // receive path for 1xx blocks writes nothing there, so a client stream reads
  // undefined for its whole life -- measured on a live node v26.12.1 client
  // after a received 103 and a 100. The getter exists so
  // `'sentInfoHeaders' in req` sees the same surface; the received blocks
  // themselves surface as the 'headers'/'continue' events and the
  // additionalHeaders field.
  get sentInfoHeaders() {
    return undefined;
  }

  // node: Http2Stream.state (core.js:2304) answers {} when destroyed or before the
  // stream has an id, else the six getStreamState fields (internal util). Measured on
  // a live node v26.12.1 client: weight 16, sumDependencyWeight 0, remoteClose 0 in
  // every phase reachable before teardown (an inbound RST destroys first), localClose
  // 1 once the request ended, and localWindowSize = the peer's initial window minus
  // consumed-but-not-yet-credited octets (16 KiB consumed reads 49151; node credits
  // at its own thresholds, so only the subtraction is pinned, not a post-credit
  // value). The subtraction reads _recvUsed, which books octets at DATA ARRIVAL,
  // not at consumption -- node consumes at delivery -- so an unread body already
  // counts here; the header list carries the divergence and its reason.
  // Divergences in the header list: node's one-turn IDLE shape (state 1, weight 0,
  // window 0) between request() and the first flush does not exist here -- the
  // HEADERS frame is built in the call; a request queued behind a connecting
  // session reads {} here like node's pending shape, because _opened is still
  // false (the id itself is reserved at request() time -- node's queued stream
  // has no id yet, the one divergence the pending getter below cannot cover).
  get state() {
    if (this._destroyFlag || this._opened !== true) {
      return {};
    }
    return {
      state: this._endQueued ? ST_HALF_CLOSED_LOCAL : ST_OPEN,
      weight: 16,
      sumDependencyWeight: 0,
      localClose: this._endQueued ? 1 : 0,
      remoteClose: 0,
      localWindowSize: this.session.localSettings.initialWindowSize - this._recvUsed
    };
  }

  // The flag that names a HEAD request is set only on the server side of node's
  // stream construction (core.js:416/3046); a client stream never carries it, and a
  // HEAD request through request() reads false (measured v26.12.1).
  get headRequest() {
    return false;
  }

  // node: `!r.destroyed && !r.errorEmitted && !r.endEmitted` -- readable-side,
  // not half-open-ness: a stream that has emitted 'end' reads false with both
  // halves alive.
  get readable() {
    return this._destroyFlag !== true && this._readableState.errorEmitted !== true &&
      this._endDelivered !== true;
  }

  // node's readableDidRead is the dataEmitted bit (readable.js:1857): true once any
  // delivery of octets happened -- through a 'data' event OR a successful read(),
  // because node's read() itself emits 'data' on every chunk it hands back.
  get readableDidRead() {
    return this._dataRead === true;
  }

  // The 'end' event has been emitted -- node's endEmitted bit flips at the
  // emission, not at the scheduling, hence the delivered flag.
  get readableEnded() {
    return this._endDelivered === true;
  }

  // node's tri-state (readable.js:1901): null until anything ever touches the
  // readable side, true while it flows, false while paused.
  get readableFlowing() {
    return this._flowing === undefined ? null : this._flowing;
  }

  // node: `readable !== false && (destroyed || errored) && !endEmitted`.
  get readableAborted() {
    return (this._destroyFlag || this._errored !== undefined) &&
      this._endDelivered !== true;
  }

  get readableEncoding() {
    return this._encoding;
  }

  get readableHighWaterMark() {
    return READABLE_HWM;
  }

  get readableObjectMode() {
    return false;
  }

  get readableLength() {
    const rbuf = this._rbuf;
    if (rbuf === null) {
      return 0;
    }
    let n = 0;
    for (let i = 0; i < rbuf.length; i++) {
      n += rbuf[i].length;
    }
    return n;
  }

  // node returns the buffer list itself; h2lean hands out a copy -- the live
  // array would let the caller splice chunks out from under the delivery queue.
  get readableBuffer() {
    return this._rbuf === null ? [] : this._rbuf.slice();
  }

  // node: `(kEnding | kEnded | kDestroyed | kErrored) === 0`.
  get writable() {
    return this._destroyFlag !== true && this._endQueued !== true &&
      this._errored === undefined;
  }

  get writableEnded() {
    return this._endQueued;
  }

  get writableObjectMode() {
    return false;
  }

  // The octets still queued behind the one chunk in flight; the in-flight chunk
  // lives in the session's `_pending` slot (write-through, header above).
  get writableLength() {
    const wq = this._wq;
    if (wq === null) {
      return 0;
    }
    let n = 0;
    for (let i = 0; i < wq.length; i++) {
      n += wq[i][0].length;
    }
    return n;
  }

  get writableBuffer() {
    if (this._wq === null) {
      return [];
    }
    const out = new Array(this._wq.length);
    for (let i = 0; i < this._wq.length; i++) {
      out[i] = this._wq[i][0];
    }
    return out;
  }

  // node: `kNeedDrain` set and neither destroyed nor ending.
  get writableNeedDrain() {
    return this._needDrain === true && this._destroyFlag !== true &&
      this._endQueued !== true;
  }

  // core.js:2215: `writeQueueSize + writableLength`. The nghttp2 queue this
  // file has no equivalent for (write-through, header above), so the second
  // term is the whole number.
  get bufferSize() {
    return this.writableLength;
  }

  get writableCorked() {
    return this._corked;
  }

  get writableHighWaterMark() {
    return WRITABLE_HWM;
  }

  get writableFinished() {
    return this._writableState.finished;
  }

  // node keeps one `errored` per half; the public getter is the READABLE one
  // (readable.js:1939). It holds the Error an 'error' is delivering, set when
  // destroy runs with an error (destroy.js checkError), not when the event fires.
  get errored() {
    return this._errored === undefined ? null : this._errored;
  }

  // The session decoded a response (or informational / trailer) block for us.
  // The field list arrives unbuilt: the null-prototype object with `:status`
  // coerced to a number and `set-cookie` as an array is what the session's
  // _toObject builds, and it is built here at the first read -- an event
  // argument when a listener exists, or the responseHeaders/trailers getter.
  // A body-only client (no 'response' subscription, no getter read) pays no
  // per-response object at all; the paired marginal is OPTIMIZATION.md item 48.
  _onHeaders(status, fields, fcount, sensitive, end, flags) {
    if (status !== undefined && status >= 100 && status < 200 && !this.responseEmitted) {
      // 1xx informational (including the 100 Continue that node surfaces as
      // 'continue'): built eagerly -- the blocks are rare and the one object
      // feeds the two events and the additionalHeaders field. The 100-Continue
      // translation node does is a 'headers' whose :status is 100.
      const headers = this.session._toObject(fields, fcount, sensitive);
      this.additionalHeaders.push(headers);
      // node's inbound emit carries the frame flags as the second argument
      // (`emit(stream, event, obj, flags, headers)`, internal/http2/core.js), which is
      // what the upstream sent-headers test asserts is a number.
      this.emit('headers', headers, flags);
      if (status === 100) {
        this.emit('continue', headers);
      }
    } else if (!this.responseEmitted) {
      this.responseEmitted = true;
      this.sentStatus = status;
      this._respFields = fields;
      this._respFcount = fcount;
      this._respSensitive = sensitive;
      // node passes the raw HEADERS frame flags as the second argument and a
      // rawHeaders array as the third (core.js: emit(stream, event, obj, flags,
      // headers)); the rawHeaders array is deliberately not built -- one flat
      // array per response is a cost no h2lean consumer has asked for.
      const event = this._pushed ? 'push' : 'response';
      if (this.listenerCount(event) > 0) {
        this.emit(event, this.responseHeaders, flags);
      }
    } else {
      // A second final-status block after the response is the trailer block.
      this._trailerFields = fields;
      this._trailerFcount = fcount;
      this._trailerSensitive = sensitive;
      if (this.listenerCount('trailers') > 0) {
        this.emit('trailers', this.trailers);
      }
    }
    if (end) {
      this._endRead();
    }
  }
}

// node wraps the whole method in util.deprecate, so the warning fires once per
// process with this exact message -- typo included, byte-identical to
// internal/http2/core.js:2620 (DEP0194).
Http2ClientStream.prototype.priority = deprecate(
  Http2ClientStream.prototype.priority,
  'http2Stream.priority is longer supported after priority signalling was deprecated in RFC 9113',
  'DEP0194');

module.exports = { Http2ClientStream, AbortError };

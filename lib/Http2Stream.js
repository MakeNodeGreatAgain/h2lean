// Http2Stream: the shared base of both hand-written stream classes.
//
// It carries the role-neutral surface -- the async-iteration helpers, pipe
// plumbing, encoding getters and the counting cork stub -- and nothing else.
// There is deliberately no constructor here: both subclasses keep their own
// field list and insertion order, so their V8 object shapes stay the ones the
// paired matrix measured (OPTIMIZATION.md items 41/42). The two places that do
// differ by role are hooks: `_createIterator()` (node's end-of-stream verdict
// differs between an inbound and a request stream) and `_abortError()` (the
// client needs an `instanceof`-able AbortError for its destroy derivation).
//
// v1 deliberately implements the parts of the contract that can be honoured
// honestly, and omits the ones that cannot:
//   * the base is `stream.Stream`, not Duplex and not a bare EventEmitter. node's Http2Stream
//     extends Duplex (internal/http2/core.js:2128), but the part of that surface real code reaches
//     for is pipe() on the readable half, and the Duplex machinery behind it -- two state objects
//     plus the nextTick read loop -- is what OPTIMIZATION.md item 41 measured as ~+1.4 us/req
//     against the EventEmitter arm. h2lean therefore carries the Duplex SURFACE as methods and
//     getters over the hand-rolled core: pipe() is not the legacy Stream.prototype.pipe but
//     node's Readable.prototype.pipe reimplemented on this base (tracked destinations,
//     unpipe(), the destroy-time EOF that ends and unpipes the dest -- test/pipe-parity.test.js),
//     and read()/push()/setEncoding() are node's readable pull surface with the same
//     member-by-member derivation (test/duplex-surface.test.js), and so is the async
//     iteration surface -- [Symbol.asyncIterator], iterator(), the operator helpers and
//     compose() -- ported member-by-member from node v26's createAsyncIterator,
//     operators.js and compose.js; web streams are refused by compose() where node
//     composes them; writev() is absent because
//     node itself throws TypeError on it here, and cork()/uncork() and the
//     writableCorked/writableHighWaterMark getters are present as a counting stub:
//     node's Writable cork buffers write()/end() and defers the DATA until corked reaches 0
//     (measured on v26.12.1: write('AAA') while corked leaves writableLength 3 and the peer
//     receives nothing until the second uncork), while h2lean writes straight through -- its
//     per-read socket batch already coalesces a synchronous burst, so only the cross-tick
//     deferral differs. KNOWN DIVERGENCE, pinned in test/cork-parity.test.js.
//   * the read side releases flow-control credit as the application takes the
//     bytes. With no reader the peer's window stays shut, so an unread body
//     costs the sender instead of our heap; data that arrives before anyone is
//     listening is buffered and replayed in order, so late listeners lose
//     nothing. pause()/resume()/isPaused() are implemented on that mechanism --
//     there is no partial credit accounting, the side either is read or it isn't.
//   * a delivered chunk stays readable for as long as the application holds it:
//     it is either a view of the buffer node read off the socket, or the private
//     buffer a frame that straddled two reads was assembled into. Neither is ever
//     recycled underneath the application, so queueing a chunk nobody has read yet
//     is safe and the receive path performs no copy.
//   * write()/end() are real and respect both the stream and connection send
//     windows, returning false when the window is exhausted. A body larger than the
//     reference threshold is queued as a view of the caller's buffer and copied
//     nowhere, so the caller must not write into it before the bytes have gone out --
//     the same promise node:http2 makes.
//   * a response the application never started is started for it: the first write()
//     sends HEADERS{:status 200} before the DATA, as node does. An end() with no body at
//     all says nothing on the wire and leaves headersSent false on both stacks; the
//     writable side finishes and the stream goes with the connection. A body of zero
//     octets still counts as a write and starts the response (tools/probe-end-empty.js).
//   * a response STARTED and then destroyed in the same turn of the loop is the other:
//     node submits the HEADERS to nghttp2 and nothing sends them before the destroy, so
//     the teardown discards them and the peer sees only RST_STREAM. respond() here frames
//     them into the session's staging buffer immediately, so _destroy() carves that
//     stream's frames out before queuing its reset -- the same purge the refuse path uses.
//     A body node had already submitted (a non-empty write with the response open) is kept.
//     The trigger is the turn, not the empty write: that write flushes in the same turn on
//     both stacks, and a destroy a setImmediate later agrees too. headersSent and rstCode
//     are the same either way. Measured by tools/probe-zero-write.js, pinned in
//     test/response-start.test.js; respond()+end('body') still keeps the END_STREAM node
//     loses, which that file pins on h2lean's side.
//   * an outbound header block over the session's maxSendHeaderBlockLength is refused the
//     way nghttp2 refuses it: 'frameError' on the stream, then a deferred close carrying
//     FRAME_SIZE_ERROR and a session close behind it -- not a throw out of the send call.
//     With no reader on the request half, node's own unread-request auto-close reaches the
//     stream first and reports rstCode 0 where h2lean reports 6: the two stacks schedule
//     the same pair in opposite orders, node's writable 'finish' before the frame pump
//     refuses the block and h2lean's half-close after it
//     (test/upstream/exceeds-server-trailer-size.test.js).
//   * respondWithFD()/respondWithFile() send a file body straight from the descriptor:
//     HEADERS are framed in the call (headersSent is true on return), then a chunked
//     read/pump walk writes the body through write()/end() with normal backpressure, the
//     same shape node's StreamPipe drives. statCheck (3-arg on the FD path, 2-arg on the
//     file path) may rewrite 'content-length' in the prepared copy and may cancel by
//     returning false; on the FD path cancelling leaves the descriptor open (the caller
//     owns it), on the file path it is closed. Non-regular files refuse seek options and
//     directories refuse outright (ERR_HTTP2_SEND_FILE / ERR_HTTP2_SEND_FILE_NOSEEK),
//     as node's doSendFileFD does. Read and async errors destroy the stream with
//     ERR_HTTP2_STREAM_ERROR(NGHTTP2_INTERNAL_ERROR) rather than throwing out of the call,
//     matching node's buildNgHeaderString/processRespondWithFD teardown: a bad field name
//     leaves headersSent true (node sets HEADERS_SENT before validating fields) and takes
//     the destroy path. An array-form headers argument passes through hdr.prepare() as-is
//     instead of node's for..in over indices (which sends field names '0', '1', ...);
//     the content-length statCheck injects is only applied to object-form headers.
//   * 'finish' and writableFinished exist on the stream: 'finish' is queued on a
//     nextTick once the writable half has ended with every octet accepted by the
//     session (no queued DATA left), before any wantTrailers/close tick, and is never
//     emitted for a stream destroyed before completion -- node's Writable semantics,
//     measured on v26.12.1 (clean respondWithFD: finish after the pump completes, close
//     with writableFinished true; abort after respondWithFD: only close, writableFinished
//     false).
'use strict';


const fs = require('node:fs');
const { inspect } = require('node:util');
const { Stream, Writable, Readable, finished } = require('node:stream');
const { StringDecoder } = require('node:string_decoder');
const frames = require('./frames');
const hdr = require('./headers');

const EMPTY = Buffer.alloc(0);

// The compat layer's cached req.socket/res.socket Proxy, one per stream. node
// reserves this slot in its Http2Stream constructor (core.js:1343,2166) so the
// first `.socket` read only fills the slot instead of adding a property and
// changing the stream's hidden class. Server streams initialise it to null.
const kCompatSocket = Symbol('compatSocket');

// node's Http2Stream sets no highWaterMark (internal/http2/core.js constructor passes only
// allowHalfOpen/decodeStrings/autoDestroy), so its writableHighWaterMark is the default
// Writable one -- 16384 on node 20, 65536 from 22 on. Read it off node itself once rather
// than hardcode a per-major constant that could drift; measured equal to a live node
// stream's writableHighWaterMark on v26.12.1.
const WRITABLE_HWM = new Writable().writableHighWaterMark;

// The same for the readable half: node's Http2Stream sets no readable highWaterMark
// either, so readableHighWaterMark is the Readable default -- 16384 on node 20, 65536
// from 22 on, measured on live server streams of all four majors and equal to
// `new Readable().readableHighWaterMark` on each.
const READABLE_HWM = new Readable().readableHighWaterMark;

// process.nextTick(fn, args) instead of an arrow closure per event: the arrow
// allocated a new function object for every request, and in the compat layer
// that showed up as GC time.
function emitNT(target, name, arg) {
  if (arg === undefined) {
    target.emit(name);
  } else {
    target.emit(name, arg);
  }
}

// One-arg emitters for the per-request deliveries: the batched tick route of
// lib/fast-tick.js carries (fn, arg) pairs, so these replace the
// `emitNT(target, 'close' | 'drain')` calls the hot paths used, without
// paying a closure per event (the reason emitNT exists, item 41).
function emitCloseNT(target) {
  target.emit('close');
}

function emitDrainNT(target) {
  target.emit('drain');
}

function emitErrorCloseNT(target, err) {
  target._errorEmitted = true;
  target._streamErrored = err;
  target.emit('error', err);
  target.emit('close');
}

// The 'error' of the write-after-end shape: emitted on a stream that closes by itself
// a moment later, so 'close' is NOT this helper's job -- but the Duplex getters read the
// same two slots, and node's errorOrDestroy fills state.errored BEFORE the event, not at
// the emit (destroy.js checkError). Same moment here: the nextTick that carries the
// event is the nextTick that ran the flag set in emitErrorCloseNT anyway.
function emitErrorOnlyNT(target, err) {
  target._errorEmitted = true;
  if (target._streamErrored === undefined) {
    target._streamErrored = err;
  }
  target.emit('error', err);
}

// 'end' with the Duplex bookkeeping: readableEnded/buffer-free readable read node's
// endEmitted bit, and the bit flips at the delivery, not at the schedule.
function emitEndNT(target) {
  if (target._eofEmitted === true) {
    return; // the 'end' of a Duplex is once-only; the drain paths can re-arm it
  }
  target._eofEmitted = true;
  target.emit('end');
}

// node's onStreamTrailers (internal/http2/core.js), the callback nghttp2 runs when the
// writable half of a stream that asked for trailers finishes. Two parts of it are easy
// to lose: `trailersReady` is set before the destroyed/closed check (so a stream that is
// already gone is still marked ready), and when nothing is listening for the event node
// does not leave the deferred END_STREAM outstanding -- it sends an empty trailer block
// itself and closes. An empty block is not a header section on the wire: it is the withheld
// END_STREAM on a zero-length DATA, see sendTrailers() below. Without that last part a
// `respond({waitForTrailers:true})` followed by `end()` with no 'wantTrailers' handler hangs
// the stream forever, which is exactly what upstream's
// test-http2-no-wanttrailers-listener.js tests.
//
// h2lean's compat layer is not a subscriber (see emit() below), so `false` from emit()
// does not by itself mean nobody answered: the compat handler calls sendTrailers() from
// inside the dispatch, and the sentTrailers check is what sees that it did.
function wantTrailersNT(stream) {
  stream._trailersReady = true;
  if (stream._destroyed || stream.closed) {
    return;
  }
  if (!stream.emit('wantTrailers') && !stream.sentTrailers) {
    stream.sendTrailers({});
  }
}

// The tick body of _scheduleFinish, a named function rather than a closure: it runs
// once per finished stream, and a per-response allocation on the compat finish path
// was measured into the regression item 44 closes.
// Not _destroyed here: a stream whose both halves close in the same turn the
// writable ends flips ST_CLOSED synchronously (_closeNow) while the close EVENTS
// are deferred -- and node's order for that shape is 'finish' before 'close',
// with writableFinished true at the close (measured). The only cancel is a
// writable that never drained: octets still parked on window credit.
function finishNT(stream) {
  stream._finishQueued = false;
  if (stream._writableFinished || stream._queued !== null) {
    return;
  }
  stream._writableFinished = true;
  stream.emit('finish');
}

// 'end' and 'close' for a stream whose two halves finished in the same turn.
// They were already going to run in the same tick drain, so folding them into
// one callback only removes one TickObject per request.
function emitEndCloseNT(target) {
  if (target._finishFuse) {
    // the finish work rides here, ahead of every state this tick flips: the separate
    // tick it replaces ran in the same drain, directly before this callback, when the
    // session reference and _closeDelivered were still what end() left them.
    target._finishFuse = false;
    finishNT(target);
  }
  target._closeDelivered = true;
  // node clears the stream's session reference in _destroy, before any of the close
  // events go out (internal/http2/core.js:2546) -- see _closeNow for why the drop waits
  // for this tick here.
  target.session = undefined;
  if (target._eofEmitted !== true) {
    target._eofEmitted = true;
    target.emit('end');
  }
  target.emit('close');
}

// The plain-close half of the same pair: 'close' for a stream whose both halves finished
// in one turn, with no 'end' owed. Marks the node-equivalent close moment -- see
// _closeDelivered above.
function emitCloseDeliveredNT(target) {
  if (target._finishFuse) {
    target._finishFuse = false;
    finishNT(target);
  }
  target._closeDelivered = true;
  target.session = undefined;
  target.emit('close');
}

// The scheduled half of the unread-request auto-close -- see _maybeAutoClose
// below for the rule and its measurement. The unread request half reports 'end'
// here, before the 'close' _destroy schedules behind it: node's trace for the
// shape does the same (test/event-order.test.js, scenario eof-body) -- the
// readable side is finished by the close, never having been read.
function autoCloseNT(stream) {
  if (stream._destroyed) {
    return;
  }
  stream._tick(emitEndNT, stream);
  stream._destroy(NO_ERROR, true);
}

// node's onFileUnpipe closes an owned descriptor without caring about the error; the
// same empty callback goes to every fs.close the file paths issue.
function noopClose() {}

// The read chunk of the file pump. node's StreamPipe sizes its reads internally; the
// boundaries are not wire-visible here (each read feeds write(), which frames DATA by
// maxFrameSize and the flow-control windows either way), so a plain 64 KiB read is used.
const FILE_CHUNK = 65536;

// node tests `fd instanceof fsPromisesInternal.FileHandle`, but node:fs/promises does
// not export the class (it lives behind --expose-internals), so a real handle is
// recognised by its constructor name and the numeric fd member: an fs.promises.open()
// instance passes, a plain { fd } object does not. A subclass or a same-named replica
// passes too, which is the same leniency node's instanceof shows to subclasses.
const isFileHandle = (v) =>
  typeof v === 'object' && v !== null && typeof v.fd === 'number' &&
  typeof v.close === 'function' && v.constructor != null &&
  v.constructor.name === 'FileHandle';

// node's ERR_INVALID_ARG_TYPE received-tail (lib/internal/errors.js), measured against
// a live v26.12.1 respondWithFD: a named function renders `function ${name}` -- with
// the trailing space an anonymous one keeps --, instances name their constructor,
// primitives their typeof with the inspected value, null/undefined stand alone.
function receivedArgType(v) {
  switch (typeof v) {
    case 'function':
      return `function ${v.name}`;
    case 'object':
      if (v === null) {
        return 'null';
      }
      return v.constructor != null
        ? `an instance of ${v.constructor.name}` : 'an object with null prototype';
    case 'undefined':
      return 'undefined';
    case 'string':
      return `type string (${inspect(v)})`;
    case 'symbol':
      return `type symbol (${String(v)})`;
    default:
      return `type ${typeof v} (${inspect(v)})`;
  }
}

// The two TypeError shapes the argument guards raise, measured on the same binary:
// 'The "fd" argument must be of type number or an instance of FileHandle. Received ...'
// and `The property 'options.offset' is invalid. Received ${inspect(v)}`.
function argTypeError(msg, v) {
  const err = new TypeError(`${msg} Received ${receivedArgType(v)}`);
  err.code = 'ERR_INVALID_ARG_TYPE';
  return err;
}

function propertyValueError(name, v) {
  const err = new TypeError(
    `The property 'options.${name}' is invalid. Received ${inspect(v)}`);
  err.code = 'ERR_INVALID_ARG_VALUE';
  return err;
}

// node's options guard (assertIsObject plus the explicit checks of respondWithFD,
// internal/http2/core.js): an undefined options is an empty one, null and primitives
// are refused, and -- measured -- an array is refused for options (unlike the headers
// argument). offset/length/statCheck keep node's `!== undefined` tests, so a null
// offset is refused exactly the way a string one is.
function fdOptions(options) {
  if (options !== undefined &&
      (options === null || typeof options !== 'object' || Array.isArray(options))) {
    throw argTypeError('The "options" argument must be of type object.', options);
  }
  const opts = options === undefined ? {} : { ...options };
  if (opts.offset !== undefined && typeof opts.offset !== 'number') {
    throw propertyValueError('offset', opts.offset);
  }
  if (opts.length !== undefined && typeof opts.length !== 'number') {
    throw propertyValueError('length', opts.length);
  }
  if (opts.statCheck !== undefined && typeof opts.statCheck !== 'function') {
    throw propertyValueError('statCheck', opts.statCheck);
  }
  return opts;
}

// node's prepareResponseHeadersObject (internal/http2/core.js): a null-prototype copy
// of the caller's object with ':status' coerced in, so a statCheck that rewrites
// 'content-length' lands on the copy -- which is also what sentHeaders reports,
// exactly where node's kSentHeaders has it. The generated date is left to hdr.prepare(),
// whose sendDate rule governs the encode path too. Status validation happens here,
// before the payload-forbidden check -- measured: ':status': 700 throws
// ERR_HTTP2_STATUS_INVALID out of the call, and ':status': '700' is coerced to 700
// first. The array form passes through untouched (hdr.prepare() handles pairs natively);
// node's for..in over an array copies the index keys into the copy and sends field
// names '0', '1', ... instead -- the junk shape the header comment documents.
function prepareResponseHeadersObject(headersParam) {
  if (headersParam !== undefined &&
      (headersParam === null || typeof headersParam !== 'object')) {
    throw argTypeError('The "headers" argument must be an instance of Array or Object.',
      headersParam);
  }
  if (Array.isArray(headersParam)) {
    return { headers: headersParam, statusCode: 0, isArray: true };
  }
  const copy = { __proto__: null };
  let statusCode;
  // node guards the copy on oldHeaders !== null && !== undefined (core.js): a missing
  // headers argument is a valid response -- respondWithFD(fd) with no fields -- and an
  // unguarded Object.keys would turn it into a session-killing TypeError
  if (headersParam !== undefined && headersParam !== null) {
    const keys = Object.keys(headersParam);
    for (let i = 0; i < keys.length; i++) {
      const key = keys[i];
      copy[key] = headersParam[key];
      if (key === ':status') {
        statusCode = copy[key];
      }
    }
    copy[hdr.KSensitiveHeaders] = headersParam[hdr.KSensitiveHeaders];
  }
  statusCode = copy[':status'] = (statusCode | 0) || 200;
  if (statusCode < 200 || statusCode > 599) {
    // node's ERR_HTTP2_STATUS_INVALID is defined off RangeError in internal/errors.js.
    const err = new RangeError(`Invalid status code: ${statusCode}`);
    err.code = 'ERR_HTTP2_STATUS_INVALID';
    throw err;
  }
  const neverIndex = copy[hdr.KSensitiveHeaders];
  if (neverIndex !== undefined && !Array.isArray(neverIndex)) {
    const err = new TypeError(
      `The property 'headers[http2.neverIndex]' is invalid. Received ${inspect(neverIndex)}`);
    err.code = 'ERR_INVALID_ARG_VALUE';
    throw err;
  }
  return { headers: copy, statusCode, isArray: false };
}

const { NO_ERROR } = frames;

// node's Http2Stream extends Duplex, whose constructor installs `readableState`
// and `writableState` as own properties; util.inspect prints them. h2lean keeps
// the hand-rolled shim (OPTIMIZATION.md items 41 and 43), so the two views are
// installed as own data properties pointing at shared, lightweight views --
// the inspect shape is there without paying for two real state objects per
// stream and without a per-stream defineProperties() call (item 74).
const READABLE_STATE_VIEW = { highWaterMark: READABLE_HWM, objectMode: false };
const WRITABLE_STATE_VIEW = { highWaterMark: WRITABLE_HWM, objectMode: false };

class Http2Stream extends Stream {
  constructor() {
    super();
    this.readableState = READABLE_STATE_VIEW;
    this.writableState = WRITABLE_STATE_VIEW;
  }

  get readableDidRead() {
    return this._dataRead === true;
  }

  get readableFlowing() {
    return this._flowing === undefined ? null : this._flowing;
  }

  get readableHighWaterMark() {
    return READABLE_HWM;
  }

  get readableObjectMode() {
    return false;
  }

  get writableObjectMode() {
    return false;
  }

  get bufferSize() {
    return this.writableLength;
  }

  cork() {
    this._corked++;
  }

  uncork() {
    if (this._corked > 0) {
      this._corked--;
    }
  }

  get writableCorked() {
    return this._corked;
  }

  get writableHighWaterMark() {
    return WRITABLE_HWM;
  }

  // The role-neutral half of setEncoding(): construct the decoder -- which is
  // node's validation of the name -- and set the two fields. The roles keep a
  // thin method each because a server stream merges the bytes already queued
  // and reports the decoder's canonical name, while a client stream decodes at
  // delivery and reports the name it was given. `reported`, when supplied, is
  // what readableEncoding must show.
  _setEncoding(enc, reported) {
    const decoder = new StringDecoder(enc);
    this._decoder = decoder;
    this._encoding = reported === undefined ? decoder.encoding : reported;
    return decoder;
  }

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

  [Symbol.asyncIterator]() {
    return this._createIterator(undefined);
  }

  iterator(options) {
    if (options !== undefined) {
      validateObjectArg(options, 'options');
    }
    return this._createIterator(options);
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

  setTimeout(ms, cb) {
    this.session.setTimeout(ms, cb);
    return this;
  }

}


function errorOf(code, msg) {
  const err = new Error(msg);
  err.code = code;
  return err;
}

// node's NghttpError (internal/http2/util.js:869-885): a native errno from the
// binding, `code` ERR_HTTP2_ERROR and a shaped toString. Its `name` is "Error"
// even though the constructor is named NghttpError; the private node-error
// symbol that shapes util.inspect is not available in userland, so the stack
// header is rewritten with the same text instead. errno values are measured
// off v26.12.1 and keyed to the nghttp2 error string, never invented.
class NghttpError extends Error {
  constructor(errno, message, customCode) {
    super(message);
    this.name = 'Error';
    this.code = customCode || 'ERR_HTTP2_ERROR';
    this.errno = errno;
    const header = `${this.name} [${this.code}]: ${message}`;
    if (typeof this.stack === 'string') {
      const tail = this.stack.slice(this.stack.indexOf('\n'));
      this.stack = header + tail;
    }
  }

  toString() {
    return `${this.name} [${this.code}]: ${this.message}`;
  }
}
function nghttpError(errno, message) {
  return new NghttpError(errno, message);
}

// node's setStreamTimeout (internal/stream_base_commons.js:245-277) validates
// `msecs` with timers' getTimerDuration before arming, and `callback` with
// validateFunction. Both session halves share it; the raw delay is written to
// the public `timeout` property BEFORE validation, so a throwing call still
// leaves that value behind (measured on v26.12.1).
const TIMEOUT_MAX = 2147483647;
function validateTimeout(msecs, callback) {
  if (typeof msecs !== 'number') {
    throw argTypeError('The "msecs" argument must be of type number.', msecs);
  }
  if (msecs < 0 || !Number.isFinite(msecs)) {
    const err = new RangeError(
      `The value of "msecs" is out of range. It must be a non-negative finite number. Received ${msecs}`);
    err.code = 'ERR_OUT_OF_RANGE';
    throw err;
  }
  if (msecs > TIMEOUT_MAX) {
    process.emitWarning(
      `${msecs} does not fit into a 32-bit signed integer.\n` +
      `Timer duration was truncated to ${TIMEOUT_MAX}.`,
      'TimeoutOverflowWarning');
    msecs = TIMEOUT_MAX;
  }
  if (callback !== undefined && typeof callback !== 'function') {
    throw argTypeError('The "callback" argument must be of type function.', callback);
  }
  return msecs;
}

// node's Http2Stream.close validates its code with validateInteger(code, 'code', 0,
// kMaxInt) and the callback with validateFunction (internal/http2/core.js:2474,
// kMaxInt = 2^32 - 1 at core.js:239). The messages are internal/validators', read
// out of it in the same session: a non-number is ERR_INVALID_ARG_TYPE, a
// non-integer or an out-of-range integer is ERR_OUT_OF_RANGE.
// The Received-tail is determineSpecificType (internal/errors.js), ported from the
// bundled source and measured through Http2Stream.close on a live v26.12.1 client:
// strings quote with '' and flip to JSON.stringify when the value itself carries a
// quote, both truncated at 28 octets to 25 plus '...'; -0/NaN/Infinity are named;
// an object reports `an instance of ${constructor.name}` only when that name is a
// non-empty string, else the inspect fallback at depth -1; `function ${name}` keeps
// the trailing space for an anonymous function; the generic tail inspects, it does
// not String().
function specType(v) {
  if (v === null) {
    return 'null';
  }
  if (v === undefined) {
    return 'undefined';
  }
  const t = typeof v;
  if (t === 'string') {
    if (v.length > 28) {
      v = `${v.slice(0, 25)}...`;
    }
    return v.indexOf("'") === -1 ? `type string ('${v}')`
      : `type string (${JSON.stringify(v)})`;
  }
  if (t === 'number') {
    if (v === 0) {
      return 1 / v === -Infinity ? 'type number (-0)' : 'type number (0)';
    }
    if (v !== v) {
      return 'type number (NaN)';
    }
    if (v === Infinity) {
      return 'type number (Infinity)';
    }
    if (v === -Infinity) {
      return 'type number (-Infinity)';
    }
    return `type number (${v})`;
  }
  if (t === 'boolean') {
    return v ? 'type boolean (true)' : 'type boolean (false)';
  }
  if (t === 'bigint') {
    return `type bigint (${v}n)`;
  }
  if (t === 'symbol') {
    return `type symbol (${String(v)})`;
  }
  if (t === 'function') {
    return `function ${v.name}`;
  }
  if (t === 'object') {
    // `constructor` may be user-controlled: node reads it once and only trusts a
    // non-empty string name (internal/errors.js).
    const name = v.constructor?.name;
    if (typeof name === 'string' && name !== '') {
      return `an instance of ${name}`;
    }
    return inspect(v, { depth: -1 });
  }
  let shown = inspect(v, { colors: false });
  if (shown.length > 28) {
    shown = `${shown.slice(0, 25)}...`;
  }
  return `type ${t} (${shown})`;
}

// node's Http2Stream.close (core.js:2474) validates its code through
// validateInteger(code, 'code', 0, kMaxInt) -- kMaxInt is 2^32-1 (core.js:239) -- and
// its callback through validateFunction; the three verdicts and their exact texts are
// measured on a live v26.12.1 client: a non-number code is ERR_INVALID_ARG_TYPE
// ("must be of type number"), a non-integer number is ERR_OUT_OF_RANGE ("It must be an
// integer"), and a code outside [0, 2^32-1] is ERR_OUT_OF_RANGE ("It must be >= 0 &&
// <= 4294967295"). The callback's own message names "callback" and follows the same
// determineSpecificType shapes (measured: string, null, number). node builds the
// validators off TypeError (ERR_INVALID_ARG_TYPE) and RangeError (ERR_OUT_OF_RANGE)
// in internal/errors.js, not off plain Error -- the class is observable on a
// caught throw (test/upstream/client-rststream-before-connect.js).
function rstValidatorErr(code, msg) {
  const err = code === 'ERR_INVALID_ARG_TYPE' ? new TypeError(msg) : new RangeError(msg);
  err.code = code;
  return err;
}
function validateRstCode(code, callback) {
  if (typeof code !== 'number') {
    throw rstValidatorErr('ERR_INVALID_ARG_TYPE',
      `The "code" argument must be of type number. Received ${specType(code)}`);
  }
  if (!Number.isInteger(code)) {
    throw rstValidatorErr('ERR_OUT_OF_RANGE',
      `The value of "code" is out of range. It must be an integer. Received ${code}`);
  }
  if (code < 0 || code > 4294967295) {
    throw rstValidatorErr('ERR_OUT_OF_RANGE',
      `The value of "code" is out of range. It must be >= 0 && <= 4294967295. Received ${code}`);
  }
  if (callback !== undefined && typeof callback !== 'function') {
    throw rstValidatorErr('ERR_INVALID_ARG_TYPE',
      `The "callback" argument must be of type function. Received ${specType(callback)}`);
  }
}

// --- the async-iteration machinery ----------------------------------------------
// Everything below reproduces node's internal/streams/readable.js:1552-1805
// (streamToAsyncIterator/createAsyncIterator) and internal/streams/operators,
// read from the binary in the same session as the measurements cited at the
// methods. Two simplifications are honest, not inventions: (a) the iterator
// never meets a thenable chunk -- push() validates its argument, so the queue
// holds only Buffer/string/null and node's `chunk?.then` unwrapping and the
// two-error AggregateError race it guards cannot occur (measured: an errored
// iteration rejects with the bare error); (b) the FixedQueue node parks
// queued requests in is an array here -- queue depth is a behaviour of the
// consumer, not of the protocol.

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

// node's internal AbortError as the stream machinery constructs it (measured
// on a live node break: name 'AbortError', code 'ABORT_ERR'). core.js:2516
// maps it onto RST CANCEL(8) inside _destroy.
function abortError(cause) {
  const err = new Error('The operation was aborted',
    cause === undefined ? undefined : { cause });
  err.name = 'AbortError';
  err.code = 'ABORT_ERR';
  return err;
}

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
// the same pump -- is reproduced member by member; the wake is h2lean's
// 'readable' event (node's emitReadable, same coalescing) and the end verdict
// comes from the error/end/close trio standing in for
// eos(stream, { writable: false }).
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
    // node's eos settles immediately (on the next tick) when the stream has
    // ALREADY reached its verdict at start(): a second iterator over an ended
    // stream gets `{done:true}` (measured on live node: every() after some()
    // on the same stream answers true without hanging), and over a destroyed
    // one gets the premature-close error.
    if (stream.readableEnded === true) {
      stream._tick(() => settle(null));
    } else if (stream.destroyed === true) {
      stream._tick(() => settle(errorOf('ERR_STREAM_PREMATURE_CLOSE', 'Premature close')));
    }
  }

  function finalize() {
    completed = true;
    // node's finalize (readable.js:1609) reads autoDestroy off the state
    // object; Http2Stream fixes it false (core.js:2132), so the second
    // clause reduces to `error === undefined`: only a still-active
    // return()/break destroys -- node's destroyer(stream, null) on a
    // not-finished stream is destroy(new AbortError()), which core.js:2516
    // turns into RST CANCEL. h2lean's public destroy() derives
    // INTERNAL_ERROR from any Error object (its own documented rule, task
    // 17), so the iterator calls the engine with node's derived pair
    // directly. Measured: break -- destroyed true, rstCode 8, aborted,
    // error:ABORT_ERR, close; natural end -- destroyed stays false.
    if ((error || options?.destroyOnReturn !== false) && error === undefined) {
      if (!stream.destroyed) {
        stream._destroy(frames.CANCEL, true, abortError());
      }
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
// produces land exactly where node puts them.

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
            throw stream._abortError();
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
            throw stream._abortError();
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
      throw stream._abortError();
    }
    let numberLeft = limit;
    for await (const val of stream) {
      if (options?.signal?.aborted) {
        throw stream._abortError();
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
      throw stream._abortError();
    }
    let numberLeft = limit;
    for await (const val of stream) {
      if (options?.signal?.aborted) {
        throw stream._abortError();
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
    const err = abortError(options.signal.reason);
    stream.once('error', () => {}); // the error is already propagated
    // node awaits its internal eos, which RESOLVES on the errored teardown;
    // the callback form wrapped here is that promise, since the public
    // callback-less `finished` refuses instead.
    await new Promise((resolve) => {
      // h2lean's destroy() returns nothing, unlike node's, so the stream is
      // handed to eos on its own line.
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
        throw abortError();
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
      throw abortError(options.signal.reason);
    }
    result.push(val);
  }
  return result;
}

// The error a stream reports when an RST_STREAM ends it, on either side. node's rule is
// one line (internal/http2/core.js:2543): `if (err == null && code !== NGHTTP2_NO_ERROR &&
// code !== NGHTTP2_CANCEL) err = new ERR_HTTP2_STREAM_ERROR(nameForErrorCode[code] || code)`.
// So a graceful reset (0) and a client abort (8) are NOT errors -- measured on a live node
// client and a live node server, both report only 'aborted'/'close' for those two codes --
// and every other code names itself in the message. h2lean used to answer every code with
// 'HTTP/2 stream error' on the client and with no error at all on the server.
function streamErrorOf(code) {
  if (code === frames.NO_ERROR || code === frames.CANCEL) {
    return null;
  }
  return errorOf('ERR_HTTP2_STREAM_ERROR',
    `Stream closed with error code ${frames.ERROR_NAMES[code] || code}`);
}


module.exports = { Http2Stream, fs, frames, hdr, EMPTY, kCompatSocket, WRITABLE_HWM, READABLE_HWM, emitNT, emitCloseNT, emitDrainNT, emitErrorCloseNT, emitErrorOnlyNT, emitEndNT, wantTrailersNT, finishNT, emitEndCloseNT, emitCloseDeliveredNT, autoCloseNT, noopClose, FILE_CHUNK, isFileHandle, receivedArgType, argTypeError, propertyValueError, fdOptions, prepareResponseHeadersObject, errorOf, NghttpError, nghttpError, validateTimeout, specType, validateRstCode, kEmpty, kEof, ASYNC_ITERATOR_PROTO, noop, abortError, validateObjectArg, validateFunctionArg, validateSignalArg, validateOperatorOptions, toIntegerOrInfinity, createStreamIterator, opMap, opFilter, opFlatMap, opDrop, opTake, streamErrorOf };

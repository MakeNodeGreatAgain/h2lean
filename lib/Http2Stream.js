// Http2Stream: the shared base of both hand-written stream classes. Role-neutral surface:
// async-iteration helpers, pipe plumbing, encoding getters, counting cork stub. No
// constructor here: both subclasses keep their own field list and insertion order so their
// V8 shapes stay the ones the paired matrix measured (#41/#42 in OPTIMIZATION.md). Role
// differences are hooks: `_createIterator()` (node's end-of-stream verdict differs for
// inbound vs request streams) and `_abortError()` (client needs an instanceof-able
// AbortError for its destroy derivation).
//
// Implements the contract parts that can be honoured; omits the rest:
//   * base is the native Readable, with lib/Readable.js riding Http2Stream.prototype as a
//     techniques mixin; node's Http2Stream extends Duplex (internal/http2/core.js:2128). The
//     read side stays hand-rolled in stage A, so Duplex surface is still methods/getters over
//     the hand-rolled core: #41 in OPTIMIZATION.md. pipe() is node's
//     Readable.prototype.pipe reimplemented, not Stream.prototype.pipe (tracked
//     destinations, unpipe(), destroy-time EOF ends and unpipes the dest --
//     test/pipe-parity.test.js); read()/push()/setEncoding() mirror node's pull surface
//     member-by-member (test/duplex-surface.test.js); [Symbol.asyncIterator], iterator(),
//     operator helpers and compose() ported from node v26's createAsyncIterator,
//     operators.js, compose.js; web streams refused by compose() where node composes them;
//     writev() absent -- node throws TypeError here. cork()/uncork(), writableCorked and
//     writableHighWaterMark: counting stub. node's Writable cork buffers write()/end() and
//     defers DATA until corked reaches 0 (v26.12.1: corked write('AAA') leaves
//     writableLength 3, no peer bytes until the second uncork); h2lean writes straight
//     through, its per-read socket batch coalescing a synchronous burst -- only cross-tick
//     deferral differs. KNOWN DIVERGENCE, test/cork-parity.test.js.
//   * read side releases flow-control credit as the application takes the bytes. No reader:
//     the peer's window stays shut, so an unread body costs the sender, not our heap; data
//     before any listener is buffered and replayed in order, late listeners lose nothing.
//     pause()/resume()/isPaused() ride that mechanism; no partial credit accounting -- the
//     side either is read or it isn't.
//   * a delivered chunk stays readable while the application holds it: a view of the
//     socket-read buffer or the private buffer for a frame that straddled two reads.
//     Neither is ever recycled underneath the application; queuing an unread chunk is safe,
//     receive path no copy.
//   * write()/end() respect both send windows, returning false when a window is exhausted.
//     A body above the reference threshold is queued as a view of the caller's buffer and
//     copied nowhere, so the caller must not write into it before the bytes have gone out
//     -- the same promise node:http2 makes.
//   * unstarted response starts on the first write(): HEADERS{:status 200} before DATA.
//     end() with no body says nothing on the wire, leaves headersSent false on both stacks;
//     writable finishes and the stream goes with the connection. Zero octets still count as
//     a write and start the response (tools/probe-end-empty.js).
//   * started then destroyed in the same turn: node submits HEADERS to nghttp2, nothing
//     sends them before destroy, teardown discards, peer sees only RST_STREAM. respond()
//     frames into the staging buffer immediately; _destroy() carves that stream's frames
//     out before its reset (the refuse path's purge). A body node already submitted
//     (non-empty write with the response open) is kept. Trigger is the turn, not the empty
//     write: that write flushes same turn on both stacks, a destroy a setImmediate later
//     agrees, headersSent and rstCode agree. tools/probe-zero-write.js,
//     test/response-start.test.js; respond()+end('body') keeps the END_STREAM node loses,
//     pinned there.
//   * outbound block over maxSendHeaderBlockLength refused like nghttp2: 'frameError' on
//     the stream, deferred close carrying FRAME_SIZE_ERROR, session close behind it -- not
//     a throw out of the send call. With no reader on the request half, node's
//     unread-request auto-close reaches the stream first (rstCode 0 vs h2lean 6): same
//     pair, opposite orders -- node's writable 'finish' before the frame pump refuses,
//     h2lean's half-close after it (test/upstream/exceeds-server-trailer-size.test.js).
//   * respondWithFD()/respondWithFile(): file body straight from the descriptor. HEADERS
//     framed in the call (headersSent true on return), then chunked read/pump through
//     write()/end() with normal backpressure, node's StreamPipe shape. statCheck (3-arg FD,
//     2-arg file) may rewrite 'content-length' in the prepared copy and may cancel by
//     false; FD cancel leaves descriptor open (caller owns it), file path closes it.
//     Non-regular files refuse seek options, directories refuse outright
//     (ERR_HTTP2_SEND_FILE / ERR_HTTP2_SEND_FILE_NOSEEK), as node's doSendFileFD.
//     Read/async errors destroy with ERR_HTTP2_STREAM_ERROR(NGHTTP2_INTERNAL_ERROR), not
//     throw out of the call, matching node's buildNgHeaderString/processRespondWithFD
//     teardown: a bad field name leaves headersSent true (node sets HEADERS_SENT before
//     validating) and takes the destroy path. Array-form headers pass through hdr.prepare()
//     as-is, not node's for..in over indices (field names '0', '1', ...); the
//     content-length statCheck injects only object-form.
//   * 'finish' and writableFinished: 'finish' on a nextTick once the writable half ended
//     with every octet accepted (no queued DATA), before any wantTrailers/close tick, never
//     for a stream destroyed before completion -- node's Writable semantics (v26.12.1:
//     clean respondWithFD -- finish after the pump, close with writableFinished true; abort
//     after respondWithFD -- only close, writableFinished false).

'use strict';

const fs = require('node:fs');
const { inspect } = require('node:util');
const { Writable, Readable, Duplex, finished, addAbortSignal, destroy: destroyStream } = require('node:stream');
const { StringDecoder } = require('node:string_decoder');
const { techniques } = require('./Readable');
const frames = require('./frames');
const hdr = require('./headers');

const EMPTY = Buffer.alloc(0);

// node's Writable.writeOrBuffer converts a chunk before queueing it: a string via
// Buffer.from(chunk, encoding), and any ArrayBufferView via
// Stream._uint8ArrayToBuffer -> new FastBuffer(chunk.buffer, chunk.byteOffset,
// chunk.byteLength) (internal/streams/writable.js, lib/stream.js, measured v26.15.0).
// Re-base on the view's own octets: Buffer.from(view) would copy a Uint16Array's
// element values, and a DataView has no .length/.subarray/.copy for the DATA path.
// Both write()/end() entry points use this so copyInto always receives a Buffer.
function writableChunk(chunk, encoding) {
  if (typeof chunk === 'string') {
    return Buffer.from(chunk, encoding);
  }
  if (Buffer.isBuffer(chunk) || !ArrayBuffer.isView(chunk)) {
    return chunk;
  }
  return Buffer.from(chunk.buffer, chunk.byteOffset, chunk.byteLength);
}

// The compat layer's cached req.socket/res.socket Proxy, one per stream. node reserves this slot in
// its Http2Stream constructor (core.js:1343,2166) so the first `.socket` read only fills the slot
// instead of adding a property and changing the stream's hidden class. Server streams initialise it
// to null.
const kCompatSocket = Symbol('compatSocket');

// node's Http2Stream sets no highWaterMark (internal/http2/core.js constructor passes only
// allowHalfOpen/decodeStrings/autoDestroy), so its writableHighWaterMark is the default Writable
// one -- 16384 on node 20, 65536 from 22 on. Read it off node itself once rather than hardcode a
// per-major constant that could drift; measured equal to a live node stream's writableHighWaterMark
// on v26.12.1.
const WRITABLE_HWM = new Writable().writableHighWaterMark;

// The same for the readable half: node's Http2Stream sets no readable highWaterMark either, so
// readableHighWaterMark is the Readable default -- 16384 on node 20, 65536 from 22 on, measured on
// live server streams of all four majors and equal to `new Readable().readableHighWaterMark` on
// each.
const READABLE_HWM = new Readable().readableHighWaterMark;

// process.nextTick(fn, args), not an arrow closure per event: one function object per request
// showed up as compat GC time.
function emitNT(target, name, arg) {
  if (arg === undefined) {
    target.emit(name);
  } else {
    target.emit(name, arg);
  }
}

// One-arg emitters for per-request deliveries: lib/fast-tick.js carries (fn, arg) pairs, replacing
// emitNT(target, 'close' | 'drain') without a closure per event -- the same reason emitNT exists.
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

// The 'error' of write-after-end: emitted on a stream that closes itself later, so 'close' is NOT
// this helper's job -- but Duplex getters read the same slots, and node's errorOrDestroy fills
// state.errored BEFORE the event, not at the emit (destroy.js checkError). The nextTick carrying
// the event is the one that ran the flag set in emitErrorCloseNT anyway.
function emitErrorOnlyNT(target, err) {
  target._errorEmitted = true;
  if (target._streamErrored === undefined) {
    target._streamErrored = err;
  }
  target.emit('error', err);
}

// node's onStreamTrailers (internal/http2/core.js), run when the writable half of a stream that
// asked for trailers finishes. `trailersReady` is set before the destroyed/closed check, and with
// no listener node does not leave the deferred END_STREAM outstanding -- it sends an empty trailer
// block itself and closes. An empty block is the withheld END_STREAM on a zero-length DATA (see
// sendTrailers()): without it, respond({waitForTrailers:true}) then end() with no 'wantTrailers'
// handler hangs the stream (test-http2-no-wanttrailers-listener.js). h2lean's compat layer is not a
// subscriber (see emit()): `false` from emit() does not by itself mean nobody answered -- the
// compat handler calls sendTrailers() inside the dispatch, and the sentTrailers check sees it.
function wantTrailersNT(stream) {
  stream._trailersReady = true;
  if (stream._destroyed || stream.closed) {
    return;
  }
  if (!stream.emit('wantTrailers') && !stream.sentTrailers) {
    stream.sendTrailers({});
  }
}

// Named tick body of _scheduleFinish, not a closure: one function per finished stream; a
// per-response allocation on the compat finish path was the regression #44 in OPTIMIZATION.md. Not
// _destroyed here: a stream whose both halves close the turn the writable ends flips ST_CLOSED
// synchronously (_closeNow) while the close EVENTS are deferred -- node's order there is 'finish'
// then 'close', writableFinished true at the close (measured). Only cancel: a writable never
// drained, octets still parked on window credit.
function finishNT(stream) {
  stream._finishQueued = false;
  if (stream._writableFinished || stream._queued !== null) {
    return;
  }
  stream._writableFinished = true;
  stream.emit('finish');
}

// A session fatal that hit a stream whose both halves already closed stores its error in
// _fatalError (_fatalDataAfterEos): node reports that error from the session destroy, between
// the readable EOF and the close that destroy delivers (measured node v26.15.0: end, error,
// close). The server's emitCloseDeliveredNT calls this at that exact spot; the server session's
// _fatalDataAfterEos
// schedules it alone as the fallback carrier when its close delivery cannot report the error
// (a plain close). Only the fatal sets the slot; every ordinary close reads it as null.
function emitLateFatalNT(target) {
  const lateError = target._fatalError;
  if (lateError !== null && lateError !== undefined) {
    target._fatalError = null;
    target._errorEmitted = true;
    target._streamErrored = lateError;
    target.emit('error', lateError);
  }
}

// Plain-close half of the pair: 'close' for both halves in one turn, no 'end' owed. Marks the
// node-equivalent close moment -- see _closeDelivered above.
function emitCloseDeliveredNT(target) {
  // Ends the same-turn window of server sendTrailers() (internal/http2/core.js:2500-2524);
  // a call from this tick on sees the destroyed guard instead of ALREADY_SENT.
  target._trailersSentInTurn = false;
  if (target._finishFuse) {
    target._finishFuse = false;
    finishNT(target);
  }
  target._closeDelivered = true;
  target.session = undefined;
  // The readable EOF precedes 'close' on node's both-halves teardown. Native endReadableNT
  // may still be pending behind a reader that drained the buffer on a later tick; deliver
  // 'end' here if it has not fired, so the order is end then close.
  if (!target._readableState.endEmitted) {
    target._readableState.endEmitted = true;
    target.emit('end');
  }
  // A session fatal that reached a stream after both halves closed parks its error here;
  // report it between the readable EOF and 'close'.
  emitLateFatalNT(target);
  target.emit('close');
}

// node's onFileUnpipe closes an owned descriptor without caring about the error; the same empty
// callback goes to every fs.close the file paths issue.
function noopClose() {}

// Read chunk of the file pump. node's StreamPipe sizes its reads internally; the boundaries are not
// wire-visible (each read feeds write(), which frames DATA by maxFrameSize and the windows either
// way), so a plain 64 KiB read is used.
const FILE_CHUNK = 65536;

// node tests `fd instanceof fsPromisesInternal.FileHandle`, but node:fs/promises does not export
// the class (it lives behind --expose-internals), so a real handle is recognised by constructor
// name and numeric fd member: an fs.promises.open() instance passes, a plain { fd } object does
// not. A subclass or same-named replica passes too, the same leniency node's instanceof shows to
// subclasses.
const isFileHandle = (v) =>
  typeof v === 'object' && v !== null && typeof v.fd === 'number' &&
  typeof v.close === 'function' && v.constructor != null &&
  v.constructor.name === 'FileHandle';

// node's ERR_INVALID_ARG_TYPE received-tail (lib/internal/errors.js), measured against a live
// v26.12.1 respondWithFD: a named function renders `function ${name}` (with the trailing space an
// anonymous one keeps), instances name their constructor, primitives their typeof with the
// inspected value, null/undefined stand alone.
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

// The two TypeError shapes the argument guards raise, same binary: 'The "fd" argument must be of
// type number or an instance of FileHandle. Received ...' and `The property 'options.offset' is
// invalid. Received ${inspect(v)}`.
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

// node's options guard (assertIsObject plus explicit checks, internal/http2/core.js): undefined
// options is empty, null/primitives refused, and -- measured -- an array refused for options
// (unlike headers). offset/length/statCheck keep node's `!== undefined` tests, so a null offset is
// refused exactly as a string one is.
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

// node's prepareResponseHeadersObject (internal/http2/core.js): null-prototype copy of the caller's
// object with ':status' coerced in, so a statCheck rewriting 'content-length' lands on the copy,
// also what sentHeaders reports (node's kSentHeaders). Generated date left to hdr.prepare(). Status
// validation here, before the payload-forbidden check (':status': 700 throws
// ERR_HTTP2_STATUS_INVALID; ':status': '700' coerced first). Array form passes through untouched
// (hdr.prepare() handles pairs); node's for..in over an array copies index keys and sends field
// names '0', '1', ... -- the junk shape the header comment documents.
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
  // node guards the copy on oldHeaders !== null && !== undefined (core.js): a missing headers
  // argument is a valid response -- respondWithFD(fd) with no fields -- and an unguarded
  // Object.keys would turn it into a session-killing TypeError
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

// node's Http2Stream extends Duplex, whose constructor installs `readableState` and `writableState`
// as own properties that util.inspect prints. The readable half is now the native Readable's own
// `_readableState` (the #74 shim is retired); the writable half stays hand-rolled, so its public
// `writableState` is a lightweight view: inspect shape without a real Writable or a per-stream
// defineProperties() call (#41, #43 in OPTIMIZATION.md).
const WRITABLE_STATE_VIEW = { highWaterMark: WRITABLE_HWM, objectMode: false };

// super() options for the readable half: autoDestroy and emitClose off so h2lean's manual
// 'end'/'close' chain stays the owner (lib/Readable.js header). allowHalfOpen is not a
// Readable option; each role sets the observable own property itself.
const READABLE_SUPER_OPTIONS = { autoDestroy: false, emitClose: false };

class Http2Stream extends Readable {
  constructor() {
    // autoDestroy/emitClose off: h2lean owns the 'end'/'close' chain (lib/Readable.js header).
    // A module-level object, not an inline literal: no per-construction allocation.
    super(READABLE_SUPER_OPTIONS);
    // node's Http2Stream inspect prints `readableState:` (a custom inspect over its Duplex
    // state). Expose the real native state under that name so the inspect shape matches; it is
    // the same object as _readableState, not a second view.
    this.readableState = this._readableState;
    this.writableState = WRITABLE_STATE_VIEW;
    // A session fatal that reached a stream after both halves closed parks its error here;
    // the server's emitCloseDeliveredNT reports it between 'end' and 'close', node's order,
    // and the server session's emitLateFatalNT is the fallback carrier. Initialized on the
    // shared base so every stream keeps one object shape regardless of role.
    this._fatalError = null;
    // The delivery gate's conservative bit (lib/Readable.js). Reserved here, in the shared
    // base constructor, so every stream keeps one hidden class regardless of role.
    this._gateBlocked = false;
  }

  // END_STREAM seen on the wire. The client overrides it to check a response's
  // content-length promise before the readable half ends; the server's own check lives in
  // its _endRead(), which this default reaches unchanged.
  _wireEnd() {
    this._endRead();
  }

  // readableDidRead / readableFlowing / readableHighWaterMark / readableObjectMode are the
  // native Readable's own getters now: the gate sets the dataEmitted bit, native state owns
  // flowing and the high-water mark, and both roles share the same shape as node's streams.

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

  // Role-neutral half of setEncoding(): construct the decoder (node's name validation) and set two
  // fields. Roles keep a thin method each: a server stream merges bytes already queued and reports
  // the decoder's canonical name, a client decodes at delivery and reports the name it was given.
  // `reported`, when supplied, is what readableEncoding must show.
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

  // readableEncoding / readableLength are the native Readable's own getters now. readableBuffer
  // is not a node surface, but h2lean exposes a copy of the native buffer list for its probes.
  get readableBuffer() {
    const st = this._readableState;
    const buf = st.buffer;
    const out = [];
    for (let i = st.bufferIndex; i < buf.length; i++) {
      out.push(buf[i]);
    }
    if (st.fastChunk != null) {
      out.unshift(st.fastChunk);
    }
    return out;
  }

  pipe(dest, options) {
    const src = this;
    if (src._pipes === null) {
      src._pipes = [];
    }
    src._pipes.push(dest);

    const doEnd = (!options || options.end !== false) &&
                  dest !== process.stdout && dest !== process.stderr;
    const endFn = doEnd ? onend : unpipe;
    if (src.readableEnded === true) {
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
      // a dest that errored or closed while the source waited on its drain must not leave the flow
      // parked for a writer that is gone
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

    // If the dest has an error, then stop piping into it. However, don't suppress the throwing
    // behavior for this (node's comment, verbatim rule).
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
    } else if (src.readableFlowing !== true) {
      src.resume();
    }
    return dest;
  }

  compose(stream, options) {
    if (options != null) {
      validateObjectArg(options, 'options');
    }
    validateSignalArg(options);
    const tail = typeof stream === 'function' ? Duplex.from(stream) : stream;
    if (tail === null || typeof tail !== 'object' ||
        typeof tail.pipe !== 'function' || typeof tail.write !== 'function') {
      // node's internal compose SKIPS non-streams in its own loop (node's "add checks for non
      // streams" branch); the refusal comes from pipeline's `body` validation -- measured code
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

    // node's pipeline([head, tail], onfinished): the chain is this pipe, and any chain error
    // reaches onfinished the way the pipeline callback takes it (dest-side teardown is already
    // node's behaviour).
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
        err = src._abortError();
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
    // node's reduce tests `arguments.length > 1` inside the operator to tell "no initial value"
    // from "initial value undefined"; the arity has to be read at the call, which is here.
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

// The readable-side techniques (lib/Readable.js) ride Http2Stream.prototype as mixin
// methods: one module-load copy, no per-stream cost, no intermediate class in the
// prototype chain.
Object.assign(Http2Stream.prototype, techniques);

function errorOf(code, msg) {
  const err = new Error(msg);
  err.code = code;
  return err;
}

// node's NghttpError (internal/http2/util.js:869-885): native errno from the binding, `code`
// ERR_HTTP2_ERROR, shaped toString. `name` is "Error" though the constructor is named NghttpError;
// node's private inspect symbol is unavailable in userland, so the stack header is rewritten with
// the same text. errno values measured off v26.12.1 and keyed to the nghttp2 error string, never
// invented.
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

// node's setStreamTimeout (internal/stream_base_commons.js:245-277) validates `msecs` with timers'
// getTimerDuration before arming and `callback` with validateFunction. Both session halves share
// it; raw delay written to public `timeout` BEFORE validation, so a throwing call leaves it behind
// (v26.12.1).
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

// node's Http2Stream.close validates code with validateInteger(code, 'code', 0, kMaxInt) and
// callback with validateFunction (internal/http2/core.js:2474, kMaxInt = 2^32-1 at core.js:239).
// Messages are internal/validators': non-number ERR_INVALID_ARG_TYPE, non-integer or out-of-range
// ERR_OUT_OF_RANGE. Received-tail is determineSpecificType (internal/errors.js), ported from the
// bundled source and measured through close on a live v26.12.1 client: strings quote with '' and
// flip to JSON.stringify when the value itself carries a quote, both truncated at 28 octets to 25
// plus '...'; -0/NaN/Infinity named; an object reports `an instance of ${constructor.name}` only
// for a non-empty string name, else inspect at depth -1; `function ${name}` keeps the trailing
// space for anonymous; generic tail inspects, it does not String().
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
    // `constructor` may be user-controlled: node reads it once and only trusts a non-empty string
    // name (internal/errors.js).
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

// node's Http2Stream.close (core.js:2474) validation, second site: validateInteger(code, 'code',
// 0, kMaxInt), kMaxInt = 2^32-1 (core.js:239), validateFunction for callback. Live v26.12.1:
// non-number ERR_INVALID_ARG_TYPE ("must be of type number"), non-integer ERR_OUT_OF_RANGE
// ("It must be an integer"), out of [0, 2^32-1] ERR_OUT_OF_RANGE ("It must be >= 0 &&
// <= 4294967295"). ERR_* off TypeError/RangeError in internal/errors.js, not plain Error --
// observable on a caught throw (test/upstream/client-rststream-before-connect.js).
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

// --- async-iteration machinery ------------------------------------------------------ Reproduces
// node's internal/streams/readable.js:1552-1805 (streamToAsyncIterator/ createAsyncIterator) and
// internal/streams/operators, read from the binary in the same session as the measurements. Two
// simplifications, not inventions: (a) no thenable chunk -- push() validates, so the queue holds
// only Buffer/string/null and node's `chunk?.then` unwrapping and the two-error AggregateError race
// cannot occur; (b) node's FixedQueue is an array here -- queue depth is a consumer behaviour, not
// a protocol one.

const kEmpty = Symbol('kEmpty');
const kEof = Symbol('kEof');
// %AsyncIteratorPrototype% in V8: the function's .prototype is an INSTANCE of the shared
// async-generator prototype, so the intrinsic with [Symbol.asyncIterator]/[Symbol.asyncDispose] and
// no own methods sits TWO levels up. Identity verified against a live node v26 iterator; one
// getPrototypeOf lands on the generator prototype. Not every major has this shape: 22 and 24 return
// a real async-generator instance whose proto has no own keys. The intrinsic is the stable anchor;
// [Symbol.asyncIterator] resolving through the chain and self-identity verified per major, exact
// proto identity unportable.
const ASYNC_ITERATOR_PROTO =
  Object.getPrototypeOf(Object.getPrototypeOf(async function* () {}.prototype));

function noop() {}

// node's internal AbortError as the stream machinery builds it (live node break: name 'AbortError',
// code 'ABORT_ERR'); core.js:2516 maps it onto RST CANCEL(8) inside _destroy.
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

// node's pair in every operator: validateObject(options) then validateAbortSignal(options.signal).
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

// node's toIntegerOrInfinity (operators:298): Number coercion per the iterator-helpers proposal,
// then the range refusal.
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

// node's createAsyncIterator (readable.js:1576): next fast path, queue behind an inFlight request,
// return/throw draining through the same pump, reproduced member by member. Wake is h2lean's
// 'readable' event (node's emitReadable, same coalescing); end verdict from the error/end/close
// trio standing in for eos(stream, { writable: false }).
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
    // node's eos(stream, { writable: false }, cb), adapted: verdict handlers record the FIRST
    // verdict and wake the pump (node's once-wrapped callback suppresses the rest -- 'end' then
    // destroy(err) is swallowed on node, measured off a live client). LISTENERS stay attached until
    // finalize's detach branch: node's eos keeps 'error' attached through teardown, so destroy
    // racing a natural end is not an unhandled 'error'. Close with neither end nor error is node's
    // ERR_STREAM_PREMATURE_CLOSE ('Premature close', read out of internal/errors with
    // --expose-internals).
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
    // node's eos settles immediately (next tick) when the stream ALREADY reached its verdict at
    // start(): a second iterator over an ended stream gets `{done:true}` (live node: every() after
    // some() on the same stream answers true without hanging), a destroyed one gets
    // premature-close.
    if (stream.readableEnded === true) {
      stream._tick(() => settle(null));
    } else if (stream.destroyed === true) {
      stream._tick(() => settle(errorOf('ERR_STREAM_PREMATURE_CLOSE', 'Premature close')));
    }
  }

  function finalize() {
    completed = true;
    // node's finalize (readable.js:1609) reads autoDestroy off state; Http2Stream fixes it false
    // (core.js:2132), so the second clause reduces to `error === undefined`: only a still-active
    // return()/break destroys -- node's destroyer(stream, null) on a not-finished stream is
    // destroy(new AbortError()), which core.js:2516 turns into RST CANCEL. h2lean's public
    // destroy() derives INTERNAL_ERROR from any Error (its own documented rule, task 17), so it calls
    // engine with node's derived pair directly. Measured: break -- destroyed true, rstCode 8,
    // aborted, error:ABORT_ERR, close; natural end -- destroyed stays false.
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
    // node's guard: requests settled synchronously call back into drain(), and one loop runs
    // instead of one recursion per request.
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
      // nothing buffered yet: wait for the next 'readable' or end verdict and retry, node's
      // wakeup-promise tail.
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
  // node's streamToAsyncIterator hangs the source on the iterator object (readable.js:1563-1565);
  // measured raw.stream === rd on a live node.
  iter.stream = stream;
  return iter;
}

// node's operators (internal/streams/operators): plain/async functions mirroring each original's
// argument shape, so synchronous validation (measured: map('nope') throws ERR_INVALID_ARG_TYPE out
// of the call) and promise rejection land where node puts them.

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
  // node builds its always-present signal with AbortSignal.any([...]) -- any([]) is a fresh
  // never-aborted signal, which a never-aborted controller's signal is byte-equivalent to for
  // everything the operator reads off it.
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
  // node drains the mapped generator with an empty for-await body. The same descent is spelled out
  // here -- an fn error propagates out of the mapped generator's own body, so its cleanup runs at
  // the throw point and no abrupt-close return() call from this loop would add anything.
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
      // Don't get another item from iterator in case we reached the end -- node's comment; the
      // return() this early exit triggers on the source iterator is what destroys a stream taken
      // short of its EOF.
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
    // node awaits its internal eos, which RESOLVES on the errored teardown; the callback form
    // wrapped here is that promise, since the public callback-less `finished` refuses instead.
    await new Promise((resolve) => {
      // h2lean's destroy() returns nothing, unlike node's, so the stream is handed to eos on its
      // own line.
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

// Error a stream reports when RST_STREAM ends it, either side. node's rule
// (internal/http2/core.js:2543): `if (err == null && code !== NGHTTP2_NO_ERROR && code !==
// NGHTTP2_CANCEL) err = new ERR_HTTP2_STREAM_ERROR(nameForErrorCode[code] || code)`. Graceful reset
// (0) and client abort (8) are NOT errors -- live node client and server report only
// 'aborted'/'close' for those codes -- every other code names itself in the message.
function streamErrorOf(code) {
  if (code === frames.NO_ERROR || code === frames.CANCEL) {
    return null;
  }
  return errorOf('ERR_HTTP2_STREAM_ERROR',
    `Stream closed with error code ${frames.ERROR_NAMES[code] || code}`);
}


module.exports = { Http2Stream, fs, frames, hdr, EMPTY, kCompatSocket, WRITABLE_HWM, READABLE_HWM, writableChunk, emitNT, emitCloseNT, emitDrainNT, emitErrorCloseNT, emitErrorOnlyNT, wantTrailersNT, finishNT, emitCloseDeliveredNT, emitLateFatalNT, noopClose, FILE_CHUNK, isFileHandle, receivedArgType, argTypeError, propertyValueError, fdOptions, prepareResponseHeadersObject, errorOf, NghttpError, nghttpError, validateTimeout, specType, validateRstCode, kEmpty, kEof, ASYNC_ITERATOR_PROTO, noop, abortError, validateObjectArg, validateFunctionArg, validateSignalArg, validateOperatorOptions, toIntegerOrInfinity, createStreamIterator, opMap, opFilter, opFlatMap, opDrop, opTake, streamErrorOf };

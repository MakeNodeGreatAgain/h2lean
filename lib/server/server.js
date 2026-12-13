// Server front door, both transports: h2c on a net.Server and h2s on a tls.Server.
// This file owns the listening socket, one Http2ServerSession per connection, and the
// decision of whether the compat (req, res) layer is instantiated at all.
//
// Connection-lifetime surface, measured against node 26 rather than against its
// documentation:
//   * creation-time option validation matches node's initializeOptions (internal/http2/
//     core.js): an invalid options bag, an invalid options.settings and negative or
//     non-integer session limits all throw synchronously at createServer/createSecureServer.
//     node 22 put the bare option name in ERR_OUT_OF_RANGE; from 24 on it says
//     "options.<name>". h2lean keeps the pinned 26 wording on every major (test/node-version.js).
//   * node's Http2Server has close, setTimeout and updateSettings -- and NOTHING else: no
//     sessionTimeout, no closeIdleSessions, no sessions getter, no settings property. node keeps
//     the settings updateSettings merges in a private options object; h2lean keeps them in the
//     public `settings` field it also builds sessions from, which is a third name node does not
//     have. The extras implemented here are additive, not substitutions:
//       server.sessions          -- the live session set, kept because h2lean tracks sessions
//                                   in it and node keeps the same set under a symbol;
//       server.closeIdleSessions() -- documented by node for years and gone in 26; the
//                                   keep-alive policy it served is session.setTimeout() plus
//                                   the application destroying the session, which both stacks
//                                   do implement. Harmless to keep, surprising to drop.
//   * batchNextTick (createServer and createSecureServer; connect takes it too) is
//     additive: with true, every deferred callback the session schedules runs through the
//     shared pump of lib/fast-tick.js -- one real process.nextTick per event-loop turn
//     instead of one per callback (OPTIMIZATION.md item 47: the stream arm -3.8%, the
//     compat arm no measurable gain at saturation, which is why the default is node's own
//     tick). The two behaviours the pump cannot reproduce -- a foreign tick's position
//     between two of ours, and async-context propagation into the deferred callbacks --
//     are in the fast-tick.js header; H2LEAN_BATCH_TICKS=1 fills in for an undefined
//     option, so the suite pins the event orders with the pump on as well.
//   * batchImmediates (createServer and createSecureServer; connect takes it too) is
//     the same kind of additive opt-in for the one setImmediate site h2lean pays on
//     (the deferred auto-close of an unread upload). With true it runs through the
//     shared pump of lib/fast-immediate.js -- one real setImmediate per check phase
//     instead of one per request. Independent of batchNextTick: the two routes are
//     resolved separately. The three behaviours the pump cannot reproduce -- a
//     foreign immediate's position between two of ours, async-context propagation,
//     and per-request turn boundaries -- are in the fast-immediate.js header;
//     H2LEAN_BATCH_IMMEDIATES=1 fills in for an undefined option.
//   * what this server advertises on the wire matches node: the first SETTINGS frame carries only
//     the values the application asked for -- an EMPTY payload when it asked for nothing -- and a
//     later server.updateSettings() reaches the NEXT connection, not the live sessions. The local
//     defaults still guard the inbound path; they are simply not advertised, because an advertised
//     value is a promise to the peer rather than a local choice. Measured with
//     bench/micro/probe-settings-frame.js: both stacks send an empty frame, then "3=100,5=32768" for
//     settings {maxConcurrentStreams: 100, maxFrameSize: 32768}, then "3=100,4=65536" for the
//     connection that follows server.updateSettings({initialWindowSize: 65536}).
//   * closing a connection is not the same MOMENT on the two stacks, and one event depends on it.
//     node's session survives close() until its graceful close completes (internal/http2/core.js:
//     handle.ongracefulclosecomplete -> kMaybeDestroy), so it can still read -- and report -- the
//     peer's answer to the GOAWAY we just sent. h2lean destroys the session as soon as that GOAWAY
//     is written (lib/server/Http2ServerSession.js: close() -> _maybeFinishClose), but its socket stays readable
//     until the write is flushed, so the answer is read there too. The two therefore disagree
//     about ONE event -- the 'goaway' the peer's answer produces -- and only inside a window:
//     measured with tools/probe-goaway-echo.js, node's outcome moves with the load (40 of 40
//     rounds on an idle machine, 26 of 40 and 29 of 30 in two loaded runs) while h2lean reports
//     the echo in every round of every run. test/event-order.test.js drops the echo outside its
//     'goaway' scenario for that reason.
//   * allowHTTP1 + http1Options (both createSecureServer options, per node's docs): when the
//     fallback is live, node serves HTTP/1.1 from the SAME object -- _http_server's private
//     storeHTTPOptions() writes the HTTP/1 options into private fields of the Http2SecureServer
//     and http's _connectionListener is bound to it -- so one emitter and one listener list
//     carry both protocols. Those symbols are not reachable from node:http, so the fallback
//     here is an embedded http.Server that never listens, fed the sockets the ALPN verdict
//     hands it, with a newListener/removeListener mirror (node's own setupCompat hook) carrying
//     the application's request/upgrade/clientError/... listeners onto it and taking them
//     back off. Two written-down consequences of that model: removeAllListeners fires neither
//     hook, so listeners removed that way stay mirrored (node has no such seam at all, and
//     there is no per-listener event to hook); the embedded server's own idle-connection
//     bookkeeping never starts, because its
//     'listening' never fires, so the handed-off sockets are tracked here and close() shuts
//     the idle keep-alive ones down while letting a response in flight finish (node waits
//     through net.Server's own bookkeeping); and an unknownProtocol socket -- no ALPN, no
//     allowHTTP1 -- is answered with node's 403 text instead of being destroyed silently,
//     which is what node does (core.js connectionListener) and what this file used to claim
//     wrong: no ALPN is not h2 prior knowledge, and it never became a session on node.
//   * performServerHandshake(socket, options) runs a server session over a socket the caller
//     already holds, with no server object (node: initializeOptions + new ServerHttp2Session
//     (options, socket, undefined)). One surface difference, measured on v26.12.1: node wraps
//     a socket that is not a StreamBase (a generic Duplex, e.g. stream.duplexPair()) in a
//     JSStreamSocket (core.js Http2Session constructor), so the second argument of 'connect'
//     is that wrapper; h2lean is stream-based and hands over the socket itself. For a real
//     net.Socket/TLSSocket -- the StreamBase case -- both pass the same object. The first
//     argument (the session) and the argument count agree in every case.
'use strict';

const net = require('node:net');
const tls = require('node:tls');
const { EventEmitter } = require('node:events');
const { Http2ServerSession, OUR_DEFAULTS, strictSingleValueFields, checkSettings,
  validateRemoteCustomSettings, validateConnectionWindowSize } = require('./Http2ServerSession');
const { onServerStream, Http2ServerRequest, Http2ServerResponse, describeType } = require('./compat');
const { resolveSlab } = require('../socket-read');

const kCompat = Symbol('h2lean.compatListener');
// The transport's own close/on, captured before the shared API overrides them:
// net.Server and tls.Server are unrelated base classes and JS has only single
// inheritance, so the shared behaviour is mixed onto the prototype the same way
// node's own core does it, with the overridden methods kept reachable by symbol.
const kTransportClose = Symbol('h2lean.transportClose');
const kTransportOn = Symbol('h2lean.transportOn');

function notImplemented(what) {
  const err = new Error(`h2lean v1 does not implement ${what}`);
  err.code = 'ERR_H2LEAN_NOT_IMPLEMENTED';
  return err;
}

// node's initializeOptions (internal/http2/core.js) validates these two limits with
// validateUint32, synchronously, at creation time. node 22 reported the bare option name
// and said "argument" for a wrong-typed value; from 24 on it says "options.<name>" and
// "property". h2lean follows the pinned v26.12.1 wording on every major: making the
// message depend on the running binary would move h2lean's own expectation, which the
// differential suite deliberately keeps fixed (test/node-version.js).
function validateCreateUint32(value, name) {
  if (value === undefined) {
    return;
  }
  if (typeof value !== 'number') {
    const err = new TypeError(
      `The "${name}" property must be of type number. Received ${describeType(value)}`);
    err.code = 'ERR_INVALID_ARG_TYPE';
    throw err;
  }
  if (!Number.isInteger(value)) {
    const err = new RangeError(
      `The value of "${name}" is out of range. It must be an integer. Received ${value}`);
    err.code = 'ERR_OUT_OF_RANGE';
    throw err;
  }
  if (value < 0 || value > 0xffffffff) {
    const err = new RangeError(
      `The value of "${name}" is out of range. ` +
      `It must be >= 0 && <= 4294967295. Received ${value}`);
    err.code = 'ERR_OUT_OF_RANGE';
    throw err;
  }
}

function initHttp2Server(server, options) {
  // node's initializeOptions opens with assertIsObject(options, 'options'), before it
  // copies the bag. Undefined means no options at all and is valid; everything else
  // that is not a plain object is refused here, the way performServerHandshake does it.
  if (options !== undefined &&
      (options === null || typeof options !== 'object' || Array.isArray(options))) {
    const err = new TypeError(
      `The "options" argument must be of type object. Received ${describeType(options)}`);
    err.code = 'ERR_INVALID_ARG_TYPE';
    throw err;
  }
  // node's initializeOptions works on its own copy of the option bag -- it never writes
  // back to the caller's object -- and validateSessionOptions then copies
  // remoteCustomSettings ([...remoteCustomSettings]). Both are observable: measured on a
  // live node server, mutating the caller's array after createServer leaves every session
  // created afterwards untouched, while handing the session the original reference made
  // the next accepted session throw on the entry the caller pushed.
  const opts = { ...(options || {}) };
  // assertIsObject(options.settings, 'options.settings') is the next check in node's
  // initializeOptions; it runs before anything reads the settings bag.
  if (opts.settings !== undefined &&
      (opts.settings === null || typeof opts.settings !== 'object' || Array.isArray(opts.settings))) {
    const err = new TypeError(
      `The "options.settings" property must be of type object. Received ${describeType(opts.settings)}`);
    err.code = 'ERR_INVALID_ARG_TYPE';
    throw err;
  }
  validateRemoteCustomSettings(opts);
  // maxHeaderSize is node's deprecated alias of maxHeaderListSize and wins whenever
  // both are given (submissionValues, lib/server/Http2ServerSession.js). Apply the
  // alias at creation too, so the initial SETTINGS and the inbound guard see it.
  const initialSettings = { ...opts.settings };
  if (initialSettings.maxHeaderSize !== undefined) {
    initialSettings.maxHeaderListSize = initialSettings.maxHeaderSize;
  }
  // node exposes no public server.settings; the merged bag is private state.
  server._settings = { ...OUR_DEFAULTS, ...initialSettings };
  // One pool for every session of this server: a staging buffer completed under one
  // connection can be taken by another, and the cap is server-wide rather than
  // per-session. performServerHandshake carries its own single-session pool.
  server._stagingPool = [];
  // node's validateSessionOptions runs these two in order after remoteCustomSettings;
  // a server with two invalid options fails on the field node reports first.
  const strict = strictSingleValueFields(opts);
  validateConnectionWindowSize(opts);
  // Last two checks of node's initializeOptions, after validateSessionOptions. The
  // numbers themselves are unchanged: they still ride to each session, where they
  // bound the per-session work. Only the creation-time refusal is new here.
  validateCreateUint32(opts.maxSessionInvalidFrames, 'options.maxSessionInvalidFrames');
  validateCreateUint32(opts.maxSessionRejectedStreams, 'options.maxSessionRejectedStreams');
  server._sessionOptions = {
    stagingPool: server._stagingPool,
    // Default on; `false` keeps the allocate-per-batch behaviour of the pool opt-out.
    reuseBuffers: opts.reuseBuffers !== false,
    settings: server._settings,
    // Which values the application asked for. server._settings is what the session's guards read,
    // this list is what the peer is told, and the two are deliberately not the same object: node
    // advertises only what was set (created with no options, its SETTINGS frame is empty), and an
    // advertised number decides how hard peers drive the connection. See Http2ServerSession._advertised.
    advertised: Object.keys(initialSettings),
    // There is no copy to opt out of: a DATA payload reaches the application
    // either as a view of the buffer node read off the socket or as a buffer
    // built for that frame alone, and both stay readable for as long as the
    // application holds them.
    shapeCache: opts.shapeCache !== false,
    // Opt-in: req.headers is frozen and one object per distinct header block.
    // Off by default, because node lets the application write into headers.
    shareHeaders: opts.shareHeaders === true,
    // Session-level opt-out of the eager sentHeaders snapshot: with true, every
    // header form is folded into a view at the getter as h2lean used to do.
    // Default false matches node for the only mutable form: respond() snapshots
    // an unfrozen object map there. Frozen maps and arrays stay lazy on both
    // stacks (a frozen map cannot change; node folds arrays at the getter).
    lazySentHeaders: opts.lazySentHeaders === true,
    // Opt-in: read every accepted socket into ONE slab shared by the whole
    // server and hand streams borrowed views. Resolved here, once, so true and
    // a positive integer allocate one buffer for the server and a caller-owned
    // Buffer is used as-is; null keeps node's stable per-read buffers. The
    // session installs the adapter; each stream inherits the borrow policy and
    // may opt out before its first DATA. performServerHandshake resolves its
    // own option for its single session.
    ephemeralBuffers: resolveSlab(opts.ephemeralBuffers),
    // Validated here, at createServer time, where node's validateSessionOptions runs;
    // the value also rides to each session, whose constructor re-checks it.
    strictSingleValueFields: strict,
    // node's strictFieldWhitespaceValidation (internal/http2/util.js option slot
    // 12): only an explicit boolean false relaxes receive-side whitespace checks,
    // every other value keeps them on. Passed raw; the session resolves it once.
    strictFieldWhitespaceValidation: opts.strictFieldWhitespaceValidation,
    // The outbound header-block bound. node does not validate this one -- updateOptionsBuffer
    // (internal/http2/util.js) takes it on a `typeof === 'number'` test alone -- so it rides
    // through raw and the session constructor applies the same test and the same coercion.
    maxSendHeaderBlockLength: opts.maxSendHeaderBlockLength,
    // Rides through raw: the session resolves undefined (the default, node's own
    // process.nextTick), true (the shared batched pump of lib/fast-tick.js) and
    // explicit false alike, and H2LEAN_BATCH_TICKS=1 fills in for undefined only.
    batchNextTick: opts.batchNextTick,
    // Resolved once by the session (undefined = node's own setImmediate, true =
    // the shared batched pump of lib/fast-immediate.js), like batchNextTick but
    // independently; H2LEAN_BATCH_IMMEDIATES=1 fills in for undefined only.
    batchImmediates: opts.batchImmediates,
    // The server `origins` option: each session sends one ORIGIN frame with these origins at
    // connect. node only does it when the value is an array (core.js setupHandle), so it rides
    // through unvalidated and Http2ServerSession._start applies the same Array.isArray test.
    origins: opts.origins,
    // Unbounded-work-per-peer guards: ride through raw, resolved in the session constructor.
    maxOutstandingPings: opts.maxOutstandingPings,
    maxOutstandingSettings: opts.maxOutstandingSettings,
    maxSessionInvalidFrames: opts.maxSessionInvalidFrames,
    maxSessionRejectedStreams: opts.maxSessionRejectedStreams,
    // Inbound header-pair cap: node passes it raw to the C++ layer, which clamps
    // it to at least four fields; the session applies the same bound.
    maxHeaderListPairs: opts.maxHeaderListPairs,
    // maxSettings bounds the entries in one inbound SETTINGS frame. node reads it without
    // creation-time validation: a finite number is clamped to at least 1, anything else
    // keeps the 32-entry default (measured on a live node server with values 0, 1, 1.5,
    // NaN, Infinity and a string). The session applies the bound per connection.
    maxSettings: opts.maxSettings,
    // Connection-level receive window (separate from the per-stream SETTINGS value):
    // validated above at createServer time, applied to the session's state and
    // announced with one WINDOW_UPDATE(stream 0) when it exceeds the default.
    connectionWindowSize: opts.connectionWindowSize,
    // Per-session memory budget in decimal MB (node multiplies by 1e6 in C++) and
    // the outbound frame-padding strategy. Both ride through raw: util.js only
    // tests `typeof === 'number'` for each, so the session constructor applies
    // the same test, Math.max(1, ...) for the budget, and the C++ switch's
    // "anything but 0/1/2 is unpadded" rule for the strategy.
    maxSessionMemory: opts.maxSessionMemory,
    paddingStrategy: opts.paddingStrategy,
    // Validated and copied above, where node's initializeOptions runs
    // validateSessionOptions -- synchronously, at createServer. The per-entry checks
    // wait for the session constructor (setupHandle), where node runs them per
    // connection, and a refused value throws uncaught at accept.
    remoteCustomSettings: opts.remoteCustomSettings
  };
  server._sessions = new Set();
  // node's setupCompat passes the caller's Http2ServerRequest/Http2ServerResponse
  // subclasses into the compat layer, so the handler receives those objects rather
  // than the built-in classes. Keep them on the server and let onServerStream pick
  // them up at construction, without changing when the objects are created.
  server._http2ServerRequest = opts.Http2ServerRequest;
  server._http2ServerResponse = opts.Http2ServerResponse;
  // node's Http2Server constructor (internal/http2/core.js) sets `this.timeout = 0`
  // before any option handling: a fresh server has this own enumerable data property,
  // and setTimeout(msecs) overwrites it with the raw value. There is no timeout getter
  // on the server prototype -- measured on a live node server: 0 fresh, 500 after
  // setTimeout(500), 0 again after setTimeout(0).
  server.timeout = 0;
  server[kCompat] = null;
  // node arms its compat layer through a newListener hook (setupCompat,
  // internal/http2/core.js) rather than by wrapping the registration methods, so
  // on()/once()/addListener() all count. The same hook arms the 'stream' bridge,
  // which the direct compat delivery below depends on knowing about.
  server.on('newListener', (event) => {
    if (event === 'request') {
      server._setupCompat();
    } else if (event === 'stream') {
      server._setupStreamBridge();
    }
  });
  // node validates this as uint32 and defaults it to 10000 (initializeOptions,
  // core.js). Type is checked before range, so a Date is ERR_INVALID_ARG_TYPE,
  // not the old hand-rolled RangeError.
  validateCreateUint32(opts.unknownProtocolTimeout, 'options.unknownProtocolTimeout');
  server._sessionOptions.unknownProtocolTimeout = opts.unknownProtocolTimeout ?? 10000;
  // allowHTTP1 has nothing to negotiate over a plain socket (no ALPN, so the branch
  // that would consume it is unreachable -- the same reason node's cleartext server
  // ignores it), and http1Options is accepted here only so that the option bag a
  // caller builds for node keeps working verbatim. The live HTTP/1 machinery is
  // built, when allowHTTP1 is set, in initHttp1Fallback below.
  server._http1 = null;
}

// Turns an accepted socket -- plain or already decrypted -- into a session.
function attachSession(server, socket) {
  const session = new Http2ServerSession(socket, server._sessionOptions);
  session.server = server;
  server._sessions.add(session);
  // node's connectionListener (internal/http2/core.js) arms every session accepted while
  // server.timeout is set: `if (this.timeout) session.setTimeout(this.timeout, sessionOnTimeout)`.
  // sessionOnTimeout emits on the SERVER -- `server.emit('timeout', this)` -- and destroys the
  // session when nobody listens ("No error code, just things down"). Measured on a live node
  // server with setTimeout(500) before listen: an idle connection produces one server 'timeout'
  // after 500 ms of silence with a listener attached, and the client sees the session torn down
  // when there is none. Calling server.setTimeout later does NOT arm sessions that already
  // exist -- the check runs in the accept path only -- which test/idle-timeout.test.js pins on
  // both stacks. session.setTimeout() itself is the per-connection policy and is node's
  // setStreamTimeout: silence counts, every read refreshes, `setTimeout(0)` disarms.
  if (server.timeout) {
    session.setTimeout(server.timeout, function onSessionTimeout() {
      if (this.destroyed || this.closed) {
        return;
      }
      if (!server.emit('timeout', this)) {
        this.destroy();
      }
    });
  }
  // The session->server bridge for the application's 'stream' listeners, and the
  // compat delivery decision. Two shapes, exactly one per session: with 'stream'
  // listeners the session emits the built object and compat rides the server's
  // 'stream' event behind the bridge (the listener order node has, since node
  // subscribes onServerStream on the server); without them the session calls the
  // compat entry directly with the stable field list, which is what lets the
  // request object come into being at the first req.headers read instead of at
  // frame decode (OPTIMIZATION.md item 49).
  if (server._streamBridgeArmed === true) {
    session.on('stream', (stream, headers, options, rawHeaders) =>
      server.emit('stream', stream, headers, options, rawHeaders));
  }
  if (server[kCompat] !== null) {
    if (server._streamBridgeArmed === true) {
      server._armCompatChain();
    } else {
      session._onStreamCompat = server[kCompat];
    }
  }
  session.on('error', (err) => {
    if (server.listenerCount('sessionError') > 0) {
      // node's sessionError listener receives (err, session) -- core.js:3349-3352.
      server.emit('sessionError', err, session);
    }
  });
  session.once('close', () => {
    server._sessions.delete(session);
  });
  server.emit('session', session);
}

function applyHttp2ServerApi(proto) {
  proto[kTransportClose] = proto.close;
  proto[kTransportOn] = proto.on;

  // node instantiates the compat req/res only when the application asks for
  // them: a plain createServer() with a 'stream' handler never pays for two
  // objects per request. Adding the first 'request' listener arms it, via the
  // newListener hook node itself uses (setupCompat, internal/http2/core.js).
  proto._setupCompat = function () {
    if (this[kCompat] !== null) {
      return this;
    }
    this[kCompat] = onServerStream.bind(this);
    this._sessionOptions.compat = true;
    // Both delivery shapes need the raw field list: the chain hands it out as
    // the fourth 'stream' argument, the direct call builds from it. A session
    // that already carries the 'stream' bridge keeps compat on the server's
    // 'stream' event; the rest take the direct call.
    for (const session of this._sessions) {
      session._wantRaw = true;
    }
    if (this._streamBridgeArmed === true) {
      this._armCompatChain();
    } else {
      for (const session of this._sessions) {
        session._onStreamCompat = this[kCompat];
      }
    }
    return this;
  };

  // The bridge for the application's own 'stream' listeners, attached to the
  // sessions that already exist (new sessions take it at accept, see
  // attachSession). Arming it also moves the sessions that were in direct
  // compat delivery onto the chain, so the listener order on the server's
  // 'stream' event is the one node has however the two registrations interleave.
  proto._setupStreamBridge = function () {
    if (this._streamBridgeArmed === true) {
      return this;
    }
    this._streamBridgeArmed = true;
    for (const session of this._sessions) {
      session.on('stream', (stream, headers, options, rawHeaders) =>
        this.emit('stream', stream, headers, options, rawHeaders));
      session._onStreamCompat = null;
    }
    if (this[kCompat] !== null) {
      this._armCompatChain();
    }
    return this;
  };

  proto._armCompatChain = function () {
    if (this._compatChained !== true) {
      this._compatChained = true;
      proto[kTransportOn].call(this, 'stream', this[kCompat]);
    }
  };

  proto.close = function (cb) {
    // node's Http2Server.close() is `ReflectApply(NETServer.prototype.close, this, arguments)`
    // followed by closeAllSessions(this) (internal/http2/core): the listening socket goes away
    // right away and its callback is net.Server's own. Waiting for the session set to empty first
    // was ours, and it made close(cb) a promise that a session which cannot drain never keeps --
    // 'close' then depended on every connection finishing. When the HTTP/1 fallback is live,
    // node also runs httpServerPreClose() (closeIdleConnections + the checker interval); the
    // public-API equivalent here shuts the idle keep-alive sockets down and lets the active
    // responses finish, see closeHttp1().
    if (this._http1) {
      closeHttp1(this);
    }
    proto[kTransportClose].call(this, cb);
    for (const session of [...this._sessions]) {
      session.close();
    }
    return this;
  };

  proto.closeIdleSessions = function () {
    for (const session of this._sessions) {
      if (session._liveStreams === 0) {
        session.close();
      }
    }
    return this;
  };

  Object.defineProperty(proto, 'sessions', {
    get() {
      return this._sessions;
    },
    configurable: true,
    enumerable: false
  });

  // node's Http2Server.setTimeout (internal/http2/core.js) only records the value --
  // `this.timeout = msecs`, the same field net.Server uses -- and attaches the callback. It
  // does NOT arm the sessions that already exist. Arming happens in the accept path instead:
  // connectionListener hands every session accepted while this.timeout is set a
  // session.setTimeout() with a callback that reports to the server and tears the session
  // down when the server has no 'timeout' listener -- that is attachSession's onSessionTimeout
  // above. server.setTimeout(300) after a connection came up therefore changes nothing for it,
  // which test/idle-timeout.test.js pins on both stacks.
  proto.setTimeout = function (msecs, cb) {
    this.timeout = msecs;
    if (cb !== undefined) {
      if (typeof cb !== 'function') {
        // node's setTimeout validates through validateFunction with the standard
        // ERR_INVALID_ARG_TYPE message, including node's received-value wording.
        const err = new TypeError(
          `The "callback" argument must be of type function. Received ${describeType(cb)}`);
        err.code = 'ERR_INVALID_ARG_TYPE';
        throw err;
      }
      this.on('timeout', cb);
    }
    return this;
  };

  // node's Http2Server.updateSettings() (internal/http2/core.js, next to its setTimeout)
  // runs assertIsObject + validateSettings and merges shallowly into the server's own
  // settings object -- it does not walk the live sessions. That is exactly what the wire
  // shows: after updateSettings({maxConcurrentStreams: 7}) the next connection is sent
  // SETTINGS(3)=7 while an established session keeps the values it was opened with.
  // checkSettings carries the customSettings checks too; the merged bag's customs reach
  // the next session's initial submission through its constructor, where the packer
  // checks throw uncaught at accept, the way node's setupHandle throws.
  proto.updateSettings = function (settings) {
    checkSettings(settings);
    this._settings = { ...this._settings, ...settings };
    this._sessionOptions.settings = this._settings;
    // the values merged here become promises to the next peer, so they join the advertisement;
    // the set is only the membership of the next session's initial frame, whose entries go out
    // in ascending setting-id order (measured on node, see submissionValues in lib/server/Http2ServerSession.js)
    this._sessionOptions.advertised = [...new Set(
      [...this._sessionOptions.advertised, ...Object.keys(settings)])];
    // node's updateSettings() has no return statement.
  };
}

class Http2Server extends net.Server {
  constructor(options) {
    // node passes the option bag to net.Server, whose constructor stores
    // allowHalfOpen and copies it onto every accepted socket (internal/net.js).
    super(options || {});
    initHttp2Server(this, options);
    this.on('connection', (socket) => attachSession(this, socket));
  }
}

// node's h2s server fixes the ALPN list the way initializeTLSOptions (core.js) does:
// ['h2'] -- with 'http/1.1' added when allowHTTP1 asks for the fallback -- and an
// options.ALPNCallback keeps the application's list out of reach. A peer offering only
// http/1.1 without allowHTTP1 is therefore still refused by the handshake itself, with
// the TLS alert no_application_protocol, rather than after it. The ALPN check in
// secureConnection below stays as the guard for contexts installed later through
// setSecureContext().
function alpnOptions(options) {
  const opts = { ...(options || {}) };
  if (!opts.ALPNCallback) {
    opts.ALPNProtocols = ['h2'];
    if (opts.allowHTTP1 === true) {
      opts.ALPNProtocols.push('http/1.1');
    }
  }
  return opts;
}

// The events an HTTP/1 connection produces that an application registers on the h2
// server. node serves both protocols from ONE emitter (http's _connectionListener is
// bound to the Http2SecureServer itself), so a listener sees both kinds of request;
// the mirror below is what makes one 'request' handler keep working here, where the
// fallback lives on an embedded server instead.
const HTTP1_MIRROR = new Set([
  'request', 'checkContinue', 'checkExpectation', 'upgrade', 'connect', 'clientError'
]);

// node's fallback is a mixin: _http_server's private storeHTTPOptions() writes the
// HTTP/1 options into private fields of the Http2SecureServer itself, so there is no
// second server object and no second listener list. Those symbols are not reachable
// from node:http, so the fallback here is a real http.Server that never listens and
// receives the sockets the ALPN verdict hands it. The mirror tracks removals too (the
// handler below); removeAllListeners fires neither hook and is the one seam the mirror
// cannot follow -- recorded in the header comment. The embedded server's own connection
// bookkeeping never starts because 'listening' never fires -- the handed-off sockets are
// tracked here instead.
function initHttp1Fallback(server, opts) {
  const http = require('node:http');
  // DEP0202 (doc/api/deprecations.md): the top-level Http1IncomingMessage and
  // Http1ServerResponse names migrate into http1Options.
  const http1Options = { ...(opts.http1Options || {}) };
  if (opts.Http1IncomingMessage !== undefined && http1Options.IncomingMessage === undefined) {
    http1Options.IncomingMessage = opts.Http1IncomingMessage;
  }
  if (opts.Http1ServerResponse !== undefined && http1Options.ServerResponse === undefined) {
    http1Options.ServerResponse = opts.Http1ServerResponse;
  }
  server._http1 = new http.Server(http1Options);
  server._http1Sockets = new Set();
  server._http1Active = 0;
  server._http1Closing = false;
  server.on('newListener', (event, listener) => {
    if (HTTP1_MIRROR.has(event)) {
      server._http1.on(event, listener);
    }
  });
  server.on('removeListener', (event, listener) => {
    // the other half of the mirror: node serves both protocols from ONE listener list,
    // so taking a listener off the server takes it off the HTTP/1 side too. A once
    // listener's self-removal after its single fire passes through here as well and
    // drops the (now inert) wrapper from _http1. removeAllListeners fires neither
    // hook -- the one seam the mirror cannot follow, header comment.
    if (HTTP1_MIRROR.has(event)) {
      server._http1.removeListener(event, listener);
    }
  });
  // Per-socket activity, so close() can tell an idle keep-alive socket (destroy it,
  // the way closeIdleConnections does on node) from one with a response in flight.
  server._http1.on('request', (req, res) => {
    server._http1Active++;
    req.socket._h2leanActive = true;
    res.once('finish', () => {
      server._http1Active--;
      req.socket._h2leanActive = false;
      if (server._http1Closing && server._http1Active === 0) {
        for (const socket of server._http1Sockets) {
          socket.destroy();
        }
      }
    });
  });
}

function handOffHttp1(server, socket) {
  server._http1Sockets.add(socket);
  socket.once('close', () => server._http1Sockets.delete(socket));
  server._http1.emit('connection', socket);
}

// The public-API equivalent of node's httpServerPreClose(): the idle keep-alive
// sockets go away right away, a response in flight is allowed to finish, and when the
// last one finishes the sockets it was talking on go too. node's mixin waits through
// net.Server's own connection bookkeeping instead; that bookkeeping is exactly what
// the embedded-server model cannot reach.
function closeHttp1(server) {
  server._http1Closing = true;
  for (const socket of [...server._http1Sockets]) {
    if (!socket._h2leanActive) {
      socket.destroy();
    }
  }
}

function unknownProtocol(server, socket) {
  if (server.emit('unknownProtocol', socket)) {
    return;
  }
  // core.js connectionListener: with no listener, the socket is told in a format it
  // might understand why it got nothing, and an unref'd timer bounds how long a peer
  // that never closes can hold it.
  socket.end('HTTP/1.0 403 Forbidden\r\n' +
             'Content-Type: text/plain\r\n\r\n' +
             'Missing ALPN Protocol, expected `h2` to be available.\n' +
             'If this is a HTTP request: The server was not ' +
             'configured with the `allowHTTP1` option or a ' +
             'listener for the `unknownProtocol` event.\n');
  const timer = setTimeout(() => {
    if (!socket.destroyed) {
      socket.destroy();
    }
  }, server._sessionOptions.unknownProtocolTimeout);
  timer.unref();
  socket.once('close', () => clearTimeout(timer));
}

class Http2SecureServer extends tls.Server {
  constructor(options) {
    const opts = options || {};
    super(alpnOptions(opts));
    // The TLS side may default a missing/null options bag, but initHttp2Server must see
    // the caller's raw argument: node's initializeOptions refuses null itself.
    initHttp2Server(this, options);
    // node's onErrorSecureServerSession (internal/http2/core.js, subscribed in the
    // Http2SecureServer constructor): the tls.Server machinery emits 'tlsClientError'
    // (err, tlsSocket) -- onSocketTLSError for a failed handshake, and a synthesized
    // ConnResetException('socket hang up') from onSocketClose when the client
    // disconnects before the handshake completes -- and the secure server re-emits it
    // as 'clientError' (err, socket), destroying the socket with the error when
    // nothing listens for 'clientError'. h2lean inherits the 'tlsClientError'
    // emission from tls.Server; this bridge is the piece that was missing.
    this.on('tlsClientError', (err, socket) => {
      if (!this.emit('clientError', err, socket)) {
        socket.destroy(err);
      }
    });
    if (opts.allowHTTP1 === true) {
      initHttp1Fallback(this, opts);
    }
    this.on('secureConnection', (socket) => {
      // node's connectionListener (core.js): 'h2' negotiated becomes a session;
      // 'http/1.1' -- or no ALPN at all, which is NOT h2 prior knowledge, whatever an
      // older comment here claimed -- goes to the HTTP/1 fallback when allowHTTP1 is
      // set, and otherwise to 'unknownProtocol', with the 403 text when nobody
      // listens. Measured on node 26 in this session: a no-ALPN client speaking
      // HTTP/1.1 is served by the fallback under allowHTTP1 and receives the 403
      // without it.
      const alpn = socket.alpnProtocol;
      if (alpn === 'h2') {
        attachSession(this, socket);
      } else if (alpn === 'http/1.1' || alpn === false) {
        if (this._http1) {
          handOffHttp1(this, socket);
        } else {
          unknownProtocol(this, socket);
        }
      } else {
        // node's connectionListener (core.js) only diverts ALPN false and
        // 'http/1.1'; every other negotiated protocol still becomes a session,
        // and the session is announced with the server's 'session' event before
        // the application's own 'secureConnection' listener runs. Destroying
        // here used to drop that event for an ALPNCallback that picks 'a'.
        attachSession(this, socket);
      }
    });
  }
}

applyHttp2ServerApi(Http2Server.prototype);
applyHttp2ServerApi(Http2SecureServer.prototype);

function createServer(options, onRequestHandler) {
  let opts = options;
  let handler = onRequestHandler;
  if (typeof opts === 'function') {
    handler = opts; opts = undefined;
  }
  const server = new Http2Server(opts);
  if (typeof handler === 'function') {
    server._setupCompat();
    server.on('request', handler);
  }
  return server;
}

// node's createSecureServer takes the tls.Server options (key, cert, ca, ...) and
// hands the rest to the same machinery as the cleartext server.
function createSecureServer(options, onRequestHandler) {
  // node's createSecureServer has no function-as-first-argument shorthand: only the
  // cleartext createServer treats a lone function as the request listener. Passing one
  // here reaches initializeOptions and throws ERR_INVALID_ARG_TYPE, so the raw argument
  // must reach initHttp2Server unchanged.
  const server = new Http2SecureServer(options);
  if (typeof onRequestHandler === 'function') {
    server._setupCompat();
    server.on('request', onRequestHandler);
  }
  return server;
}

// node's performServerHandshake (core.js): initializeOptions(options) then a
// ServerHttp2Session with NO server object. The socket is one the caller already
// holds -- typically a TLSSocket an https server negotiated 'h2' on, or a plain
// net.Socket for h2c. node does NOT check alpnProtocol here (the ALPN verdict is
// the caller's, not the handshake's), and neither do we; a still-connecting socket
// is waited for by the session constructor. The options h2lean implements are
// validated the way initializeOptions validates them -- remoteCustomSettings here,
// synchronously, like every initializeOptions caller; the session constructor then
// runs the per-entry checks and the settings packer unguarded, where node's
// setupHandle throw escapes the call. The rest (origins) concerns a feature
// h2lean does implement but has no server-level ORIGIN frame to send, so it rides
// through raw and is applied per-session. Unbounded-work-per-peer guards
// (maxSessionInvalidFrames, maxSessionRejectedStreams, maxOutstandingPings, maxSettings)
// also ride through raw and are resolved in the session constructor; connectionWindowSize
// is a session option validated here, like node's initializeOptions does.
// The one surface difference
// (node's JSStreamSocket wrap of a generic Duplex, so 'connect's second argument
// differs there) is written up in this file's header.
function performServerHandshake(socket, options) {
  if (options !== undefined &&
      (options === null || typeof options !== 'object' || Array.isArray(options))) {
    const err = new TypeError(
      `The "options" argument must be of type object. Received ${describeType(options)}`);
    err.code = 'ERR_INVALID_ARG_TYPE';
    throw err;
  }
  const opts = { ...options };
  // No server object here: give this one session its own staging-buffer pool.
  opts.stagingPool = [];
  if (opts.settings !== undefined &&
      (opts.settings === null || typeof opts.settings !== 'object' || Array.isArray(opts.settings))) {
    const err = new TypeError(
      `The "options.settings" property must be of type object. Received ${describeType(opts.settings)}`);
    err.code = 'ERR_INVALID_ARG_TYPE';
    throw err;
  }
  strictSingleValueFields(opts);
  validateRemoteCustomSettings(opts);
  validateConnectionWindowSize(opts);
  // One session here, so resolving the slab once is the same as per-session.
  opts.ephemeralBuffers = resolveSlab(opts.ephemeralBuffers);
  // opts.settings carries only what the application asked for, and the session's
  // _advertised defaults to Object.keys(opts.settings) -- so the first SETTINGS frame
  // advertises exactly those, empty when nothing was asked, the way node's does.
  // No server means no compat layer: the session emits 'stream', never 'request'.
  return new Http2ServerSession(socket, opts);
}

// node's routing for an async listener's rejection when EventEmitter
// captureRejections is on (Http2Server.prototype[captureRejectionSymbol],
// internal/http2/core.js:3608), shared by both transports: a 'stream' rejection
// destroys the stream once it has responded and answers 500 before it has;
// a 'request' rejection strips the headers the handler set and answers 500
// with the status text, or destroys the response once it is under way.
function serverRejection(err, event, ...args) {
  switch (event) {
    case 'stream': {
      const stream = args[0];
      if (stream.sentHeaders) {
        stream.destroy(err);
      } else {
        stream.respond({ ':status': 500 });
        stream.end();
      }
      break;
    }
    case 'request': {
      const res = args[1];
      if (!res.headersSent && !res.finished) {
        // Don't leak headers.
        for (const name of res.getHeaderNames()) {
          res.removeHeader(name);
        }
        res.statusCode = 500;
        res.end(require('node:http').STATUS_CODES[500]);
      } else {
        res.destroy();
      }
      break;
    }
    default:
      net.Server.prototype[EventEmitter.captureRejectionSymbol]
        .call(this, err, event, ...args);
  }
}
Http2Server.prototype[EventEmitter.captureRejectionSymbol] = serverRejection;
Http2SecureServer.prototype[EventEmitter.captureRejectionSymbol] = serverRejection;

module.exports = {
  Http2Server, Http2SecureServer, createServer, createSecureServer, performServerHandshake,
  notImplemented, Http2ServerRequest, Http2ServerResponse
};

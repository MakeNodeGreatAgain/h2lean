// Server front door, both transports: h2c on net.Server, h2s on tls.Server. Owns the
// listening socket, one Http2ServerSession per connection, and whether the compat
// (req, res) layer is instantiated.
//
// Connection-lifetime surface, measured against node 26, not its documentation:
//   * Creation-time validation matches node's initializeOptions (internal/http2/core.js):
//     invalid options bag, invalid options.settings, negative or non-integer session
//     limits throw synchronously at createServer/createSecureServer. node 22 used the bare
//     name in ERR_OUT_OF_RANGE; 24+ says "options.<name>". h2lean keeps pinned 26 wording
//     on every major (test/node-version.js).
//   * node's Http2Server has close, setTimeout, updateSettings -- NOTHING else: no
//     sessionTimeout, no closeIdleSessions, no sessions getter, no settings property.
//     node's merged settings are private; h2lean exposes `settings` and builds sessions
//     from it, a third name node lacks. Additive extras, not substitutions:
//       server.sessions -- live set; node keeps the same set under a symbol;
//       closeIdleSessions() -- documented for years, gone in 26. Its keep-alive policy
//         is session.setTimeout() plus application destroy, both implemented. Keep, not drop.
//   * batchNextTick (createServer/createSecureServer; connect too) additive: true routes
//     every deferred callback through lib/fast-tick.js' pump -- one real process.nextTick
//     per turn, not per callback (item 47: stream arm -3.8%, compat no measurable gain at
//     saturation, hence default = node's tick). Two behaviours it cannot reproduce -- a
//     foreign tick's position between two of ours, async-context propagation -- are in
//     the fast-tick.js header. H2LEAN_BATCH_TICKS=1 fills undefined; suite pins orders.
//   * batchImmediates (both servers; connect too): same additive opt-in for the one
//     setImmediate site h2lean pays (deferred auto-close of unread upload). true routes it
//     through lib/fast-immediate.js -- one real setImmediate per check phase, not per
//     request. Independent of batchNextTick. Three behaviours it cannot reproduce --
//     foreign immediate's position between two of ours, async-context, per-request turn
//     boundaries -- in the fast-immediate.js header; H2LEAN_BATCH_IMMEDIATES=1 fills
//     undefined.
//   * maxOutBatch (createServer/createSecureServer; connect too) additive: ceiling of the
//     per-session outbound staging batch, default MAX_OUT_BATCH (256 KiB). The ceiling bounds
//     outbound staging retained while a peer stops reading; a larger batch trades more
//     worst-case held bytes for fewer wakeup/flush cycles on very large bodies. Floor 16384
//     (one RFC 9113 max frame); rides raw and the session constructor applies the clamp.
//   * Wire advertisement matches node: first SETTINGS carries only values asked for --
//     EMPTY payload when none -- and updateSettings() reaches the NEXT connection, not
//     live sessions. Local defaults still guard inbound; not advertised (an advertised
//     value promises the peer). bench/micro/probe-settings-frame.js: both send empty, then
//     "3=100,5=32768" for {maxConcurrentStreams: 100, maxFrameSize: 32768}, then
//     "3=100,4=65536" after updateSettings({initialWindowSize: 65536}).
//   * close() is not the same MOMENT: node's session survives until graceful close
//     (internal/http2/core.js: handle.ongracefulclosecomplete -> kMaybeDestroy), so it
//     reports the peer's answer to our GOAWAY; h2lean destroys at write
//     (lib/server/Http2ServerSession.js: close() -> _maybeFinishClose) but its socket
//     stays readable until flush. ONE event differs -- the 'goaway' from that answer --
//     in a window: tools/probe-goaway-echo.js, node 40/40 idle, 26/40 and 29/30 loaded,
//     h2lean every round. test/event-order.test.js drops the echo outside 'goaway'.
//   * allowHTTP1 + http1Options (createSecureServer options): when live, node serves
//     HTTP/1.1 from the SAME object (_http_server's storeHTTPOptions() writes into
//     private fields of Http2SecureServer; http's _connectionListener bound to it), one
//     emitter and listener list. Those symbols are not reachable from node:http, so the
//     fallback is an embedded http.Server that never listens, fed ALPN-handoff sockets,
//     with a newListener/removeListener mirror (node's setupCompat hook). Consequences:
//     removeAllListeners fires neither hook, so such removals stay mirrored (node has no
//     seam, no per-listener event to hook); embedded idle bookkeeping never starts
//     ('listening' never fires), so sockets are tracked here and close() shuts idle
//     keep-alive ones while letting in-flight responses finish; unknownProtocol (no
//     ALPN, no allowHTTP1) gets node's 403 text, not silent destroy (core.js
//     connectionListener). no ALPN is not h2 prior knowledge and never became a session.
//   * performServerHandshake(socket, options): server session over a caller-held socket,
//     no server object (node: initializeOptions + new ServerHttp2Session(options, socket,
//     undefined)). One surface difference (v26.12.1): node wraps a non-StreamBase socket
//     (generic Duplex, e.g. stream.duplexPair()) in JSStreamSocket (core.js Http2Session
//     constructor), so 'connect's 2nd arg is the wrapper; h2lean hands the socket itself.
//     Real net.Socket/TLSSocket: both pass the same object. First arg and arg count agree.
'use strict';

const net = require('node:net');
const tls = require('node:tls');
const { EventEmitter } = require('node:events');
const { Http2ServerSession, OUR_DEFAULTS, strictSingleValueFields, checkSettings,
  validateRemoteCustomSettings, validateConnectionWindowSize,
  validateCreditUpdateThreshold } = require('./Http2ServerSession');
const { onServerStream, Http2ServerRequest, Http2ServerResponse, describeType } = require('./compat');
const { resolveSlab } = require('../socket-read');

const kCompat = Symbol('h2lean.compatListener');
// Transport's own close/on, captured before the shared API overrides them: net.Server and
// tls.Server are unrelated base classes, JS has single inheritance, so shared behaviour is
// mixed onto the prototype as node's core does, with overridden methods kept by symbol.
const kTransportClose = Symbol('h2lean.transportClose');
const kTransportOn = Symbol('h2lean.transportOn');

function notImplemented(what) {
  const err = new Error(`h2lean v1 does not implement ${what}`);
  err.code = 'ERR_H2LEAN_NOT_IMPLEMENTED';
  return err;
}

// node's initializeOptions (internal/http2/core.js) validates these with validateUint32,
// synchronously, at creation. node 22 used the bare name and "argument" for a wrong type;
// 24+ says "options.<name>" and "property". h2lean keeps pinned v26.12.1 wording on every
// major: wording tied to the running binary would move h2lean's own expectation, which the
// differential suite fixes (test/node-version.js).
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
  // node's initializeOptions opens with assertIsObject(options, 'options') before copying
  // the bag. Undefined = no options, valid; everything else not a plain object is refused,
  // as performServerHandshake does.
  if (options !== undefined &&
      (options === null || typeof options !== 'object' || Array.isArray(options))) {
    const err = new TypeError(
      `The "options" argument must be of type object. Received ${describeType(options)}`);
    err.code = 'ERR_INVALID_ARG_TYPE';
    throw err;
  }
  // node's initializeOptions works on its own copy -- never writes back to the caller --
  // and validateSessionOptions copies remoteCustomSettings ([...remoteCustomSettings]). Both
  // observable: mutating the caller's array after createServer leaves later sessions
  // untouched; handing the session the original reference made the next session throw on the
  // pushed entry.
  const opts = { ...(options || {}) };
  // assertIsObject(options.settings, 'options.settings') is node's next initializeOptions
  // check; it runs before anything reads the settings bag.
  if (opts.settings !== undefined &&
      (opts.settings === null || typeof opts.settings !== 'object' || Array.isArray(opts.settings))) {
    const err = new TypeError(
      `The "options.settings" property must be of type object. Received ${describeType(opts.settings)}`);
    err.code = 'ERR_INVALID_ARG_TYPE';
    throw err;
  }
  validateRemoteCustomSettings(opts);
  // maxHeaderSize is node's deprecated alias of maxHeaderListSize and wins when both are
  // given (submissionValues, lib/server/Http2ServerSession.js). Apply at creation too, so
  // initial SETTINGS and the inbound guard see it.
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
  // node's validateSessionOptions runs these two after remoteCustomSettings; a server with
  // two invalid options fails on the field node reports first.
  const strict = strictSingleValueFields(opts);
  validateConnectionWindowSize(opts);
  validateCreditUpdateThreshold(opts);
  // Last two initializeOptions checks, after validateSessionOptions. Numbers unchanged; they
  // still ride to sessions and bound per-session work. Only the creation-time refusal is new.
  validateCreateUint32(opts.maxSessionInvalidFrames, 'options.maxSessionInvalidFrames');
  validateCreateUint32(opts.maxSessionRejectedStreams, 'options.maxSessionRejectedStreams');
  server._sessionOptions = {
    stagingPool: server._stagingPool,
    // Default on; `false` keeps the allocate-per-batch behaviour of the pool opt-out.
    reuseBuffers: opts.reuseBuffers !== false,
    settings: server._settings,
    // Which values the application asked for. `_settings` is what the session guards read; this
    // list is what the peer is told -- deliberately not the same object: node advertises only
    // what was set (empty SETTINGS with no options), and an advertised number decides how hard
    // peers drive the connection. See Http2ServerSession._advertised.
    advertised: Object.keys(initialSettings),
    // No copy to opt out of: DATA reaches the application either as a view of the socket read
    // or a buffer built for that frame alone; both stay readable while the application holds them.
    shapeCache: opts.shapeCache !== false,
    // Opt-in: req.headers frozen, one object per distinct header block. Off by default: node
    // lets the application write into headers.
    shareHeaders: opts.shareHeaders === true,
    // Session-level opt-out of the eager sentHeaders snapshot: true folds every header form
    // into a view at the getter, as h2lean used to. Default false matches node for the only
    // mutable form: respond() snapshots an unfrozen object map. Frozen maps and arrays stay
    // lazy on both (a frozen map cannot change; node folds arrays at the getter).
    lazySentHeaders: opts.lazySentHeaders === true,
    // Opt-in: read every accepted socket into ONE server-wide slab, hand streams borrowed
    // views. Resolved here once: true and a positive integer allocate one buffer; a caller
    // Buffer is used as-is; null keeps node's stable per-read buffers. The session installs the
    // adapter; streams inherit the borrow policy and may opt out before first DATA.
    // performServerHandshake resolves its own option.
    ephemeralBuffers: resolveSlab(opts.ephemeralBuffers),
    // Validated here at createServer, where node's validateSessionOptions runs; the value also
    // rides to each session, whose constructor re-checks it.
    strictSingleValueFields: strict,
    // node's strictFieldWhitespaceValidation (internal/http2/util.js option slot 12): only an
    // explicit boolean false relaxes receive-side whitespace checks; every other value keeps
    // them on. Raw through; the session resolves it once.
    strictFieldWhitespaceValidation: opts.strictFieldWhitespaceValidation,
    // Outbound header-block bound. node does not validate it -- updateOptionsBuffer
    // (internal/http2/util.js) tests `typeof === 'number'` alone -- so it rides raw and the
    // session constructor applies the same test and coercion.
    maxSendHeaderBlockLength: opts.maxSendHeaderBlockLength,
    // Rides raw: the session resolves undefined (default, node's own process.nextTick), true
    // (the shared pump of lib/fast-tick.js) and false alike; H2LEAN_BATCH_TICKS=1 fills
    // undefined only.
    batchNextTick: opts.batchNextTick,
    // Resolved once by the session (undefined = node's own setImmediate, true = the shared
    // pump of lib/fast-immediate.js), like batchNextTick but independently;
    // H2LEAN_BATCH_IMMEDIATES=1 fills undefined only.
    batchImmediates: opts.batchImmediates,
    // Ceiling of the per-session outbound staging batch. Rides raw; the session constructor
    // resolves it (default MAX_OUT_BATCH, floor 16384). See the header bullet above.
    maxOutBatch: opts.maxOutBatch,
    // `origins`: each session sends one ORIGIN frame at connect. node only when it is an array
    // (core.js setupHandle); rides unvalidated, Http2ServerSession._start applies the same
    // Array.isArray test.
    origins: opts.origins,
    // Unbounded-work-per-peer guards: ride through raw, resolved in the session constructor.
    maxOutstandingPings: opts.maxOutstandingPings,
    maxOutstandingSettings: opts.maxOutstandingSettings,
    maxSessionInvalidFrames: opts.maxSessionInvalidFrames,
    maxSessionRejectedStreams: opts.maxSessionRejectedStreams,
    // Inbound header-pair cap: node passes it raw to C++, which clamps to at least four fields;
    // the session applies the same bound.
    maxHeaderListPairs: opts.maxHeaderListPairs,
    // maxSettings bounds entries in one inbound SETTINGS frame. node reads it without
    // creation-time validation: a finite number clamps to at least 1, anything else keeps the
    // 32-entry default (live node with 0, 1, 1.5, NaN, Infinity and a string). Session applies
    // the bound per connection.
    maxSettings: opts.maxSettings,
    // Connection-level receive window (not the per-stream SETTINGS value): validated above at
    // createServer, applied to the session and announced with one WINDOW_UPDATE(stream 0) when
    // it exceeds the default.
    connectionWindowSize: opts.connectionWindowSize,
    // h2lean-only: fraction of each live receive window that triggers an inbound credit
    // update (undefined = 0.5, node's half-window cadence; 1 = full-window updates).
    creditUpdateThreshold: opts.creditUpdateThreshold,
    // maxSessionMemory in decimal MB (node multiplies by 1e6 in C++) and paddingStrategy ride
    // raw: util.js only tests `typeof === 'number'` for each; the session applies the same
    // test, Math.max(1, ...) for the budget, and the C++ switch's
    // "anything but 0/1/2 is unpadded" rule for the strategy.
    maxSessionMemory: opts.maxSessionMemory,
    paddingStrategy: opts.paddingStrategy,
    // Validated and copied above, where node's initializeOptions runs validateSessionOptions
    // synchronously at createServer. Per-entry checks wait for the session constructor
    // (setupHandle), where node runs them per connection and a refused value throws uncaught at
    // accept.
    remoteCustomSettings: opts.remoteCustomSettings
  };
  server._sessions = new Set();
  // node's setupCompat passes the caller's Http2ServerRequest/Response subclasses into
  // compat, so the handler receives those objects, not the built-ins. Keep them on the server;
  // onServerStream picks them up at construction without changing when objects are created.
  server._http2ServerRequest = opts.Http2ServerRequest;
  server._http2ServerResponse = opts.Http2ServerResponse;
  // node's Http2Server constructor (internal/http2/core.js) sets `this.timeout = 0` before
  // option handling: a fresh server has that own enumerable data property; setTimeout(msecs)
  // overwrites it with the raw value. No timeout getter -- live node: 0 fresh, 500 after
  // setTimeout(500), 0 after setTimeout(0).
  server.timeout = 0;
  server[kCompat] = null;
  // node arms compat through a newListener hook (setupCompat, internal/http2/core.js), not by
  // wrapping registration methods, so on()/once()/addListener() all count. Same hook arms the
  // 'stream' bridge the direct compat delivery depends on knowing about.
  server.on('newListener', (event) => {
    if (event === 'request') {
      server._setupCompat();
    } else if (event === 'stream') {
      server._setupStreamBridge();
    }
  });
  // node validates this as uint32, default 10000 (initializeOptions, core.js). Type checked
  // before range: a Date is ERR_INVALID_ARG_TYPE, not the old hand-rolled RangeError.
  validateCreateUint32(opts.unknownProtocolTimeout, 'options.unknownProtocolTimeout');
  server._sessionOptions.unknownProtocolTimeout = opts.unknownProtocolTimeout ?? 10000;
  // allowHTTP1 has nothing to negotiate on a plain socket (no ALPN; branch unreachable -- same
  // reason node's cleartext server ignores it); http1Options is accepted so a bag built for
  // node keeps working. Live HTTP/1 machinery is built in initHttp1Fallback when allowHTTP1 is set.
  server._http1 = null;
}

// Turns an accepted socket -- plain or already decrypted -- into a session.
function attachSession(server, socket) {
  // A transport refusal must precede protocol attach: a socket the application
  // already destroyed carries no session. node v26.15.0 serves no requests on it
  // (measured with a destroyed socket holding the peer's frames), while attaching
  // here used to deliver them all. Both secureConnection branches reach this point.
  if (socket.destroyed) {
    return;
  }
  const session = new Http2ServerSession(socket, server._sessionOptions);
  session.server = server;
  server._sessions.add(session);
  // node's connectionListener (internal/http2/core.js) arms sessions accepted while
  // server.timeout is set: `if (this.timeout) session.setTimeout(this.timeout, sessionOnTimeout)`.
  // sessionOnTimeout emits on the SERVER (`server.emit('timeout', this)`) and destroys the
  // session with no listener ("No error code, just things down"). Live node with
  // setTimeout(500) before listen: one server 'timeout' after 500 ms idle with a listener,
  // teardown without. Later server.setTimeout does NOT arm existing sessions (accept path
  // only), pinned by test/idle-timeout.test.js. session.setTimeout() = node's
  // setStreamTimeout: silence counts, every read refreshes, setTimeout(0) disarms.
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
  // session->server 'stream' bridge plus the compat delivery decision. One shape per session:
  // with 'stream' listeners the session emits the built object and compat rides the server's
  // 'stream' event behind the bridge (node's listener order); without them it calls compat
  // directly with the stable field list, so the request is born at first req.headers read, not
  // frame decode (item 49).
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

  // node instantiates compat req/res only when asked: a 'stream' handler never pays for two
  // objects per request. First 'request' listener arms it via node's newListener hook
  // (setupCompat, internal/http2/core.js).
  proto._setupCompat = function () {
    if (this[kCompat] !== null) {
      return this;
    }
    this[kCompat] = onServerStream.bind(this);
    this._sessionOptions.compat = true;
    // Both delivery shapes need the raw field list: the chain hands it as the fourth 'stream'
    // arg, the direct call builds from it. A session with the 'stream' bridge keeps compat on
    // the server's 'stream' event; the rest take the direct call.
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

  // Bridge for the application's own 'stream' listeners on sessions already existing (new
  // sessions take it at accept). Arming also moves direct-compat sessions onto the chain, so
  // server 'stream' listener order is node's however the registrations interleave.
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
    // node's close() = ReflectApply(NETServer.prototype.close, ...) then closeAllSessions
    // (internal/http2/core): the listening socket goes immediately, its callback is
    // net.Server's. Waiting for the session set to empty was ours and made close(cb) a promise
    // a session that cannot drain never keeps -- 'close' then depended on every connection.
    // With HTTP/1 fallback node also runs httpServerPreClose(); the equivalent here shuts idle
    // keep-alive sockets and lets active responses finish (closeHttp1()).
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

  // node's setTimeout (internal/http2/core.js) only records `this.timeout = msecs` (the field
  // net.Server uses) and attaches the callback; it does NOT arm existing sessions. Arming is
  // in accept: connectionListener gives sessions accepted while timeout is set a setTimeout
  // callback that reports to the server and tears the session down with no 'timeout' listener
  // (attachSession's onSessionTimeout). setTimeout(300) after connection changes nothing,
  // pinned by test/idle-timeout.test.js.
  proto.setTimeout = function (msecs, cb) {
    this.timeout = msecs;
    if (cb !== undefined) {
      if (typeof cb !== 'function') {
        // node's setTimeout validates via validateFunction with the standard ERR_INVALID_ARG_TYPE
        // message, including node's received-value wording.
        const err = new TypeError(
          `The "callback" argument must be of type function. Received ${describeType(cb)}`);
        err.code = 'ERR_INVALID_ARG_TYPE';
        throw err;
      }
      this.on('timeout', cb);
    }
    return this;
  };

  // node's updateSettings (internal/http2/core.js) runs assertIsObject + validateSettings and
  // merges shallowly into the server's settings -- it does not walk live sessions. Wire: after
  // updateSettings({maxConcurrentStreams: 7}) the next connection gets SETTINGS(3)=7, an
  // established session keeps its values. checkSettings carries customSettings checks; merged
  // customs reach the next session's submission, where packer checks throw at accept as
  // node's setupHandle does.
  proto.updateSettings = function (settings) {
    checkSettings(settings);
    this._settings = { ...this._settings, ...settings };
    this._sessionOptions.settings = this._settings;
    // Merged values become promises to the next peer, so they join the advertisement; the set is
    // the next session's initial-frame membership, entries in ascending setting-id order
    // (measured on node, submissionValues in lib/server/Http2ServerSession.js).
    this._sessionOptions.advertised = [...new Set(
      [...this._sessionOptions.advertised, ...Object.keys(settings)])];
    // node's updateSettings() has no return statement.
  };
}

class Http2Server extends net.Server {
  constructor(options) {
    // node passes the option bag to net.Server, which stores allowHalfOpen and copies it to
    // every accepted socket (internal/net.js).
    super(options || {});
    initHttp2Server(this, options);
    this.on('connection', (socket) => attachSession(this, socket));
  }
}

// node's h2s fixes ALPN like initializeTLSOptions (core.js): ['h2'], plus 'http/1.1' when
// allowHTTP1; an options.ALPNCallback keeps the application's list out of reach. A peer
// offering only http/1.1 without allowHTTP1 is refused by the handshake itself, TLS alert
// no_application_protocol, not after it. The secureConnection check stays as the guard for
// contexts installed later via setSecureContext().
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

// HTTP/1 connection events an application registers on the h2 server. node serves both from
// ONE emitter (http's _connectionListener bound to Http2SecureServer), so one listener sees
// both; the mirror makes one 'request' handler keep working where fallback lives on an
// embedded server.
const HTTP1_MIRROR = new Set([
  'request', 'checkContinue', 'checkExpectation', 'upgrade', 'connect', 'clientError'
]);

// Http2SecureServer calls storeHTTPOptions() with { ...options, ...options.http1Options }
// (internal/http2/core.js), and storeHTTPOptions() (internal/http/server.js) reads exactly
// these names from that bag. Carry the top-level ones into the embedded http.Server so its
// constructor validates them with node's own codes and wording -- including the
// httpValidation/insecureHTTPParser conflict -- instead of a hand-written validator.
// http1Options wins, as in node's merge order.
const HTTP1_STORED_FIELDS = [
  'IncomingMessage', 'ServerResponse', 'maxHeaderSize', 'optimizeEmptyRequests',
  'insecureHTTPParser', 'httpValidation', 'requestTimeout', 'headersTimeout',
  'keepAliveTimeout', 'keepAliveTimeoutBuffer', 'connectionsCheckingInterval',
  'requireHostHeader', 'joinDuplicateHeaders', 'rejectNonStandardBodyWrites',
  'shouldUpgradeCallback'
];

// node's fallback is a mixin: _http_server's storeHTTPOptions() writes HTTP/1 options into
// private fields of Http2SecureServer -- no second server object or listener list. Those
// symbols are unreachable from node:http, so here it is a real http.Server that never
// listens, fed ALPN-handoff sockets. The mirror tracks removals; removeAllListeners fires
// neither hook, the one seam it cannot follow (header). The embedded server never holds a
// listening socket: its connections are fed by hand and its connections-checking interval
// is started from the h2 server's own 'listening' event.
function initHttp1Fallback(server, opts) {
  const http = require('node:http');
  // DEP0202 (doc/api/deprecations.md): the top-level Http1IncomingMessage/Http1ServerResponse
  // names migrate into http1Options.
  const http1Options = { ...(opts.http1Options || {}) };
  if (opts.Http1IncomingMessage !== undefined && http1Options.IncomingMessage === undefined) {
    http1Options.IncomingMessage = opts.Http1IncomingMessage;
  }
  if (opts.Http1ServerResponse !== undefined && http1Options.ServerResponse === undefined) {
    http1Options.ServerResponse = opts.Http1ServerResponse;
  }
  for (const field of HTTP1_STORED_FIELDS) {
    if (opts[field] !== undefined && http1Options[field] === undefined) {
      http1Options[field] = opts[field];
    }
  }
  server._http1 = new http.Server(http1Options);
  // node's constructor replaces shouldUpgradeCallback with its listenerCount check right
  // after storeHTTPOptions() validates it (internal/http2/core.js). The embedded server
  // would otherwise keep a caller's callback and let it decide HTTP/1 upgrades.
  if (http1Options.shouldUpgradeCallback !== undefined) {
    server._http1.shouldUpgradeCallback = function () {
      return this.listenerCount('upgrade') > 0;
    };
  }
  // node's storeHTTPOptions() writes keepAliveTimeout onto the h2 server itself,
  // and HTTP/1 reads that field live while preparing each response. The fallback
  // here is a separate server, so proxy the field once: an assignment after
  // creation must change what the HTTP/1 side uses, not just our own property.
  Object.defineProperty(server, 'keepAliveTimeout', {
    get() {
      return this._http1.keepAliveTimeout;
    },
    set(value) {
      this._http1.keepAliveTimeout = value;
    },
    configurable: true,
    enumerable: true
  });
  // node keeps headersTimeout/requestTimeout on the h2 server too, and its checker reads
  // them live on every tick. The embedded server is the checker's receiver here, so proxy
  // both fields as well; without this an assignment after creation is invisible to HTTP/1.
  for (const field of ['headersTimeout', 'requestTimeout']) {
    Object.defineProperty(server, field, {
      get() {
        return this._http1[field];
      },
      set(value) {
        this._http1[field] = value;
      },
      configurable: true,
      enumerable: true
    });
  }
  // http.Server arms checkConnections() on 'listening'; the embedded server never listens,
  // so forward the h2 server's event once the port is open. The checker reads the proxied
  // fields, so it applies creation-time values and later assignments alike.
  server.on('listening', () => server._http1.emit('listening'));
  server._http1Sockets = new Set();
  server._http1Active = 0;
  server._http1Closing = false;
  server.on('newListener', (event, listener) => {
    if (HTTP1_MIRROR.has(event)) {
      server._http1.on(event, listener);
    }
  });
  server.on('removeListener', (event, listener) => {
    // Other half of the mirror: node serves both protocols from ONE listener list, so removing
    // from the server removes from HTTP/1 too. A once listener's self-removal passes here and
    // drops the inert wrapper. removeAllListeners fires neither hook -- the seam the mirror
    // cannot follow (header).
    if (HTTP1_MIRROR.has(event)) {
      server._http1.removeListener(event, listener);
    }
  });
  // Per-socket activity, so close() can tell an idle keep-alive socket (destroy it, as
  // closeIdleConnections does on node) from one with a response in flight.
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

// Public-API equivalent of node's httpServerPreClose(): idle keep-alive sockets go at once,
// in-flight responses finish, then their sockets go too. node's mixin waits through
// net.Server's connection bookkeeping -- exactly what the embedded model cannot reach.
function closeHttp1(server) {
  server._http1Closing = true;
  // httpServerPreClose() clears the connections-checking interval; calling the embedded
  // server's close runs that path even though it never held a listening socket (the
  // callback absorbs ERR_SERVER_NOT_RUNNING).
  server._http1.close(() => {});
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
  // core.js connectionListener: with no listener the socket is told, in a format it might
  // understand, why it got nothing; an unref'd timer bounds how long a peer that never closes
  // can hold it.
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
    // TLS may default a missing/null options bag, but initHttp2Server must see the caller's raw
    // argument: node's initializeOptions refuses null itself.
    initHttp2Server(this, options);
    // node's onErrorSecureServerSession (internal/http2/core.js, in the Http2SecureServer
    // constructor): tls.Server emits 'tlsClientError' (err, tlsSocket) -- onSocketTLSError for a
    // failed handshake, synthesized ConnResetException('socket hang up') from onSocketClose when
    // the client disconnects before handshake -- and the secure server re-emits 'clientError'
    // (err, socket), destroying the socket with the error when nothing listens. h2lean inherits
    // 'tlsClientError'; this bridge was missing.
    this.on('tlsClientError', (err, socket) => {
      if (!this.emit('clientError', err, socket)) {
        socket.destroy(err);
      }
    });
    if (opts.allowHTTP1 === true) {
      initHttp1Fallback(this, opts);
    }
    this.on('secureConnection', (socket) => {
      // node's connectionListener (core.js): 'h2' negotiated becomes a session; 'http/1.1' or no
      // ALPN (NOT h2 prior knowledge, whatever an older comment claimed) goes to the HTTP/1
      // fallback with allowHTTP1, else 'unknownProtocol' with 403 when nobody listens. Live node
      // 26: no-ALPN HTTP/1.1 is served under allowHTTP1, gets 403 without it.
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
        // node's connectionListener (core.js) only diverts ALPN false and 'http/1.1'; every other
        // negotiated protocol still becomes a session, announced with the server's 'session' event
        // before the application's own 'secureConnection' listener. Destroying here used to drop
        // that event for an ALPNCallback picking 'a'.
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

// node's createSecureServer takes the tls.Server options (key, cert, ca, ...) and hands the
// rest to the same machinery as the cleartext server.
function createSecureServer(options, onRequestHandler) {
  // node's createSecureServer has no function-as-first-argument shorthand: only cleartext
  // createServer treats a lone function as the request listener. Passing one here throws
  // ERR_INVALID_ARG_TYPE, so the raw argument must reach initHttp2Server unchanged.
  const server = new Http2SecureServer(options);
  if (typeof onRequestHandler === 'function') {
    server._setupCompat();
    server.on('request', onRequestHandler);
  }
  return server;
}

// node's performServerHandshake (core.js): initializeOptions(options), then a
// ServerHttp2Session with NO server object over a caller-held socket (usually a TLSSocket
// negotiated 'h2' on an https server, or a plain net.Socket for h2c). node does NOT check
// alpnProtocol here (the caller's verdict), neither do we; a still-connecting socket is
// waited for by the constructor. Implemented options validated as initializeOptions does
// (remoteCustomSettings here, synchronously); the session constructor runs per-entry checks
// and the packer unguarded, where node's setupHandle throw escapes. origins rides raw
// (h2lean implements it but sends no server-level ORIGIN frame). Unbounded-work guards
// (maxSessionInvalidFrames, maxSessionRejectedStreams, maxOutstandingPings, maxSettings)
// ride raw; connectionWindowSize is validated here. maxOutBatch rides raw the same way
// (h2lean-only; the session constructor applies the default and the floor). The one
// surface difference (node's
// JSStreamSocket wrap of a generic Duplex, so 'connect's 2nd arg differs) is in the header.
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
  validateCreditUpdateThreshold(opts);
  // One session here, so resolving the slab once is the same as per-session.
  opts.ephemeralBuffers = resolveSlab(opts.ephemeralBuffers);
  // opts.settings carries only what the application asked for; `_advertised` defaults to
  // Object.keys(opts.settings), so the first SETTINGS frame advertises exactly those, empty
  // when nothing was asked, as node's. No server means no compat: the session emits 'stream',
  // never 'request'.
  return new Http2ServerSession(socket, opts);
}

// node's routing for an async listener rejection with EventEmitter captureRejections on
// (Http2Server.prototype[captureRejectionSymbol], internal/http2/core.js:3608), both
// transports: a 'stream' rejection destroys the stream once it responded, else answers 500;
// a 'request' rejection strips handler-set headers and answers 500 with the status text, or
// destroys the response once under way.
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

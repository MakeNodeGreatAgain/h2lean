// HTTP/2 client connection state machine (h2c and h2s). Mirror of lib/server/Http2ServerSession.js.
// Server file hard-locked to role: reads client preface (session.js:771), refuses even ids
// (session.js:968). Client does the inverse: WRITES preface, opens ODD ids, parses `:status`
// not `:method`, obeys peer SETTINGS not its own limits, returns stream credit for bytes
// consumed not grants from its window. Second state machine
// extending lib/Http2Session.js, not a `role` flag on the first.
// JS-visible surface: node internal/http2/core.js connect(), ClientHttp2Session.request()
// (defaults + endStream = isPayloadMeaningless(method)), ClientHttp2Stream (a Duplex).
// Measured off node v26.12.1 in the same session.
// Frame parsed in place, straddling frame kept as views delivered in the producing read:
// #17 in OPTIMIZATION.md. DATA payload reaches the app that way, as node does
// (tools/probe-chunking.js measures both); header block decoded from views
// (lib/hpack.js decodePieces). Padded DATA no copy -- views are not the payload
// (RFC 9113 6.1: first octet pad length, last ones padding), each read emits its data slice.
// One staging buffer per batch, one write (or one corked writev for body by reference above
// BODY_MIN): #15 in OPTIMIZATION.md. Credit release has its own coalescing buffer
// (_windowUpdate), flushed once per read batch (_creditRecv). Default (0.5) matches
// node's alternating 32768/32767 half-window pairs; `creditUpdateThreshold: 1` opts into
// full-window updates (one update per window, #32).
// Deliberate differences from server: connection credit returns as bytes reach the readable
// (once pushed off the wire, the connection's share is owed), while stream credit leaves only
// when the app consumes -- an unread stream stalls its peer instead of the whole connection
// (measured node v26.15.0); body never deferred for lack of queue room
// (staging bound caps what one connection can hold).
// Fatal inbound frame: GOAWAY flushed out of staging before socket close (_fatal; server same,
// lib/server/Http2ServerSession.js _fatal -> sendGoaway -> _flush) and ERR_HTTP2_ERROR on stream
// and session. Measured node v26.12.1: tools/probe-client-pad-bad.js (malformed padded DATA),
// tools/probe-client-hdr-pad.js (padded HEADERS). First GOAWAY only: _fatal marks terminal so
// destroy() skips both its own goodbye and the N-1 RST_STREAMs (core.js:1256-1282, 2595);
// close()/goaway() still let a later destroy() send a second (DIVERGENCES.md entry 2).
// Padded-frame rules ported from server (lib/server/Http2ServerSession.js _headersPrefix,
// _onDataFrame): padded HEADERS whose padding does not fit = connection error PROTOCOL_ERROR
// (RFC 9113 6.2: "If the length of the padding is the length of the frame payload or greater"),
// and so is a padded frame with no payload -- no pad-length octet (_beginHeaders refuses both).
// DATA rule RFC 9113 6.1, measured tools/probe-client-pad-bad.js (_onDataFrame). Response
// pseudo-header rules checked in _refuseHeaders before app sees object: a response without
// exactly one :status, a request-only pseudo on response, pseudo in trailer block (RFC 9113
// 8.1) -- all per-stream: ERR_HTTP2_STREAM_ERROR, RST_STREAM(PROTOCOL_ERROR), session stays up
// (measured, tools/probe-client-status.js; closes the empty-block divergence). :status 101
// refuses at the same point (nghttp2_http.c http_response_on_header), as does a 1xx carrying
// END_STREAM (nghttp2_http_on_remote_end_stream, after EXPECT_FINAL_RESPONSE is set).
//
// Stream leaves _streams only when Duplex closes (_trackClose), as node removes it from
// state.streams only in destroy path (core.js:2531). END_STREAM ends wire half, not stream:
// a request whose writable was never ended, or whose response body is buffered unread, stays
// reachable so a later RST reaches onStreamClose (core.js:607) -- aborted/finish/close with
// rstCode 0 on NO_ERROR reset, or deferred close once body consumed. _dropStream's `keep` is
// that half-closed state; its bookkeeping is what graceful close needs. Measured
// tools/probe-client-unfinished-post.js, pinned test/client/client-rst.test.js.
//
// settings() and initial submission take customSettings, node-shaped, measured live node 26
// client vs raw frame-decoding peer (test/custom-settings.test.js): entries below flags slot
// fold into the named setting at node's enum index (custom id 4 = enum MAX_CONCURRENT_STREAMS,
// wire id 3), rest rides custom section, packer checks (id/value ranges, ten-entry cap,
// non-number value skipped) run where node's run, section accumulates into the view
// localSettings.customSettings reports at submit, before ACK moves named values. Two diffs:
// nghttp2 refuses to SUBMIT a frame whose folded values it deems invalid -- custom id 1 other
// than 0/1 (ENABLE_PUSH), id 2 above 2**31-1 (INITIAL_WINDOW_SIZE), id 6 other than 0/1
// (ENABLE_CONNECT_PROTOCOL) -- node dies with native abort; h2lean has no C layer, sends frame.
// localSettings readable before socket connects: node answers {} while connecting, h2lean the
// option bag's values; custom view appears at setup call here as node's does at its setup call.
//
// Standard-object path -- argument checks, id-ordered payload, (null, localSettings, duration)
// callback, 'localSettings' event, 'connect' deferral, ten-pending-ACK limit -- node's, measured
// live node 26 client vs raw peer; server settings() submits only current call's entries too
// (lib/server/Http2ServerSession.js, two calls produced 5=32768 then 3=5), pinned
// test/settings-validation.test.js.
//
// destroy()/inbound-GOAWAY/closed-flag/GOAWAY-refusal shapes are node's; details and C++ caveats
// at destroy(), goaway(), _onGoaway below, pinned by
// test/client/client-destroy-goaway.test.js and test/client/client-goaway-inbound.test.js.
// destroy() sends GOAWAY(last=0, code) then N-1 RST_STREAM; inbound NO_ERROR GOAWAY begins the
// graceful close, a non-zero one destroys at once with ERR_HTTP2_SESSION_ERROR(code) and answers
// GOAWAY(NO_ERROR); a NO_ERROR mark below the open ids refuses odd streams above it with
// NGHTTP2_REFUSED_STREAM (rstCode 7, ERR_HTTP2_STREAM_ERROR, no session error), a mark above
// refuses nothing. Only close() sets closed (core.js:1657); goaway() and destroy() never do.
'use strict';

// Consecutive content-memo misses before the comparison is disabled for the session.
const MEMO_MISS_LIMIT = 4;

const { EventEmitter } = require('node:events');
const tls = require('node:tls');
const { deprecate } = require('node:util');
const f = require('../frames');
const { Decoder, Encoder, HPackError } = require('../hpack');
const { isFieldName, lowerName, neverNames, sensitiveList, illegalConnectionField,
  OUTBOUND_SINGLE_VALUE_FIELDS, filterFieldValues,
  KSensitiveHeaders } = require('../headers');
const { Http2ClientStream, AbortError } = require('./Http2ClientStream');
const { streamErrorOf, nghttpError } = require('../Http2Stream');
const { pieceConcat } = require('../pieces');
const { isPrimitive } = require('../utils');
const { attachRead } = require('../socket-read');
const { isolateAppCallback } = require('../Readable');
// Settings tables, defaults, buffer-path constants live in lib/Http2Session.js, shared with
// server so both halves never disagree on a SETTINGS id, what node advertises, or the
// copy/reference break-even.
const {
  OUR_DEFAULTS, ID_BY_SETTING,
  MAX_SHAPES, PRIORITY_SPECLEN,
  SHAPE_BLOCK, Http2Session, kBoundSession,
  urlOrigin, parseAltSvc, parseOrigins, received,
  extError,
  pingCancelled, checkSettings, buildSubmission, submissionValues,
  checkRemoteCustomEntries, FLAT, MAX_SETTINGS_ENTRIES, MAX_CONTINUATIONS,
  MAX_STAGE_POOL, TOO_MANY_INVALID_FRAMES, kOwnedHead,
  walkStagedFrames, purgeableType, purgePlan, DEFAULT_WINDOW,
  DEFAULT_MAX_SESSION_MEMORY,
  NGHTTP2_ERR_FLOODED, ACK_FLOOD_MSG
} = require('../Http2Session');

const {
  DATA, HEADERS, PRIORITY, RST_STREAM, SETTINGS, PUSH_PROMISE, PING, GOAWAY,
  WINDOW_UPDATE, CONTINUATION, ALTSVC, ORIGIN,
  F_END_STREAM, F_ACK, F_END_HEADERS, F_PADDED,
  NO_ERROR, PROTOCOL_ERROR, INTERNAL_ERROR, FLOW_CONTROL_ERROR, FRAME_SIZE_ERROR, STREAM_CLOSED,
  COMPRESSION_ERROR, CANCEL, REFUSED_STREAM,
  ENHANCE_YOUR_CALM,
  HEADER_LEN, PREFACE, PREFACE_LEN, writeHeader
} = f;

// SETTINGS-pending, invalid-frame, window defaults live in lib/Http2Session.js. nghttp2
// refuses a SETTINGS submit once ten frames await an ACK; node destroys (core.js
// submitSettings: false from handle.settings() -> destroy(ERR_HTTP2_MAX_PENDING_SETTINGS_ACK)).
// Measured live node 26 client vs non-ACKing peer: first SETTINGS + nine settings() calls =
// ten frames, tenth submits nothing and destroys; next call throws ERR_HTTP2_INVALID_SESSION.

// Field-name checks imported from server, not restated: isFieldName caches names known
// legal (lib/headers.js): #7 in OPTIMIZATION.md.

// node's kNoPayloadMethods (internal/http2/util.js) is exactly DELETE, GET, HEAD. CONNECT
// keeps writable open for the tunnel; trailing CONNECT on END_STREAM stopped peer 'connect'
// (test/upstream/client-connection-tunnelling). OPTIONS and TRACE not in node's set -- a body
// on them is legal and must stay open.
function payloadMeaningless(method) {
  return method === 'GET' || method === 'HEAD' || method === 'DELETE';
}

// assertIsObject + validateSettings live in lib/Http2Session.js as checkSettings, beside
// checkPing: settings() and ping() are node Http2Session methods, both halves take both
// validators from one place.

// request() fills ':method' from this when the application did not supply one. Hoisted for
// reuse, not speed: V8 interns literals.
const DEFAULT_METHOD = 'GET';

// node's request() deprecates priority `weight` with DEP0194 (internal/http2/core.js
// setAndValidatePriorityOptions). Module-level util.deprecate shares node's process-wide
// codesWarned: warning fires once across sessions.
const deprecateWeight = deprecate(() => {},
  'Priority signaling has been deprecated as of RFC 9113.', 'DEP0194');

// Estimate _encodeRequest just computed, read by its caller right after -- result-slot shape
// of lib/frames.js and lib/headers.js: no allocation per block. Only _encodeRequest writes it.
let sentBound = 0;

// Frozen identity block-cache eligibility. Freezing the owner does not freeze
// its sensitiveHeaders array: a later mutation changes the never-indexed lines,
// so those objects must re-encode on every request (node re-reads the list per
// block). Same exclusion as _memoLookup and the server's hdr.prepare().
function blockCacheable(hp) {
  return hp !== undefined && hp !== null && typeof hp === 'object'
    && hp[KSensitiveHeaders] === undefined;
}

class Http2ClientSession extends Http2Session {
  constructor(socket, options, scheme, authority) {
    super(socket, options);
    const opts = options || {};
    // _setup reads this at the setup call -- connect event for a connecting socket,
    // constructor tail for a connected one -- where node's setupHandle re-runs settings()
    // (core.js binds setupHandle to whole options).
    this._opts = opts;
    this.type = 1; // NGHTTP2_SESSION_CLIENT
    this.connecting = true;
    // encrypted/alpnProtocol derived from socket once connected (_start), as node's setupHandle
    // fills them after 'secureConnect': before that node's getters read undefined.
    // maxOriginSetSize client-only, validated by connect(); server leaves it undefined so
    // ORIGIN frames over h2s accumulate unbounded.
    this._maxOriginSetSize = opts.maxOriginSetSize;
    // enablePush defaults true on client (node's initializeOptions sets
    // NGHTTP2_SETTINGS_ENABLE_PUSH=1 for clients; server's OUR_DEFAULTS has false -- server
    // does not receive pushes). Override via opts.settings.enablePush.
    // localSettings reports what nghttp2 has in effect, not what getDefaultSettings() prints:
    // live node 26 client reports maxHeaderListSize and maxHeaderSize 4294967295 where
    // getDefaultSettings() says 65535; getSettings() (internal/http2/util.js) emits the eight
    // keys in this order -- maxHeaderSize alias of maxHeaderListSize, enableConnectProtocol a
    // boolean, whether or not app named either. settings() callback hands this out: order and
    // numbers observable. Not a guard: client enforces no inbound header-list bound;
    // _advertised decides what is sent.
    this.localSettings = {
      headerTableSize: OUR_DEFAULTS.headerTableSize,
      enablePush: true,
      initialWindowSize: OUR_DEFAULTS.initialWindowSize,
      maxFrameSize: OUR_DEFAULTS.maxFrameSize,
      maxConcurrentStreams: OUR_DEFAULTS.maxConcurrentStreams,
      maxHeaderListSize: 4294967295,
      maxHeaderSize: 4294967295,
      enableConnectProtocol: false,
      ...opts.settings
    };
    // maxHeaderSize deprecated alias of maxHeaderListSize, wins whenever they differ
    // (updateSettingsBuffer); node warns at pack, here the setup call (_setup), so movement
    // stays silent. Client enforces no inbound header-list bound: nothing guard-coupled rides
    // on it.
    if (typeof opts.settings?.maxHeaderSize === 'number'
      && opts.settings.maxHeaderSize !== this.localSettings.maxHeaderListSize) {
      this.localSettings.maxHeaderListSize = opts.settings.maxHeaderSize;
    }
    this.localSettings.maxHeaderSize = this.localSettings.maxHeaderListSize;
    this._scheme = scheme || 'http';
    this._authority = authority || 'localhost';
    // Session-lifetime default origin for RFC 8336 stream origin (421 prunes it from
    // originSet). Rebuilt wherever _scheme or _authority is assigned (constructor only).
    this._defaultOrigin = `${this._scheme}://${this._authority}`;

    // Only what the app asked for is advertised (session.js _advertised: a number advertised
    // is one a peer plans around). Empty by default, node's usual client SETTINGS too.
    this._advertised = new Set((opts.advertised !== undefined
      ? opts.advertised : Object.keys(opts.settings || {}))
      .filter((k) => ID_BY_SETTING[k] !== undefined));

    this._nextSid = 1; // client owns odd ids
    // Highest even id promised by peer via PUSH_PROMISE. Silently ignores late frames for a
    // pushed stream the app destroyed (node same: session stays alive, measured v26.12.1).
    this._maxPushSid = 0;
    // node's maxReservedRemoteStreams connect option: cap on pushed streams still waiting
    // for response HEADERS (reserved(remote), RFC 9113). Default 200 and refusal --
    // RST_STREAM(CANCEL), no 'stream' event, no client error -- measured v26.12.1 with 500
    // silent pushes; nghttp2 owns the counter in node, count rebuilt from live streams here.
    this._maxReservedRemoteStreams = opts.maxReservedRemoteStreams === undefined
      ? 200 : opts.maxReservedRemoteStreams;
    // nghttp2 keeps one session-lifetime invalid-frame budget on client too (node_http2.cc:
    // invalid_frame_count_, default 1000). Counted class here: zero-length DATA without
    // END_STREAM; immediate protocol violations fatal on their own. Measured v26.12.1:
    // (limit+2)-th counted frame trips, valid frames never reset the count.
    this._invalidFrames = 0;
    // Streams whose wire life is still open. A stream that took END_STREAM stops counting
    // against peer's max_concurrent_streams once nghttp2 closes its C-side handle, even while
    // its Duplex finishes on the JS side. Id stays in _streams until 'close' (late RST can find
    // it), so concurrency uses this count, not the map's size.
    this._liveWire = 0;
    // Wire life over (_dropStream) but Duplex has not emitted 'close' -- an unread response
    // body keeps the readable half open. node counts a stream until destroyed, not until
    // END_STREAM (internal/http2/core.js kMaybeDestroy reads state.streams.size; stream leaves
    // that map in destroy path), so graceful close waits for these too. Without the wait the
    // session destroyed itself ahead of the stream's 'close' and orphaned it: event never fired
    // (measured live node: req end/close then session close; h2lean hung, stream alive
    // and unreachable).
    this._wireDone = new Set();
    this._outboundQueue = []; // requests waiting for a concurrency slot
    this._decoder = new Decoder(this.localSettings.headerTableSize);
    this._encoder = new Encoder(this.remoteSettings.headerTableSize,
      this.localSettings.headerTableSize);
    // Scratch for the duplicate half of that rule: one array per session, cleared per
    // request; node grows a fresh one per call (buildNgHeaderString): #36 in OPTIMIZATION.md.
    this._singlesSeen = [];

    // maxSessionMemory bounds response DATA held unread as a backstop: the stream window
    // already caps retention at default settings (credit leaves only on consumption), but an
    // operator can advertise windows larger than this budget. Same unit and clamp as the
    // server (node's decimal MB, Math.max(1, ...) x 1e6): _unreadBytes counts wire octets
    // parked in an unreadable buffer, the trip resets the stream and drops its charge.
    this._unreadBytes = 0;
    this._memLimit = typeof opts.maxSessionMemory === 'number'
      ? Math.max(1, opts.maxSessionMemory) * 1000000 : DEFAULT_MAX_SESSION_MEMORY;

    // Connection receive window, as node's nghttp2: a SIZE, not an availability. Unannounced
    // share is _connRecvUsed, so peer may still fill _connRecvWin - _connRecvUsed; a release
    // restores availability to _connRecvWin without growing the size. Size starts 65535:
    // SETTINGS_INITIAL_WINDOW_SIZE raises stream windows only, never the connection's
    // (RFC 9113 6.9.2), so nothing to take the smaller of -- see _creditRecv().
    // connectionWindowSize replaces it below.
    this._connRecvWin = DEFAULT_WINDOW;
    // Size `state.effectiveLocalWindowSize` reports and base of connection credit step:
    // CONNECTION window, not per-stream. node's getter reports connection window (measured
    // v26.14.0: settings.initialWindowSize 1048576 stays 65535; connectionWindowSize 1024
    // reports 1024). Stream window is localSettings.initialWindowSize; _creditRecv() reads it
    // directly for the stream step, so raising settings alone cannot inflate this.
    // setLocalWindowSize replaces the value; connection window itself never shrinks
    // (core.js:1457, measured v26.12.1).
    this._effectiveLocalWindowSize = DEFAULT_WINDOW;
    // node's connectionWindowSize option (IDX_OPTIONS_CONNECTION_WINDOW_SIZE,
    // internal/http2/util.js) is connection RECEIVE window, not send window: seeds the window
    // we maintain and the size the state getter reports; _start() grants peer the delta above
    // 65535 with one WINDOW_UPDATE(0). Node leaves per-stream windows
    // (SETTINGS_INITIAL_WINDOW_SIZE) and connection SEND window at defaults. connect() validates.
    if (opts.connectionWindowSize !== undefined) {
      // WINDOW_UPDATE cannot shrink a live window, so available connection credit starts
      // at the default even when the option (and effectiveLocalWindowSize size) is smaller.
      // Measured v26.12.1: with 1024, localWindowSize stays 65535 while
      // effectiveLocalWindowSize reports 1024.
      this._connRecvWin = Math.max(DEFAULT_WINDOW, opts.connectionWindowSize);
      this._effectiveLocalWindowSize = opts.connectionWindowSize;
    }
    // Streams that consumed credit since their last pass; _creditRecv() visits only these,
    // not every open stream (default 100): #19 in OPTIMIZATION.md.
    this._debt = [];
    // Credit pass writes every WINDOW_UPDATE due from one batch into this session-owned
    // buffer -- reused, never handed to app -- so batch costs one small write, not one
    // alloc + write per update.
    this._wuBuf = null;
    this._wuLen = 0;

    this._hdrEnd = false;
    // Non-zero while a PUSH_PROMISE block is assembled: the promised even stream id.
    // _finishHeaders routes to _processPushPromise when set.
    this._hdrPush = 0;

    // Bodies of requests whose HEADERS were staged this turn. _flush drains them so every
    // HEADERS of a burst precedes every DATA (see _flush).
    this._bodyQ = null;
    this._started = false;
    this._queuedReq = null; // requests made before 'connect'
    this._closeRequested = false; // close()/goaway asked to end once drained
    // Error destroy() was handed, and whether it owns pending 'close' emission. Fatal inbound
    // frame destroys with ERR_HTTP2_ERROR that must reach session 'error'; deferred emissions
    // below (_onSocketClose / _trackClose) are graceful peer-FIN only and must neither steal
    // destroy()'s error-carrying nextTick nor fire ahead of it (teardown order: stream error,
    // stream close, session error, session close -- test/client/client-fatal.test.js).
    this._closeError = null;
    this._destroyScheduled = false;
    this._goawayCode = null;
    this._goawayLastStreamID = null;
    // Terminal GOAWAY for fatal inbound frame already on wire: node sends one goodbye for a
    // refused frame, destroy() after graceful close() still sends a second (DIVERGENCES.md
    // entry 2/4). Only _fatal sets this; goaway(), close(), inbound GOAWAY are not fatal
    // refusals and must leave destroy()'s goodbye alone.
    this._goawayTerminal = false;
    // node's state.destroyCode, set by closeSession from destroy(error, code) (core.js:1246).
    // A stream destroyed while session goes away derives rstCode from `goawayCode ||
    // destroyCode` (core.js:2503), so keep the number separate from the error object the
    // session reports.
    this._destroyCode = NO_ERROR;
    // node's inbound header-pair cap (initializeOptions, internal/http2/util.js): default
    // 128, every decoded field (pseudo-headers included) per block. Over the cap refused per
    // stream with RST_STREAM(ENHANCE_YOUR_CALM) and ERR_HTTP2_STREAM_ERROR (measured
    // v26.12.1: boundary 128 fields, 5 fields refused with cap 4).
    this._maxHeaderListPairs = typeof opts.maxHeaderListPairs === 'number'
      ? opts.maxHeaderListPairs : 128;


    this._resetCreditSteps();
    this._attachOrSubscribe();
    socket.on('error', (err) => this._onSocketError(err));
    socket.on('close', () => this._onSocketClose());
    socket.on('end', () => { /* peer FIN; 'close' does the teardown */ });
    // Socket setup node's Http2Session constructor does when a handle is available
    // (core.js): no Nagle, no TLS renegotiation under TLS.
    if (typeof socket.setNoDelay === 'function') {
      socket.setNoDelay();
    }
    if (typeof socket.disableRenegotiation === 'function') {
      socket.disableRenegotiation();
    }
    // Preface and our SETTINGS may only go out once socket is connected; under TLS that is
    // 'secureConnect' -- handshake must complete and pick ALPN before the first octet
    // (core.js defers setupHandle the same: "socket.connecting || socket.secureConnecting").
    // A createConnection socket may already be established: start immediately; node's
    // setupHandle runs synchronously in the constructor there, so setup (validations + initial
    // submission build) runs unguarded and a refused value throws out of connect().
    if (socket.connecting || socket.secureConnecting) {
      const ev = socket instanceof tls.TLSSocket ? 'secureConnect' : 'connect';
      socket.once(ev, () => {
        // node wraps deferred setupFn in try/catch and destroys socket with the error
        // (core.js setupHandle caller): session reports through 'error', no 'connect' fires
        // -- measured live node client with remoteCustomSettings: ['x']
        // (ERR_HTTP2_INVALID_SETTING_VALUE, no uncaught).
        try {
          this._setup();
        } catch (err) {
          this._socket.destroy(err);
          return;
        }
        this._start();
        if (!this.destroyed) {
          this._attachOrSubscribe();
        }
      });
    } else {
      this._setup();
      this._start();
    }
  }

  // Install slab adapter or keep node's ordinary 'data' subscription. Still-connecting socket
  // defers to connect/secureConnect: TLSWrap cannot take a user buffer before handshake.
  _attachOrSubscribe() {
    const socket = this._socket;
    if (socket.connecting || socket.secureConnecting) {
      return;
    }
    if (this._ephemeralBuffers !== null) {
      const detach = attachRead(socket, (buf) => this._onData(buf),
        this._ephemeralBuffers);
      if (detach !== null) {
        this._detachRead = detach;
        return;
      }
    }
    socket.on('data', (d) => this._onData(d));
  }

  // node's setupHandle order: declared remote custom ids imported
  // (remoteCustomSettingsToBuffer), then options.settings re-runs through settings() --
  // validateSettings and packer; a refused value (custom id 0, say) throws where node's lands:
  // escapes connect() for connected socket, reaches 'error' via socket.destroy(error) for
  // connecting one. Build parks the initial frame for _sendSettings and accumulates the section
  // into the custom view; fold-converted named values ride the initial ACK slot (named values
  // take effect at ACK here, see _settingsAcks).
  _setup() {
    const opts = this._opts;
    checkRemoteCustomEntries(opts.remoteCustomSettings);
    checkSettings(opts.settings);
    const built = buildSubmission(submissionValues(opts.settings, this._advertised),
      opts.settings?.customSettings);
    this._initialSettings = built.body;
    this._initialAckValues = built.ackValues;
    this._addCustomEntries(built.rest);
  }


  // ---- start / connect --------------------------------------------------------
  _start() {
    if (this._started) {
      return;
    }
    this._started = true;
    this.connecting = false;
    // What node's setupHandle records once socket is connected: TLSSocket or not, and ALPN
    // -- 'h2' normally, false when peer ignored ALPN (prior knowledge over TLS), 'h2c' plain.
    // Reported as measured off socket; node does not check client side against a required
    // value, neither do we.
    if (this._socket.encrypted) {
      this.encrypted = true;
      this.alpnProtocol = this._socket.alpnProtocol;
    } else {
      this.encrypted = false;
      this.alpnProtocol = 'h2c';
    }
    // Client magic: 24-octet preface then SETTINGS (frame ordering server validates,
    // session.js:771). Anything queued before socket connected (a control frame) must follow
    // the handshake, never precede it: set aside, stage the handshake in front, then put the
    // bytes back in the queue behind SETTINGS on the wire.
    this._commit();
    const preQueued = this._outQ;
    this._outQ = [];
    this._need(PREFACE_LEN);
    f.copyInto(this._stage, this._stageLen, PREFACE, 0, PREFACE_LEN);
    this._stageLen += PREFACE_LEN;
    this._outLen += PREFACE_LEN;
    this._sendSettings();
    // node's connectionWindowSize raises connection receive window above 65535 default by
    // granting the difference with one WINDOW_UPDATE(0) at setup
    // (nghttp2_session_set_local_window_size on stream 0). A value at or below the default
    // cannot shrink the live window: no update goes out (increment must be positive), so peer
    // still reports 65535 on an upload.
    const cws = this._opts.connectionWindowSize;
    if (cws !== undefined && cws > DEFAULT_WINDOW) {
      const wu = Buffer.allocUnsafe(4);
      wu.writeUInt32BE(cws - DEFAULT_WINDOW, 0);
      this._frame(WINDOW_UPDATE, 0, 0, wu, true);
    }
    this._flush();
    if (preQueued.length !== 0) {
      this._outQ = preQueued;
      for (let i = 0; i < preQueued.length; i++) {
        this._outLen += preQueued[i].length;
      }
      this._schedule();
    }
    // node's ClientHttp2Session defers 'connect' unconditionally -- even for an established
    // socket via createConnection -- so caller can attach a listener after connect() returns
    // and before the event fires. Without it this pattern misses the event:
    //   const sess = lite.connect(url, { createConnection: () => alreadyOpenSocket });
    //   sess.on('connect', handler);   // attached after emit already ran synchronously
    this._tick(() => {
      // node's setupHandle emits 'connect' next tick even when close() or destroy() already
      // happened while connecting (core.js:1110). Queued requests below keep own liveness
      // checks, so a session that died in the meantime submits nothing.
      this.emit('connect');
      if (this._queuedReq !== null) {
        const q = this._queuedReq;
        this._queuedReq = null;
        for (const r of q) {
          // node's requestOnConnect (internal/http2/core.js) opens with
          // `if (session === undefined || session.destroyed) return;`; a destroyed stream
          // cleared its own kSession (_destroy:2546). So a request abandoned while socket was
          // connecting (req.destroy(), aborted signal) submits nothing: server never sees a
          // stream. A session closed meanwhile refuses instead with the GOAWAY_SESSION error
          // request() would have produced. A close() parked before connect is the exception:
          // not destroyed, still owes peer HEADERS and RST_STREAM (core.js:2113-2122).
          if (this.destroyed) {
            break;
          }
          if (r.stream.destroyed && r.stream._pendingCloseCode === undefined) {
            continue;
          }
          if (this.closed) {
            r.stream.destroy(httpErr('ERR_HTTP2_GOAWAY_SESSION',
              'New streams cannot be created after receiving a GOAWAY'));
            continue;
          }
          this._enqueue(r);
        } // respects the peer's concurrency limit
      }
    });
  }

  // ---- outbound ---------------------------------------------------------------
  // Carves dead streams' frames out of the outbound queue. One committed _outQ chunk holds
  // every stream that wrote while the batch was open, so a "these streams are dead" event
  // (GOAWAY refusal) cannot reach them and uncork() would fly the whole mixed batch out.
  // Frames name their stream: boundaries walked out of bytes (walkStagedFrames), only dead
  // frames removed; live stage compacted in place, committed chunk re-sliced to kept ranges.
  // Kept frames keep order, dropped DATA refunds its window (_purgeRefund), nothing runs on the
  // write path -- purge only on stream-death event; a region not walking as whole frames stays
  // untouched (old behaviour, never corruption). Frames handed to socket (in-flight batch,
  // _returning) belong to the socket -- past recall for everyone, node included; only _outQ
  // and live _stage carved.
  _purgeQueued(dead) {
    const max = this.remoteSettings.maxFrameSize;
    let dropped = 0;
    if (this._stage !== null && this._stageLen > 0) {
      const frames = walkStagedFrames(this._stage, this._stageLen, max);
      if (frames !== null && frames.length !== 0) {
        const plan = purgePlan(frames, dead);
        let dst = 0;
        let src = 0;
        for (let i = 0; i < plan.length; i++) {
          const total = HEADER_LEN + frames[(i << 2)];
          if (plan[i] !== 0) {
            if (frames[(i << 2) + 1] === DATA) {
              this._purgeRefund(frames[(i << 2)], frames[(i << 2) + 2],
                this._stage[src + HEADER_LEN]);
            }
            dropped += total;
          } else {
            if (dst !== src) {
              this._stage.copyWithin(dst, src, src + total);
            }
            dst += total;
          }
          src += total;
        }
        this._stageLen = dst;
      }
    }
    const out = this._outQ;
    this._outQ = [];
    for (let i = 0; i < out.length; i++) {
      const e = out[i];
      if (e[kOwnedHead] === true) {
        // Owned pair: head is the whole frame header, entry behind it the body; both
        // leave or stay together.
        const len = (e[0] << 16) | (e[1] << 8) | e[2];
        const type = e[3];
        i++; // the body, kept or dropped as one frame with the head
        if (purgeableType(type) && dead.has(e.readUInt32BE(5) & 0x7fffffff)) {
          if (type === DATA) {
            this._purgeRefund(len, e[4], out[i][0]);
          }
          dropped += HEADER_LEN + len;
        } else {
          this._outQ.push(e, out[i]);
        }
        continue;
      }
      const frames = walkStagedFrames(e, e.length, max);
      if (frames === null || frames.length === 0) {
        this._outQ.push(e); // not a walked region: keep the whole chunk
        continue;
      }
      const plan = purgePlan(frames, dead);
      let cut = false;
      let src = 0;
      const parts = [];
      for (let j = 0; j < plan.length; j++) {
        const total = HEADER_LEN + frames[(j << 2)];
        if (plan[j] !== 0) {
          if (frames[(j << 2) + 1] === DATA) {
            this._purgeRefund(frames[(j << 2)], frames[(j << 2) + 2],
              e[src + HEADER_LEN]);
          }
          dropped += total;
          cut = true;
        } else {
          parts.push(e.subarray(src, src + total));
        }
        src += total;
      }
      if (!cut) {
        this._outQ.push(e);
      } else {
        this._outQ.push(...parts);
      }
    }
    if (dropped !== 0) {
      this._outLen -= dropped;
    }
  }


  // Bodies framed this turn wait until here: node's C++ submits every HEADERS of a request()
  // run before any queued body DATA (measured v26.12.1, two requests, end()/write()/end('x'):
  // HEADERS 1, HEADERS 3, then DATA 1 in all three). Releasing in _afterRequestHeaders would
  // put DATA 1 between the HEADERS, so a peer with SETTINGS_MAX_CONCURRENT_STREAMS=1 frees the
  // slot and dispatches a second 'stream' handler where node refuses it (test/upstream/
  // max-concurrent-streams.test.js).
  _flushBodies() {
    if (this._bodyQ !== null) {
      const q = this._bodyQ;
      this._bodyQ = null;
      // Frames from the pump belong to this flush: the write they schedule is just
      // below, not a new microtask.
      this._inBatch = true;
      for (let i = 0; i < q.length; i++) {
        q[i]._bodyDeferred = false;
        this._pump(q[i]);
      }
    }
  }

  // Hands queued frames to socket. Batching keeps HEADERS + DATA + WINDOW_UPDATE in one
  // segment without concatenating: #16 in OPTIMIZATION.md. Only one batch in flight: buffers
  // belong to socket until callback (TLS encrypts at flush time, after next read), so an app
  // writing into a buffer passed to stream.end() would change bytes already promised. Queue
  // fills behind the outstanding write, leaves on _onWritten.
  _writePending() {
    if (this._outLen === 0) {
      return;
    }
    // Nothing leaves before the handshake: a frame ahead of PREFACE + SETTINGS is a
    // pre-preface violation (nghttp2 GOAWAY(INTERNAL_ERROR)). _start sets _started and drives
    // the first write; until then queued frames wait in staging.
    if (!this._started) {
      return;
    }
    if (!this._open) {
      this._discardOut(); return;
    }
    if (this._writing || !this._socket.writable) {
      return;
    }
    this._writing = true;
    const batch = this._takeWriteBatch();
    this._outLen = 0;
    this._writeBatch(batch);
  }

  // Graceful-close gate counts _outLen: a close() whose goodbye was still staged when the last
  // stream closed must be re-checked once bytes leave. Nothing else runs after the final write;
  // the peer's GOAWAY echo used to supply that second close(), a no-op (core.js:1654).
  _afterWriteDrained() {
    this._maybeClose();
  }

  _discardOut() {
    // Uncommitted stage never reached socket, ours to hand back; committed ones in
    // _pending/_returning may be in flight: dropped, not reused.
    if (this._stage !== null && this._canPool && this._pool.length < MAX_STAGE_POOL) {
      this._pool.push(this._stage);
    }
    this._outQ = [];
    this._stage = null;
    this._stageLen = 0;
    this._pending = [];
    this._returning = null;
    this._outLen = 0;
  }

  // Connection's own first SETTINGS occupies an ACK-queue slot with no callback, as in
  // nghttp2's pending count: its ACK emits 'localSettings', answers nothing else. Without it
  // the first ACK would answer the app's first settings() call, callback one ACK early
  // (measured live node 26 client: event, callback, event). Slot carries fold-converted named
  // values: named values take effect at ACK here.
  _settingsSentTail() {
    this._settingsAcks.push({ cb: undefined, values: this._initialAckValues });
  }

  // Tail shared by fresh normalisation and memo hit. `shared` carries values from headers
  // object; everything read from `options` is this CALL's, never the first call's.
  _finishRequest(shared, headersParam, options, requestError,
    contentMemo = null, contentHit = false) {
    const list = shared.list, neverList = shared.nl, method = shared.method;
    let endStream = options === undefined ? undefined : options.endStream;
    if (endStream === undefined) {
      endStream = payloadMeaningless(method);
    }

    // Refused stream has no id: nghttp2 reserved none, binding leaves stream.id undefined
    // though nextStreamID advanced past ceiling (measured v26.12.1). Id assigned only to the
    // returned object, never used for wire bookkeeping on a refusal -- rstStream and
    // _trackClose find nothing under undefined, no-ops.
    const stream = new Http2ClientStream(this, requestError === undefined ? this._nextSid : undefined, {});
    // node records what the app passed here (kSentHeaders / kRawHeaders,
    // internal/http2/core.js:1902-1904); getter folds it into the request map on read.
    stream._sentSrc = headersParam;
    // A refusal reserves no id: binding never submits, so a later request sees the same
    // nextStreamID (client-onconnect-errors).
    if (requestError === undefined) {
      this._nextSid += 2; // the id is reserved now, HEADERS may wait
    }
    // RFC 8336: 421 (Misdirected Request) removes that request's origin from `originSet`.
    // node records origin on stream at request() time -- `stream[kOrigin] =
    // ${scheme}://${authority}` (core.js) -- resolved during list normalisation, so a memo hit
    // carries the same value.
    stream._origin = shared.origin;
    // Method resolved during request() normalization: kept here so response
    // handling never builds the sentHeaders view (also matches node's snapshot).
    stream._method = method;
    // Request-side record that HEADERS carried END_STREAM. Not node's public `endAfterHeaders`
    // -- that is set only on an inbound stream whose HEADERS carried END_STREAM
    // (core.js onSessionHeaders), and PUSH_PROMISE cannot carry it (RFC 9113 6.6), so on a
    // client request it never reads true. Pump reads this internal one to suppress empty
    // trailing DATA (lib/client/Http2ClientStream.js).
    stream._endOnHeaders = endStream;
    // node's request() reads options.waitForTrailers to set STREAM_FLAGS_HAS_TRAILERS, which
    // defers END_STREAM on last DATA and emits 'wantTrailers'. Meaningful only while writable
    // half not already finished by HEADERS (a GET has nothing to trailer) -- node's C++ sets it
    // unconditionally but nghttp2 will not emit wantTrailers for an ended writable half;
    // h2lean mirrors that observable behaviour.
    stream._waitForTrailers = !!(options && options.waitForTrailers) && !endStream;
    if (endStream) {
      stream.end();
    }
    // node's request() wires options.signal via internal/http2/core.js `validateAbortSignal`,
    // then an abort listener destroying the stream with AbortError(signal.reason); disposed on
    // stream 'close'. Already-aborted signal destroys immediately, without a wire frame. Error
    // must be an instance, not merely named 'AbortError': _destroy derives CANCEL from
    // `err instanceof AbortError` (core.js:2516), INTERNAL_ERROR from anything else.
    const signal = options && options.signal;
    if (signal !== undefined && signal !== null) {
      if (typeof signal !== 'object' || typeof signal.addEventListener !== 'function'
        || typeof signal.removeEventListener !== 'function'
        || typeof signal.aborted !== 'boolean') {
        const err = new TypeError(
          'The "options.signal" argument must be an instance of AbortSignal');
        err.code = 'ERR_INVALID_ARG_TYPE';
        throw err;
      }
      const aborter = () => {
        stream.destroy(new AbortError(signal.reason));
      };
      if (signal.aborted) {
        aborter();
      } else {
        signal.addEventListener('abort', aborter, { once: true });
        stream.once('close', () => {
          signal.removeEventListener('abort', aborter);
        });
      }
    }

    // Content memo verdict travels from request() to _sendRequest on the stream: the cell
    // and whether this request took its hit. Both are captured from the request()-time
    // snapshot, so a deferred send never probes the live caller map (M4, #121).
    if (contentMemo !== null && !contentHit) {
      this._memoCommit(contentMemo, headersParam, shared);
    }
    stream._memo = contentMemo;
    stream._memoHit = contentHit;
    // hp: original headersParam. Reusing it across requests yields identical HPACK bytes once
    // the dynamic table stabilises, so _sendRequest replays _blocks without re-encoding
    // (server's shareHeaders equivalent).
    const req = { stream, list, nl: neverList, end: endStream, hp: headersParam };
    if (requestError !== undefined) {
      // node's requestOnError: destroy stream with captured error next tick, submit nothing.
      // Id unused: destroyed/GOAWAYed session submits nothing; at ID ceiling no id reserved.
      this._tick(() => stream.destroy(requestError));
    } else if (this._started) {
      this._enqueue(req);
    } else {
      // node's request() keeps ONE once('connect') listener for the whole batch (core.js
      // kPendingRequestCalls), so eleven pre-connect requests do not trip
      // MaxListenersExceededWarning. h2lean drains _queuedReq same tick after emit('connect');
      // listener only carries the public count shape.
      if (this._queuedReq === null) {
        this._queuedReq = [];
        this.once('connect', noop);
      }
      this._queuedReq.push(req);
    }
    return stream;
  }

  // request(): node-shaped surface. Object, pairs array, or nothing; fills request pseudos
  // from session scheme/authority unless the application supplied them; returns ClientHttp2Stream.
  request(headersParam, options) {
    // Argument validation synchronous; session-state failure deferred to the returned stream:
    // node's request() captures it, dispatches `process.nextTick(requestOnError)` --
    // `this.destroy(error)` -- instead of submitting (internal/http2/core.js:1836-1844,
    // :1930-1931). Node's reason: a retry from a stream callback must not throw before session
    // lifecycle handlers run.
    let requestError;
    if (this.destroyed) {
      requestError = httpErr('ERR_HTTP2_INVALID_SESSION', 'The session has been destroyed');
    } else if (this.closed) {
      requestError = httpErr('ERR_HTTP2_GOAWAY_SESSION',
        'New streams cannot be created after receiving a GOAWAY');
    } else if (this._nextSid > 0x7fffffff) {
      // node's binding refuses the 2^31st client id with STREAM_ID_NOT_AVAILABLE,
      // requestOnConnect reports it on the stream (internal/http2/core.js). Refusal does not
      // advance the reserved id: state.nextStreamID stays 2147483649 after
      // setNextStreamID(0x7fffffff) and two requests.
      requestError = httpErr('ERR_HTTP2_OUT_OF_STREAMS',
        'No stream ID is available because maximum stream ID has been reached');
    }
    checkRequestOptions(options);
    // Frozen headers object (or pairs array) fixes its slots, so the first-sighting list stays
    // valid later -- provided every string-converted field was a primitive. A nested object can
    // still change what String() produces after freeze, and so can the sensitiveHeaders array;
    // those are re-normalised (`stable` below). Options never memoized.
    const hpObj = headersParam !== undefined && headersParam !== null
      && typeof headersParam === 'object';
    const frozen = hpObj && Object.isFrozen(headersParam);
    if (frozen && this._prepared !== undefined) {
      const memo = this._prepared.get(headersParam);
      if (memo !== undefined) {
        return this._finishRequest(memo, headersParam, options, requestError);
      }
    }
    // One-cell content memo for unfrozen maps, checked here — the turn that snapshots
    // headersParam into `list`, as node's request() does. A content hit reuses the
    // committed {list, nl, method, origin} and skips normalisation (M4 component); a miss
    // normalises below and commits the snapshot in _finishRequest. Neither lookup nor
    // commit ever reads the map again at send time, so a mutation between request() and
    // _sendRequest (pre-connect queue, concurrency parking) cannot bind new content to
    // old bytes. Probe arrays live on this._memo and are reused across requests.
    const contentMemo = this._memoLookup(headersParam);
    if (contentMemo !== null && contentMemo.hit && contentMemo.parsed !== null) {
      return this._finishRequest(contentMemo.parsed, headersParam, options, requestError,
        contentMemo, true);
    }
    // No defensive copy of options: node spreads it because it validates then MUTATES the copy
    // (setAndValidatePriorityOptions, options.endStream = ... in internal/http2/core.js
    // request()); h2lean has no priority options and only reads endStream, so the copy had no
    // reader -- one allocation per request removed. Null options now throws where silently
    // accepted before; node throws ERR_INVALID_ARG_TYPE too (assertIsObject, measured live),
    // closer shape.
    const list = [];
    let method = DEFAULT_METHOD;
    let sawMethod = false;
    // Only primitive keys/values stringify identically on every sighting of a frozen param; a
    // nested object's toString (or toLowerCase) may change. Check rides the normalisation loop:
    // all-string case pays one typeof per field, frozen object still gets its memo entry.
    let stable = true;

    const src = headersParam === undefined ? {} : headersParam;
    // node's request-header completion differs by shape: array path
    // (prepareRequestHeadersArray) PREPENDS missing pseudos, object path
    // (prepareRequestHeadersObject) APPENDS them. buildNgHeaderString moves every pseudo to
    // front in encounter order, so wire order is method/authority/scheme/path on both.
    const arrayForm = Array.isArray(src);
    // node reads never-indexed names off the param's sensitiveHeaders symbol in both shapes
    // (buildNgHeaderString reads arrayOrMap[kSensitiveHeaders], internal/http2/util.js),
    // lowercases them, flags matching lines as never-indexed literals. Wire half pinned by
    // server receive in test/upstream/sensitive-headers.test.js, object half by sentHeaders.
    const sensitive = src[KSensitiveHeaders];
    // Freezing the owner does not freeze its array; a later push changes which fields are
    // never-indexed, so such an object is not memo-safe.
    if (sensitive !== undefined) {
      stable = false;
    }
    const neverList = sensitiveList(src);
    if (this._strictSingle) {
      // Duplicate check rides _addField's loop (node's processHeader in buildNgHeaderString's
      // one pass); scratch reassigned, not length-cleared: #38 in OPTIMIZATION.md.
      this._singlesSeen = [];
    }
    if (arrayForm) {
      for (let i = 0; i + 1 < src.length; i += 2) {
        if (stable && (isReference(src[i]) || isReference(src[i + 1]))) {
          stable = false;
        }
        this._addField(list, neverList, src[i], src[i + 1]);
      }
    } else {
      const keys = Object.keys(src);
      for (let i = 0; i < keys.length; i++) {
        const value = src[keys[i]];
        if (stable && isReference(value)) {
          stable = false;
        }
        this._addField(list, neverList, keys[i], value);
      }
    }
    // One walk over the caller's list collects everything the completion and
    // the origin need: method for the endStream default and node's completion,
    // pseudo presence for the fill gates, and the first :scheme/:authority and
    // first 'host' for the origin. This replaces the five linear passes the
    // tail used to run (method scan, three includes scans, the completed-list
    // origin walk): 81.0 -> 36.4 ns object form, 99.6 -> 78.0 ns array form
    // (bench/micro/micro-p6-normalize.js, 6 ABBA rounds).
    let hasAuthority = false;
    let hasScheme = false;
    let hasPath = false;
    let originScheme;
    let originAuthority;
    let hostValue;
    for (let i = 0; i < list.length; i += 3) {
      const key = list[i];
      if (key === ':method') {
        if (!sawMethod) {
          method = list[i + 1];
          sawMethod = true;
        }
      } else if (key === ':authority') {
        if (!hasAuthority) {
          hasAuthority = true;
          originAuthority = list[i + 1];
        }
      } else if (key === ':scheme') {
        if (!hasScheme) {
          hasScheme = true;
          originScheme = list[i + 1];
        }
      } else if (key === ':path') {
        hasPath = true;
      } else if (key === 'host' && hostValue === undefined) {
        hostValue = list[i + 1];
      }
    }
    // Plain CONNECT (no :protocol) gets no default :path/:scheme/:authority: node's
    // prepareRequestHeadersObject/Array (internal/http2/util.js) requires app supply
    // :authority, refuses :scheme or :path. Extended CONNECT with :protocol keeps ordinary fills.
    let plainConnect = false;
    if (method === 'CONNECT') {
      let hasProtocol = false;
      for (let i = 0; i < list.length; i += 3) {
        if (list[i] === ':protocol') {
          hasProtocol = true;
          break;
        }
      }
      plainConnect = !hasProtocol;
    }
    if (plainConnect) {
      // Presence flags ride the fused walk above; node's connect branch
      // (internal/http2/util.js:737-744) reads the same names.
      if (!hasAuthority) {
        throw httpErr('ERR_HTTP2_CONNECT_AUTHORITY',
          ':authority header is required for CONNECT requests');
      }
      if (hasScheme) {
        throw httpErr('ERR_HTTP2_CONNECT_SCHEME',
          'The :scheme header is forbidden for CONNECT requests');
      }
      if (hasPath) {
        throw httpErr('ERR_HTTP2_CONNECT_PATH',
          'The :path header is forbidden for CONNECT requests');
      }
    }

    // Complete pseudos in node's order (:method, :authority, :scheme, :path). never-indexed
    // flag is what processHeader would assign to the filled name, so marking ':path' still
    // marks the default. Object path APPENDS the block behind the caller's fields,
    // array path PREPENDS it ahead of them (internal/http2/util.js).
    if (!plainConnect) {
      // node's fill gates differ by shape (internal/http2/util.js): the object
      // path fills :authority only when getAuthority(headersObject) === undefined
      // -- the caller supplied neither :authority nor host (host-only probe: the
      // wire carries host, no :authority). The array path (line 672) scans only
      // pseudo names, so host entries are invisible to it and the fill happens
      // whenever no :authority pseudo is present.
      if (arrayForm) {
        // Backwards unshifts: each call prepends, so issuing path, scheme,
        // authority, method lands the block [method, authority, scheme, path]
        // ahead of the caller's fields with no scratch array (78.0 vs 99.6 ns
        // for unshift of a built-up array, bench/micro/micro-p6-normalize.js).
        if (!hasPath) {
          list.unshift(':path', '/', neverList !== null && neverList.has(':path'));
        }
        if (!hasScheme) {
          list.unshift(':scheme', this._scheme,
            neverList !== null && neverList.has(':scheme'));
        }
        if (!hasAuthority) {
          list.unshift(':authority', this._authority,
            neverList !== null && neverList.has(':authority'));
        }
        if (!sawMethod) {
          list.unshift(':method', method, neverList !== null && neverList.has(':method'));
        }
      } else {
        if (!sawMethod) {
          list.push(':method', method, neverList !== null && neverList.has(':method'));
        }
        if (!hasAuthority && hostValue === undefined) {
          list.push(':authority', this._authority,
            neverList !== null && neverList.has(':authority'));
        }
        if (!hasScheme) {
          list.push(':scheme', this._scheme, neverList !== null && neverList.has(':scheme'));
        }
        if (!hasPath) {
          list.push(':path', '/', neverList !== null && neverList.has(':path'));
        }
      }
    } else if (!sawMethod) {
      list.push(':method', method, neverList !== null && neverList.has(':method'));
    }

    // RFC 8336: 421 (Misdirected Request) removes that request's origin from `originSet`. node
    // records origin at request() time -- `stream[kOrigin] = ${scheme}://${authority}` (core.js),
    // with scheme/authority resolved by prepareRequestHeadersObject/...Array (util.js):
    // app's ':scheme' or `session[kProtocol].slice(0, -1)`; `getAuthority()` picks ':authority',
    // then 'host', then `session[kAuthority]`. The walk above already captured the caller's
    // :scheme/:authority/host, and the fills land session values only where the caller had
    // none, so the captures are the post-completion getAuthority() inputs: object form takes
    // app :authority, else app host (the gate left it unfilled), else the session's; array
    // form never sees host entries, so app :authority, else the session's.
    // With no overrides the session's default origin applies as-is: no per-request concat
    // (65.7 -> 1.8 B/op on the noOverrides case).
    const origin = originScheme === undefined && originAuthority === undefined
      && hostValue === undefined
      ? this._defaultOrigin
      : `${originScheme === undefined ? this._scheme : originScheme}`
        + `://${originAuthority === undefined
          ? (arrayForm || hostValue === undefined ? this._authority : hostValue)
          : originAuthority}`;
    // Frozen headers with only primitive fields fixes the list and its derived origin: a
    // second sighting reuses both; every option still read from current call in _finishRequest.
    // WeakMap drops the entry with the object, as _blocks does for encoded blocks.
    const stream = this._finishRequest({ list, nl: neverList, method, origin },
      headersParam, options, requestError, contentMemo, false);
    if (frozen && stable) {
      if (this._prepared === undefined) {
        this._prepared = new WeakMap();
      }
      this._prepared.set(headersParam, { list, nl: neverList, method, origin });
    }
    return stream;
  }

  // Open a request when a concurrency slot is free, else park it. Peer's
  // SETTINGS_MAX_CONCURRENT_STREAMS bounds open streams; beyond it a request keeps its id but
  // HEADERS wait until one closes (RFC 9113 5.1.2, 6.5.2).
  // Request NOT held back for peer SETTINGS. Node emits 'connect' as soon as socket is up
  // (internal/http2/core.js setupHandle -> nextTick(emit, 'connect')) and submits then, first
  // flight. Measured raw server delaying SETTINGS 200 ms: node HEADERS at 5 ms, h2lean used to
  // arrive 225 ms -- after the SETTINGS it waited for -- a round trip per first request
  // (tools/probe-client-first.js).
  // What SETTINGS would tell us is applied when known: window taken at _openStream; a peer
  // refusing the stream answers REFUSED_STREAM, as node's client gets for a pre-SETTINGS burst.
  _enqueue(req) {
    const max = this.remoteSettings.maxConcurrentStreams;
    if (this._outboundQueue.length === 0
      && (max === undefined || this._liveWire < max)) {
      this._openStream(req);
    } else {
      this._outboundQueue.push(req);
    }
  }

  _openStream(req) {
    // RFC 9113 6.9.2: stream runs on peer's SETTINGS_INITIAL_WINDOW_SIZE. Stream object was
    // built at request() time, possibly before peer SETTINGS; a later delta reaches only
    // streams open by then (_applySettings). Taking the window here, at open, makes it the
    // peer's number, not the 65535 default the peer may never have chosen.
    req.stream._sendWin = this.remoteSettings.initialWindowSize;
    req.stream._opened = true;
    this._liveWire++;
    this._streams.set(req.stream.id, req.stream);
    this._sendRequest(req.stream, req.list, req.nl, req.end, req.hp);
    // node's request() creates a pending stream and calls [kInit](id, handle) when the id is
    // assigned (core.js:853, 2186-2200): 'ready' fires after HEADERS submitted, before peer
    // answer. A connecting-session request is how the app observes it; on a connected session
    // the id is assigned in request(), so node's listener must be attached before the call.
    req.stream.emit('ready');
    if (req.stream._pendingCloseCode !== undefined) {
      // node's finishCloseStream defers the reset to 'ready' for a stream closed while pending
      // (core.js:2113). HEADERS framed by now; rstStream() would skip it (push(null) set _rEof,
      // empty body set _endSent), so submit here and retire the id as rstStream does, before
      // teardown. Body still owed (close(NO_ERROR) after end()), release before the reset.
      if (req.stream._bodyDeferred) {
        this._releaseBody(req.stream);
      }
      const code = req.stream._pendingCloseCode;
      const body = Buffer.allocUnsafe(4);
      body.writeUInt32BE(code >>> 0, 0);
      this._frame(RST_STREAM, 0, req.stream.id, body, true);
      this._dropStream(req.stream.id);
      req.stream.destroy(streamErrorOf(code));
    }
  }

  // Slot just freed (stream closed): start queued requests within peer's concurrency limit.
  _drainQueue() {
    if (this.destroyed || this._closeEmitted) {
      return;
    }
    const max = this.remoteSettings.maxConcurrentStreams;
    while (this._outboundQueue.length > 0 && (max === undefined || this._liveWire < max)) {
      const req = this._outboundQueue.shift();
      if (this.closed && req.stream.id > (this._goawayLastStreamID || 0)) {
        // Past peer's GOAWAY mark: request will not be carried; surface it.
        req.stream.destroy(httpErr('ERR_HTTP2_GOAWAY_SESSION',
          'New streams cannot be created after receiving a GOAWAY'));
        continue;
      }
      if (req.stream.destroyed) {
        // 'connect' tick skips a request abandoned while connecting (node's requestOnConnect
        // destroy check); one queued behind the concurrency limit and abandoned the same way
        // must not open either -- that would frame HEADERS for a stream nobody holds and set
        // _opened on a torn-down object.
        continue;
      }
      this._openStream(req);
    }
  }

  // Normalises one field into flat [name, value, never, ...]: lower-cases names, coerces
  // pseudo/regular, rejects connection-specific fields (RFC 9113 8.2.2) and non-token names
  // (RFC 9113 8.2.1) as node's prepareRequestHeaders* does. Third slot is the never-indexed
  // flag the encoder writes into the literal form (0x10): node flags lines whose lower-cased
  // name is in the param's sensitiveHeaders list (buildNgHeaderString, internal/http2/util.js);
  // `neverList` is that Set, or null when app marked nothing.
  // Strict single-value rule rides the same loop, as node's processHeader does in
  // buildNgHeaderString's one pass (internal/http2/util.js): a multi-element array throws before
  // anything pushed, a second copy throws against _singlesSeen. Both measured v26.12.1 -- array
  // case before pseudo lookup, hence check above the pseudo branch; empty array skipped before
  // bookkeeping (node's `case 0: return`), pushes nothing, spends no _singlesSeen slot. Uses the
  // outbound set: content-encoding left it on v26.14.0, its array now travels as two field lines
  // here too and joins on the way back in.
  _addField(list, neverList, rawKey, rawValue, isTrailer) {
    if (rawValue === undefined) {
      return;
    }
    const key = lowerName(rawKey);
    const never = neverList !== null && neverList.has(key);
    const isArray = Array.isArray(rawValue);
    if (isArray && rawValue.length === 0) {
      return;
    }
    if (this._strictSingle && OUTBOUND_SINGLE_VALUE_FIELDS.has(key)) {
      if (isArray && rawValue.length > 1) {
        throw httpErr('ERR_HTTP2_HEADER_SINGLE_VALUE',
          `Header field "${key}" must only have a single value`, TypeError);
      }
      const seen = this._singlesSeen;
      if (seen.indexOf(key) !== -1) {
        throw httpErr('ERR_HTTP2_HEADER_SINGLE_VALUE',
          `Header field "${key}" must only have a single value`, TypeError);
      }
      seen.push(key);
    }
    // Colon test as code-point read; lib/headers.js uses `key[0] === ':'`. Not style: one-char
    // read boxes a new string, charCodeAt cheaper on every input (fall-through and match):
    // #33 in OPTIMIZATION.md.
    if (key.charCodeAt(0) === 58 /* : */) {
      // assertValidPseudoHeaderTrailer (internal/http2/util.js) throws for EVERY colon key,
      // including request pseudos. Trailer block carries no pseudo at all (measured v26.12.1
      // with all five request pseudo-keys and an unknown one: TypeError
      // ERR_HTTP2_INVALID_PSEUDOHEADER, same message shape, lowercased from caller's key).
      if (isTrailer) {
        throw httpErr('ERR_HTTP2_INVALID_PSEUDOHEADER',
          `"${key}" is an invalid pseudoheader or is used incorrectly`, TypeError);
      }
      // node's JS-layer assertValidPseudoHeader (internal/http2/util.js:114-121) admits all six
      // names on a request, ':status' included; later nghttp2 acceptance is a different
      // question from this synchronous verdict.
      if (key !== ':method' && key !== ':path' && key !== ':scheme' && key !== ':authority'
        && key !== ':protocol' && key !== ':status') {
        throw httpErr('ERR_HTTP2_INVALID_PSEUDOHEADER',
          `"${key}" is an invalid pseudoheader or is used incorrectly`, TypeError);
      }
      list.push(key, String(isArray ? rawValue[0] : rawValue), never);
      return;
    }
    if (!isFieldName(key)) {
      throw httpErr('ERR_INVALID_HTTP_TOKEN',
        `Header name must be a valid HTTP token ["${key}"]`, TypeError);
    }
    if (illegalConnectionField(key, rawValue)) {
      throw httpErr('ERR_HTTP2_INVALID_CONNECTION_HEADERS',
        `HTTP/1 Connection specific headers are forbidden: "${key}"`, TypeError);
    }
    if (isArray) {
      for (let j = 0; j < rawValue.length; j++) {
        list.push(key, String(rawValue[j]), never);
      }
    } else {
      list.push(key, String(rawValue), never);
    }
  }

  // Bound node checks before submitting HEADERS, from the list the encoder consumes. Separate
  // so a refusal keeps the encode-then-refuse path and encoder state; acceptance can skip the
  // per-request buffer.
  _boundOfList(list) {
    let bound = 12;
    for (let i = 0; i < list.length; i += 3) {
      bound += 12 + list[i].length + list[i + 1].length;
    }
    return bound;
  }

  // One-cell content memo for unfrozen request maps, mirrored from lib/headers.js.
  // Called from request() where the caller's map IS the snapshot normalised into `list`.
  // Strict key/value equality in order, primitives only; frozen maps stay on the
  // identity-keyed _blocks path. Returns this._memo with .hit set, or null when
  // this call is not eligible (frozen, non-primitive, disabled, pending update).
  // No Proxy (#113), no content hash (not section D), no clone/freeze (#25).
  _memoLookup(hp) {
    const m = this._memo;
    if (m.disabled || hp === undefined || hp === null || typeof hp !== 'object'
        || Object.isFrozen(hp) || this._encoder.pendingSize !== null
        || hp[KSensitiveHeaders] !== undefined) {
      return null;
    }
    const keys = Object.keys(hp);
    const n = keys.length;
    const pk = m.probeKeys;
    const pv = m.probeValues;
    pk.length = n;
    pv.length = n;
    let primitive = true;
    for (let i = 0; i < n; i++) {
      const k = keys[i];
      pk[i] = k;
      const v = hp[k];
      pv[i] = v;
      if (!isPrimitive(v)) {
        primitive = false;
      }
    }
    if (!primitive) {
      return null;
    }
    let hit = m.parsed !== null && m.keys.length === n;
    if (hit) {
      for (let i = 0; i < n; i++) {
        if (pk[i] !== m.keys[i] || pv[i] !== m.values[i]) {
          hit = false;
          break;
        }
      }
    }
    m.hit = hit;
    if (hit) {
      m.misses = 0;
    }
    return m;
  }

  // Commit only after request() validation and normalisation succeeded, so a rejected map
  // never becomes a content match. The probe arrays hold the snapshot's content; `parsed`
  // is the snapshot's prepared {list, nl, method, origin}. Counts the miss here so an
  // invalid map cannot trip MEMO_MISS_LIMIT.
  _memoCommit(m, hp, parsed) {
    if (m.disabled) {
      return;
    }
    m.misses++;
    if (m.misses >= MEMO_MISS_LIMIT) {
      m.disabled = true;
      return;
    }
    m.src = hp;
    const k = m.keys; m.keys = m.probeKeys; m.probeKeys = k;
    const v = m.values; m.values = m.probeValues; m.probeValues = v;
    m.parsed = parsed;
    m.bound = 0;
    m.bytes = null;
    m.epoch = -1;
    m.onceCount = -1;
  }

  // Store encoded bytes only for the snapshot that still owns the cell: a deferred send
  // whose cell was superseded by another request must not overwrite the newer content's
  // bytes. `owner` is the list identity of the snapshot being encoded.
  _memoBytes(m, bytes, owner) {
    if (m === null || m === undefined || m.disabled || m.parsed === null
        || m.parsed.list !== owner || this._encoder.unsettled) {
      return;
    }
    m.bytes = bytes;
    m.epoch = this._encoder.epoch;
    m.onceCount = this._encoder.onceCount;
  }

  _sendRequest(stream, list, neverList, end, hp) {
    // Pseudos completed in request(), node's shape-specific order; whole list to HPACK.
    // Identity block cache for frozen maps; one-cell content memo for unfrozen ones
    // (lib/headers.js): a hit skips orderPseudo, _boundOfList and the encoder while
    // epoch and onceCount hold. WeakMap entries drop with their object: #6, #75.
    const cached = blockCacheable(hp) ? this._blocks.get(hp) : undefined;
    let block;
    let bound;
    if (cached !== undefined && cached.epoch === this._encoder.epoch) {
      block = cached.block;
      bound = cached.bound;
    } else {
      const enc = this._encoder;
      // The verdict was captured at request() time. A cell that now belongs to another
      // snapshot (or the session's cell was replaced) cannot vouch for this list.
      const cell = stream._memo;
      const memo = cell !== null && cell !== undefined && cell === this._memo
        && this._memo.parsed !== null && this._memo.parsed.list === list ? cell : null;
      const hit = memo !== null && stream._memoHit;
      if (hit && memo.bytes !== null && enc.pendingSize === null
          && memo.epoch === enc.epoch && memo.onceCount === enc.onceCount) {
        block = memo.bytes;
        bound = memo.bound;
      } else {
        // In place: `list` is built by _addField for this request only, or is the
        // memo's first-sighting list on a re-encode.
        orderPseudo(list);
        bound = this._boundOfList(list);
        // The bound belongs to the snapshot list the cell owns (ownership checked above),
        // hit or miss: a hit that re-encodes (bytes not settled yet) must record it too, or
        // a later replay of these bytes carries the commit's 0 and skips the _sendHeaders
        // refusal for an oversized block.
        if (memo !== null) {
          memo.bound = bound;
        }
        if (bound + PRIORITY_SPECLEN <= this._maxSendBlock) {
          // Accepted: encode straight into staging buffer; refusal below keeps the old path so
          // the encoder advances as before: #72 in OPTIMIZATION.md.
          stream._sid = stream.id;
          this._writeRequestBlockAt(stream.id, list, end, hp, memo);
          this._afterRequestHeaders(stream);
          return;
        }
        const epoch0 = enc.epoch;
        const once0 = enc.onceCount;
        block = this._encodeRequest(list, memo);
        bound = sentBound;
        if (hp !== undefined && hp !== null && typeof hp === 'object') {
          // Replayable only when the object cannot mutate and encode left the table as found
          // (lib/headers.js rule): a first or second sighting changes how the fields encode
          // next time.
          if (blockCacheable(hp) && Object.isFrozen(hp)
              && enc.epoch === epoch0 && enc.onceCount === once0) {
            this._blocks.set(hp, { epoch: enc.epoch, block, bound });
          } else if (Object.isFrozen(hp)) {
            this._blocks.delete(hp);
          }
        }
      }
    }
    stream._sid = stream.id;
    if (this._sendHeaders(stream.id, block, end, bound, true)) {
      // HEADERS never reached wire, stream never opened: no body may follow, _headersSent
      // stays false; _refuseBlock's deferred close finishes the Duplex.
      return;
    }
    this._afterRequestHeaders(stream);
  }

  // Release a body parked for flush ahead of a local stream close (NO_ERROR after end()). Body
  // still owed to peer; only the write() queue the close drops is settled.
  _releaseBody(stream) {
    if (!stream._bodyDeferred) {
      return;
    }
    stream._bodyDeferred = false;
    if (this._bodyQ !== null) {
      const i = this._bodyQ.indexOf(stream);
      if (i !== -1) {
        this._bodyQ.splice(i, 1);
      }
    }
    const was = this._inBatch;
    this._inBatch = true;
    this._pump(stream);
    this._inBatch = was;
  }

  // HEADERS queued. App may still write to the stream this turn; node's C++ submits every
  // HEADERS of a burst before body DATA, so hold this stream's pump until _flush.
  _afterRequestHeaders(stream) {
    stream._headersSent = true;
    stream.headersSent = true;
    if (this._bodyQ === null) {
      this._bodyQ = [stream];
    } else {
      this._bodyQ.push(stream);
    }
    stream._bodyDeferred = true;
    this._schedule();
  }

  _encodeRequest(list, memo) {
    const enc = this._encoder;
    // Table-size announcement precedes the block it applies to, length unknown until block
    // written (field lines change the table). Five octets reserved at front of the one buffer;
    // takeSizeUpdateInto() writes the announcement and returns the field-line offset -- no
    // intermediate Buffer, no copy.
    let cap = 0;
    // nghttp2's outbound estimate, accumulated in the sizing pass: same formula, same
    // string-length-not-octets rule as lib/headers.js encodeAt. Module slot, not a second
    // return value: block cache carries it too, second return would mean an object per request.
    let bound = 12;
    for (let i = 0; i < list.length; i += 3) {
      cap += Encoder.maxBytesOf(list[i], list[i + 1]);
      bound += 12 + list[i].length + list[i + 1].length;
    }
    sentBound = bound;
    // Without a size update the block IS the buffer: _sendHeaders runs before any later encode
    // rewrites it, _frame(owned=false) puts a stable copy in the batch. With one, the
    // announcement goes into reserved headroom instead of Buffer.concat([update, block])'s
    // second allocation, second copy and temporary array: #14 in OPTIMIZATION.md. Returned view
    // starts past buffer front; consumers read .length/.copy/write(), which honour byteOffset.
    const buf = Buffer.allocUnsafe(5 + cap);
    enc.unsettled = false;
    let off = enc.takeSizeUpdateInto(buf, 0);
    for (let i = 0; i < list.length; i += 3) {
      off = enc.write(buf, off, list[i], list[i + 1], list[i + 2]);
    }
    const block = buf.subarray(0, off);
    this._memoBytes(memo, block, list);
    return block;
  }

  // Accepted path: size update consumed into destination, fields encoded there, 9-octet frame
  // headers inserted in place from last CONTINUATION backwards -- server's _writeBlockAt shape
  // (#14, #68 in OPTIMIZATION.md). Cache gets one owned snapshot; later sightings replay it.
  _writeRequestBlockAt(sid, list, end, hp, memo) {
    const enc = this._encoder;
    const epoch0 = enc.epoch;
    const once0 = enc.onceCount;
    let cap = 5; // room for the largest 5-bit-prefix size update
    let bound = 12;
    for (let i = 0; i < list.length; i += 3) {
      cap += Encoder.maxBytesOf(list[i], list[i + 1]);
      bound += 12 + list[i].length + list[i + 1].length;
    }
    sentBound = bound;
    const max = this.remoteSettings.maxFrameSize;
    if (this._padding !== f.PADDING_NONE) {
      // Padding opt-in: keep single-stage layout, encode into one owned buffer, let
      // _sendHeaders/_frame pad each frame; table-size update still written before the fields.
      const raw = Buffer.allocUnsafe(cap);
      let endOff = enc.takeSizeUpdateInto(raw, 0);
      enc.unsettled = false;
      for (let i = 0; i < list.length; i += 3) {
        endOff = enc.write(raw, endOff, list[i], list[i + 1], list[i + 2]);
      }
      if (hp !== undefined && hp !== null && typeof hp === 'object') {
        if (blockCacheable(hp) && Object.isFrozen(hp)
            && enc.epoch === epoch0 && enc.onceCount === once0) {
          this._blocks.set(hp, { epoch: enc.epoch,
            block: Buffer.from(raw.subarray(0, endOff)), bound });
        } else if (Object.isFrozen(hp)) {
          this._blocks.delete(hp);
        }
      }
      this._memoBytes(memo, raw.subarray(0, endOff), list);
      this._sendHeaders(sid, raw.subarray(0, endOff), end, bound, true);
      return;
    }
    const frames = Math.max(1, Math.ceil(cap / max));
    this._need(HEADER_LEN + cap + HEADER_LEN * (frames - 1));
    const dst = this._stage;
    const off = this._stageLen;
    const payloadOff = off + HEADER_LEN;
    let o = enc.takeSizeUpdateInto(dst, payloadOff);
    enc.unsettled = false;
    for (let i = 0; i < list.length; i += 3) {
      o = enc.write(dst, o, list[i], list[i + 1], list[i + 2]);
    }
    const n = o - payloadOff;
    const used = Math.max(1, Math.ceil(n / max));
    const es = end ? F_END_STREAM : 0;
    if (used === 1) {
      writeHeader(dst, off, n, HEADERS, F_END_HEADERS | es, sid);
    } else {
      for (let i = used - 1; i >= 1; i--) {
        const src = payloadOff + i * max;
        dst.copyWithin(src + i * HEADER_LEN, src, Math.min(o, src + max));
      }
      for (let i = 0; i < used; i++) {
        const take = Math.min(n - i * max, max);
        const flags = i === 0 ? es : (i === used - 1 ? F_END_HEADERS : 0);
        writeHeader(dst, off + i * (HEADER_LEN + max), take,
          i === 0 ? HEADERS : CONTINUATION, flags, sid);
      }
    }
    const total = HEADER_LEN * used + n;
    this._stageLen = off + total;
    this._outLen += total;
    if (hp !== undefined && hp !== null && typeof hp === 'object') {
      if (blockCacheable(hp) && Object.isFrozen(hp)
          && enc.epoch === epoch0 && enc.onceCount === once0) {
        this._blocks.set(hp, { epoch: enc.epoch,
          block: Buffer.from(dst.subarray(payloadOff, o)), bound });
      } else if (Object.isFrozen(hp)) {
        this._blocks.delete(hp);
      }
    }
    this._memoBytes(memo, Buffer.from(dst.subarray(payloadOff, o)), list);
    if (!this._inBatch) {
      this._schedule();
    }
  }

  // True when refused. `opening` = HEADERS opens the stream on the wire, deciding refusal shape:
  // nghttp2 prep-error closes a stream-opening request HEADERS with NGHTTP2_REFUSED_STREAM
  // (nghttp2_session.c, session_prep_frame); a trailer block is refused on an already-open
  // stream and nghttp2 closes nothing -- node's deferred close(FRAME_SIZE_ERROR) lands. Measured
  // v26.12.1 vs node server: request refusal puts NOTHING on wire (no server stream, session
  // closes goawayCode 0), rstCode 7; trailer refusal sends RST_STREAM(6), peer reports
  // ERR_HTTP2_STREAM_ERROR / rstCode 6.
  _sendHeaders(sid, block, end, bound, opening) {
    if (bound + PRIORITY_SPECLEN > this._maxSendBlock) {
      this._refuseBlock(sid, opening ? REFUSED_STREAM : FRAME_SIZE_ERROR, !opening);
      return true;
    }
    const max = this.remoteSettings.maxFrameSize;
    // END_STREAM on the HEADERS frame, not the finishing CONTINUATION -- RFC 9113 6.2 / 5.1 /
    // 8.1, as lib/server/Http2ServerSession.js sendHeaders states.
    const es = end ? F_END_STREAM : 0;
    if (block.length <= max) {
      // owned=false: batch keeps a copy because `block` may be encoder scratch; one memcpy,
      // double allocation of the old by-reference path gone.
      this._frame(HEADERS, F_END_HEADERS | es, sid, block, false);
      return false;
    }
    this._frame(HEADERS, es, sid, block.subarray(0, max), false);
    let off = max;
    for (;;) {
      const n = Math.min(block.length - off, max);
      const last = off + n >= block.length;
      this._frame(CONTINUATION, last ? F_END_HEADERS : 0,
        sid, block.subarray(off, off + n), false);
      off += n;
      if (last) {
        return false;
      }
    }
  }

  // node's onFrameError (internal/http2/core.js:677): 'frameError' sync on the stream while held,
  // close deferred a turn so an in-flight GOAWAY arrives first. `onWire` = HEADERS reached peer
  // (see _sendHeaders for the two refusals).
  _refuseBlock(sid, code, onWire) {
    const stream = this._streams.get(sid);
    (stream === undefined ? this : stream).emit('frameError', HEADERS, FRAME_SIZE_ERROR, sid);
    setImmediate(() => {
      if (stream !== undefined && !stream.destroyed) {
        // closeStream (core.js:2071) records the code and finishes the writable half app left
        // open; recording makes destroy below derive the error from this code, not
        // INTERNAL_ERROR.
        stream._reset = true;
        stream._closeStream(code);
        // RST_STREAM submitted here with the refusal's code, not left to Duplex _destroy:
        // node's closeStream (core.js:2095) submits before destroy derives the error from
        // rstCode, peer reports that code. Both branches drop the id, so _destroy's rstStream
        // finds nothing, no second reset.
        if (onWire) {
          this.rstStream(sid, code);
        } else {
          // nghttp2 closed it at prep time, so no RST_STREAM at all -- a reset for a stream
          // the peer never saw is a connection error (measured: server arm sees nothing).
          this._dropStream(sid);
        }
        // No error argument: onStreamClose destroys with none (core.js:624), _destroy synthesizes
        // ERR_HTTP2_STREAM_ERROR from rstCode, null for codes 0 and 8.
        stream.destroy();
      }
      this.close();
    });
  }

  // Role hooks for the shared CVE-2019-9511 guard: a request body parked for credit is
  // the only thing a stream-level WINDOW_UPDATE can release here.
  _liveWake(stream) {
    return stream._pending !== null && !stream.destroyed
      && this._streams.get(stream.id) === stream;
  }
  _wakeSmallTail(stream) {
    return stream._pending.length - stream._pendingOff
      <= Math.max(1, this.remoteSettings.maxFrameSize >> 1);
  }
  _wakeByCredit(stream) {
    this._pump(stream);
  }

  // Flow-controlled send for the writable half of a stream. Called from the Duplex's
  // _write/_final and again from WINDOW_UPDATE / SETTINGS to resume a stalled body.
  _pump(stream) {
    stream._wakeDebt = 0;
    // Body written same turn as HEADERS waits for _flush (node's frame order); once released
    // the flag clears and later writes pump inline.
    if (stream._bodyDeferred) {
      return;
    }
    // Peer reset this stream. nghttp2 refuses DATA and HEADERS on a closed stream ("After
    // calling close ... no DATA and HEADERS frames may be sent", internal/http2/core.js), but
    // closeStream called end() anyway, so Duplex still owes 'finish'. Settle writable rather
    // than frame END_STREAM for a stream the peer closed.
    if (stream._reset) {
      stream._pending = null;
      stream._pendingOff = 0;
      if (stream._writeCb !== null) {
        stream._writeCb = null; stream._writeCbNT();
      }
      stream._writableDone();
      return;
    }
    // No bytes before stream's HEADERS: DATA on an unopened id is a connection error,
    // nghttp2 GOAWAY(INTERNAL_ERROR). A write() before 'connect' parks payload in _pending until
    // _sendRequest flips _headersSent and calls again.
    if (!stream._headersSent) {
      return;
    }
    const max = this.remoteSettings.maxFrameSize;
    // waitForTrailers defers END_STREAM: last DATA goes without the flag, 'wantTrailers' next
    // tick, sendTrailers() puts HEADERS+END_STREAM later. Mirrors node's
    // STREAM_FLAGS_HAS_TRAILERS in core.js finishWrite -- shutdownWritable skipped so wire stays
    // open, Duplex 'finish' still emitted because finishWrite runs.
    const deferEs = stream._waitForTrailers;
    while (stream._pending !== null) {
      const room = Math.min(this._connSendWin, stream._sendWin, max);
      if (room <= 0) {
        return;
      } // stalled; WINDOW_UPDATE resumes
      const avail = stream._pending.length - stream._pendingOff;
      const take = Math.min(room, avail);
      const finishedByte = (stream._pendingOff + take) === stream._pending.length;
      const es = !deferEs && finishedByte && stream._writeCb === null && stream._finalCb !== null;
      const slice = (stream._pendingOff === 0 && take === stream._pending.length)
        ? stream._pending : stream._pending.subarray(stream._pendingOff, stream._pendingOff + take);
      this._frame(DATA, es ? F_END_STREAM : 0, stream.id, slice, true);
      this._connSendWin -= take;
      stream._sendWin -= take;
      stream._pendingOff += take;
      if (stream._pendingOff === stream._pending.length) {
        stream._pending = null;
        stream._pendingOff = 0;
        if (stream._writeCb !== null) {
          stream._writeCb = null; stream._writeCbNT();
        }
        if (es) {
          stream._writableDone(); return;
        }
        if (deferEs && finishedByte && stream._finalCb !== null && stream._writeCb === null) {
          // node's order: 'wantTrailers' from nghttp2 shutdown callback, THEN Duplex 'finish'
          // via finishWrite's cb. Emit synchronously into stream's emit queue, then hand
          // writable back so _final runs after.
          emitWantTrailers(stream);
          stream._writableDone();
          return;
        }
        break; // a further write may follow
      }
    }
    // Write callback asked _driveW for next chunk; trampoline defers that to the active loop,
    // so do not finalize END_STREAM here while queued bytes are owed -- outer loop frames them
    // first.
    if (stream._driveAgain) {
      return;
    }
    // Framed and finalizing: close with END_STREAM unless the GET put it on HEADERS already.
    if (stream._pending === null && stream._finalCb !== null && stream._writeCb === null
      && !stream._endSent) {
      if (stream._endOnHeaders) {
        stream._writableDone(); return;
      }
      if (deferEs) {
        emitWantTrailers(stream);
        stream._writableDone();
        return;
      }
      this._frame(DATA, F_END_STREAM, stream.id, null, false);
      stream._writableDone();
    }
  }

  // Trailer HEADERS+END_STREAM for a stream whose last DATA withheld END_STREAM
  // (waitForTrailers), called by Http2ClientStream.sendTrailers(). Mirrors server
  // lib/Http2Stream.js: encode fields through session HPACK encoder (never a pseudo-header),
  // hand to _sendHeaders end=true.
  _sendTrailers(stream, trailers) {
    if (this.destroyed || stream.destroyed) {
      return;
    }
    const list = [];
    this._singlesSeen = [];
    const src = trailers === undefined || trailers === null ? {} : trailers;
    // never-indexed mark rides trailers param's sensitiveHeaders symbol as on a request
    // (buildNgHeaderString reads it in both shapes).
    const neverList = sensitiveList(src);
    if (Array.isArray(src)) {
      for (let i = 0; i + 1 < src.length; i += 2) {
        this._addField(list, neverList, src[i], src[i + 1], true);
      }
    } else {
      const keys = Object.keys(src);
      for (let i = 0; i < keys.length; i++) {
        this._addField(list, neverList, keys[i], src[keys[i]], true);
      }
    }
    // RFC 9113 8.1: trailer block carries no pseudo-header; _addField throws
    // ERR_HTTP2_PSEUDOHEADER_NOT_ALLOWED, as node does.
    const block = this._encodeRequest(list);
    const bound = sentBound;
    if (block.length === 0) {
      // Empty trailer map is not a HEADERS frame: the END_STREAM withheld from the body rides a
      // zero-length DATA (server rule in lib/Http2Stream.js sendTrailers, measured vs node). A
      // pending table-size update makes the block non-empty, never dropped here. With padding
      // enabled the empty DATA from end() carries a pad-length octet, visible on the wire ahead
      // of END_STREAM (measured node 26).
      if (this._padding !== f.PADDING_NONE) {
        this._frame(DATA, 0, stream.id, null, false);
      }
      this._frame(DATA, F_END_STREAM, stream.id, null, false);
    } else {
      if (this._sendHeaders(stream.id, block, true, bound, false)) {
        // END_STREAM never went out; _refuseBlock's deferred close finishes the writable half.
        return;
      }
    }
    stream._endSent = true;
    this._flush();
  }

  // ---- inbound ----------------------------------------------------------------
  // Parse loop lives in Http2Session; here the client's DATA accounting and role hooks.
  // Request stream stays in the table until its response ends; shared path used to drop it
  // inline at both END_STREAM sites.
  _dropEndedStream(sid) {
    this._dropStream(sid, true);
  }

  // PUSH_PROMISE block reuses HEADERS assembly machinery. Promise id belongs to the block being
  // finished; opening flags reach 'response' through shared block dispatch.
  _takeHeaderPush() {
    const push = this._hdrPush;
    this._hdrPush = 0;
    return push;
  }

  _deliverHeaderBlock(sid, end, flags, push, block, pieces, from, to) {
    if (push !== 0) {
      this._processPushPromise(sid, push, pieces !== null ? pieceConcat(pieces, from, to) : block);
    } else if (pieces !== null) {
      this._processBlockPieces(sid, end, pieces, from, to, flags);
    } else {
      this._processHeaders(sid, end, block, flags);
    }
  }

  // DATA on a stream whose response the peer already ended (client half-closed(remote)):
  // node ends the connection with GOAWAY(STREAM_CLOSED), debug "DATA: stream in half-closed(remote)",
  // ERR_HTTP2_ERROR "Protocol error" on stream then session before their closes, no RST_STREAM
  // and no connection credit (measured node v26.15.0). The server's same-named method is
  // role-specific (lib/server/Http2ServerSession.js, _lastClosedStream) and cannot be shared.
  _fatalDataAfterEos(sid, stream) {
    if (stream !== undefined) {
      this._purgeQueued(new Set([sid]));
    }
    this._fatal(STREAM_CLOSED, 'DATA: stream in half-closed(remote)', 'ERR_HTTP2_ERROR',
      'Protocol error', -505);
  }

  // Checks and accounting a DATA frame gets before payload hand-over. Split out of
  // _onDataFrame: a payload straddling two reads is delivered as many pieces as reads but is
  // ONE frame -- window and invalid-frame budget decided once for the whole payload before the
  // first piece reaches the app. Returns the stream, or undefined when not delivered.
  // Both call sites (lib/Http2Session.js _onDataFrame and _beginFramePieces/_feedFragPayload)
  // call this once per frame, so a fatal is decided on the first piece, not repeated per read.
  _accountData(sid, l, flags) {
    const stream = this._streams.get(sid);
    if (stream === undefined) {
      // RFC 9113 5.1/6.9: DATA naming an idle stream is a connection error, but bytes for
      // an id this client used and retired are discarded WITH connection credit, or a peer
      // could stall every live stream with frames for dead ids. Measured node v26.15.0:
      // sid 0 -> GOAWAY(PROTOCOL_ERROR) "DATA: stream_id == 0"; an even id above the highest
      // PUSH_PROMISE id or an odd id above the highest id we opened -> "DATA: stream in idle";
      // closed/reset/skipped ids at or below those lines -> silent discard + WINDOW_UPDATE(0).
      if (sid === 0) {
        this._fatal(PROTOCOL_ERROR, 'DATA: stream_id == 0');
        return undefined;
      }
      if ((sid & 1) === 0 ? sid > this._maxPushSid : sid > this._nextSid - 2) {
        this._fatal(PROTOCOL_ERROR, 'DATA: stream in idle');
        return undefined;
      }
      this._connRecvUsed += l;
      return undefined;
    }
    // nghttp2_http.c expect_response_body(): 1xx, 204 and 304 responses carry no body, so
    // DATA on one fails nghttp2_http_on_data_chunk with NGHTTP2_ERR_PROTO. node's
    // Http2Session::OnInvalidFrame escalates it to a session fatal: GOAWAY(INTERNAL_ERROR),
    // ERR_HTTP2_ERROR "Protocol error", rstCode 2, no RST_STREAM, no 'data'/'end'
    // (measured v26.15.0). This is the one pre-delivery point shared by whole and split frames.
    if (l > 0 && stream._bodyForbidden === true) {
      this._fatal(INTERNAL_ERROR, '', 'ERR_HTTP2_ERROR', 'Protocol error');
      return undefined;
    }
    // A response END_STREAM ended the remote half. Local still open = node's
    // half-closed(remote) connection error; both halves done = nghttp2 has closed the id
    // even while the Duplex finishes, so node discards and credits (the HEADERS analogue
    // in _processHeaders). Body-forbidden stays first: a 204/304 DATA is INTERNAL_ERROR
    // on node even though its response already carried END_STREAM.
    if (stream._rEof) {
      if (!stream._endSent) {
        this._fatalDataAfterEos(sid, stream);
        return undefined;
      }
      this._connRecvUsed += l;
      return undefined;
    }
    // Zero-length DATA without END_STREAM is one of two frame classes nghttp2 counts against
    // maxSessionInvalidFrames (node_http2.cc HandleDataFrame). On trip, stream and session both
    // report node's custom error code, session answers GOAWAY(INTERNAL_ERROR) with no debug data.
    if (l === 0 && (flags & F_END_STREAM) === 0 && this._recordInvalidFrame()) {
      const err = httpErr('ERR_HTTP2_TOO_MANY_INVALID_FRAMES', TOO_MANY_INVALID_FRAMES);
      stream.destroy(err);
      this._fatal(INTERNAL_ERROR, '', 'ERR_HTTP2_TOO_MANY_INVALID_FRAMES',
        TOO_MANY_INVALID_FRAMES);
      return undefined;
    }
    // Connection-level credit is owed when the bytes leave the wire for the readable
    // (RFC 9113 6.9): accrue _connRecvUsed on arrival, release once per read batch in
    // _creditRecv. The stream's share is NOT credited yet -- _emitData debits
    // stream._recvUsed and _consume releases it only as the app takes the bytes.
    if (l > 0) {
      this._connRecvUsed += l;
    }
    return stream;
  }

  // No first-frame-is-SETTINGS rule here: a protocol-strictness change, needs its own node
  // comparison. Frame-size fatal keeps the client's message (server names the same violation
  // with a different debug string and ERR_HTTP2_ERROR on the session).
  _frameTooLarge() {
    this._fatal(FRAME_SIZE_ERROR, 'frame larger than our advertised max frame size');
  }

  _endBatch() {
    this._inBatch = false;
    // One credit pass per read batch, like the server: WINDOW_UPDATEs accrued during arrival
    // and consumption leave as one unit, behind any frame staged in this batch.
    this._creditRecv();
    this._flush();
  }

  // Stream-level credit (base _consume owns the common accounting and the outside-batch
  // pass). Bytes still in the readable never earn a stream WINDOW_UPDATE: an unread body
  // stalls its peer at the advertised stream window (measured node v26.15.0).
  // nghttp2's session_update_consumed_size runs on every consumption: at the default 0.5
  // multiplier the whole consumed amount leaves once it crosses half the stream window
  // (32768 then 32767 on 16 KiB frames). Updates coalesce in _wuBuf and leave as one write
  // at _endBatch. _debt tracks only carried credit for teardown (_removeDebt).
  _creditStream(stream) {
    if (!stream._debtMarked) {
      stream._debtMarked = true;
      this._debt.push(stream);
    }
    const inc = this._creditGrant(stream._unannounced,
      this._streamCreditThreshold, this._streamCreditCap, true);
    if (inc > 0) {
      stream._unannounced -= inc;
      this._windowUpdate(stream.id, inc);
    }
    if (stream._unannounced === 0) {
      this._removeDebt(stream);
    }
  }
  // Outside a read batch (a timer-driven reader or resume()) no _endBatch follows:
  // run the credit pass in the same turn so the peer never stalls.
  _creditPass() {
    this._creditRecv();
  }

  // Connection step: credit is owed on arrival, independent of app consumption; step = half
  // INITIAL connection window seeded into _effectiveLocalWindowSize -- 65535 default,
  // connectionWindowSize option. Right after a release peer's available budget equals that
  // initial value, so half can never starve it. A step from growing _connRecvWin deadlocks
  // (measured peer window 0 while remaining read 114687). SIZE tracked apart from unannounced
  // share (`_connRecvWin` vs `_connRecvUsed`): peer may fill their difference, release due
  // when EITHER half-step says so OR difference drops under step. Size moves only via
  // connectionWindowSize and setLocalWindowSize; release restores availability, does not grow
  // window (state.localWindowSize returns to the window size after each release).
  _creditStep() {
    return this._effectiveLocalWindowSize;
  }
  _creditConnectionDue(used, half) {
    return this._connRecvWin - used < half;
  }

  // Return flow-control credit (RFC 9113 6.9) once per read batch, connection first then
  // streams (node's wire order). Not every octet is worth a frame: eager one-frame-per-DATA
  // measured far slower: #32 in OPTIMIZATION.md. _creditGrant() is the one cadence hook;
  // stream credit was released per consumption in _creditStream, so only the batched
  // connection updates are pending in _wuBuf here.
  _creditRecv() {
    // Early exit when nothing is due: arrival below the connection threshold and no
    // credit updates or anti-deadlock release pending.
    const half = this._creditStep() >> 1;
    if (this._wuLen === 0
      && this._connRecvUsed < this._connCreditThreshold
      && this._connRecvWin - this._connRecvUsed >= half) {
      return;
    }
    this._creditConnection();
    // Pass output leaves as one unit. Two exits by whether anything of ours is unflushed: with
    // queue and stage empty and a batch in flight, credit goes straight to socket -- through
    // _outQ it would wait a whole poll cycle for _onWritten (bench/client measured the 256 kB
    // download paying that on every half-window step). Otherwise copy into staging behind
    // existing bytes, so a HEADERS in this batch is not overtaken by its own WINDOW_UPDATE.
    // Direct write hands a COPY, not a view of _wuBuf (rewritten next pass): a socket-owned
    // chunk (partial write, TLS encrypt at flush) must not read changed bytes -- AGENTS.md 5
    // issued-buffer rule. One allocation per credit batch replaces one per update.
    // Inside a read batch _endBatch owns the single flush; outside it (a timer-driven
    // reader or resume()) the pass flushes in the same turn so credit never stalls.
    if (this._wuLen !== 0 && !this._inBatch) {
      if (this._writing && this._open && this._started && this._outLen === 0
        && this._socket.writable) {
        // Copy, not a view (reason above), via allocUnsafe not Buffer.from(subarray): pooled
        // allocation cheaper for a fresh buffer: #18 in OPTIMIZATION.md.
        const out = Buffer.allocUnsafe(this._wuLen);
        f.copyInto(out, 0, this._wuBuf, 0, this._wuLen);
        this._socket.write(out);
      } else {
        this._need(this._wuLen);
        f.copyInto(this._stage, this._stageLen, this._wuBuf, 0, this._wuLen);
        this._stageLen += this._wuLen;
        this._outLen += this._wuLen;
        this._schedule();
      }
      this._wuLen = 0;
    }
  }

  // False when torn down mid-read (parse loop stops), true to continue; _fatal and stream
  // teardown set _open false.
  _handle(type, flags, sid, buf, start, len) {
    // RFC 9113 6.10: only CONTINUATION may follow a HEADERS that lacks END_HEADERS.
    if (this._hdrSid !== -1 && type !== CONTINUATION) {
      return this._fatal(PROTOCOL_ERROR, 'frame interleaved with an unfinished header block');
    }
    switch (type) {
      case SETTINGS:
        if (sid !== 0) {
          return this._fatal(PROTOCOL_ERROR, 'SETTINGS with a non-zero stream id');
        }
        if (flags & F_ACK) {
          if (len !== 0) {
            return this._fatal(FRAME_SIZE_ERROR, 'SETTINGS ACK must be empty');
          }
          if (this._settingsPending > 0) {
            this._settingsPending--;
          }
          this.pendingSettingsAck = this._settingsPending > 0;
          // node's settingsCallback (core.js): ACK answers oldest submit, callback gets (null,
          // localSettings, duration); 'localSettings' on EVERY ack, including the connection's
          // own first (no callback). Measured live node 26 client vs raw peer: two ACKs -> two
          // events, one callback, order event, callback, event.
          const entry = this._settingsAcks.shift();
          if (entry !== undefined) {
            for (let i = 0; i < entry.values.length; i += 2) {
              this.localSettings[entry.values[i]] = entry.values[i + 1];
            }
            this.localSettings.maxHeaderSize = this.localSettings.maxHeaderListSize;
            this._resetCreditSteps();
            if (typeof entry.cb === 'function') {
              // duration is not elapsed time: node reports monotonic clock reading in ms.
              // Measured: submit 120 ms earlier answered 524545981.423 where
              // Number(process.hrtime.bigint())/1e6 read 524545981.445; a call 200 ms later
              // tracked the clock, not the interval. Match the reading, not a delta.
              entry.cb(null, this.localSettings, Number(process.hrtime.bigint()) / 1e6);
            }
          }
          // node isolates a listener throw here (settingsCallback, MakeCallback): measured
          // v26.15.0, one uncaughtException, session survives, no GOAWAY, batch continues.
          isolateAppCallback(() => this.emit('localSettings', this.localSettings));
          return this._open;
        }
        if (this._ackFlooded()) {
          return this._open;
        }
        this._applySettings(buf, start, len);
        // node isolates a listener throw here (onSettings, MakeCallback): measured v26.15.0,
        // one uncaughtException per SETTINGS, session survives, no GOAWAY, batch continues.
        isolateAppCallback(() => this.emit('remoteSettings', this.remoteSettings));
        this._frame(SETTINGS, F_ACK, 0, null, false);
        return this._open;
      case PING:
        if (sid !== 0) {
          return this._fatal(PROTOCOL_ERROR, 'PING with a non-zero stream id');
        }
        if (len !== 8) {
          return this._fatal(FRAME_SIZE_ERROR, 'PING payload must be 8 octets');
        }
        if (flags & F_ACK) {
          // the oldest ping this side has outstanding, in node's queue order (see _pingQ)
          const entry = this._pingQ.shift();
          if (entry !== undefined) {
            // node's callback shape (err, duration, pong): duration ms, pong echoed 8-octet
            // buffer.
            const duration = Number(process.hrtime.bigint() - entry.at) / 1e6;
            // Pong goes to app, which may keep it: a piece-wise PING ACK got a fresh buffer
            // for parse, not reused, so the view does not move under app (AGENTS.md 5 issued
            // buffers stay valid); node's C++ copy is fresh too.
            // Fresh 8-octet buffer; allocUnsafe not Buffer.from(subarray) (#18), f.copyInto not
            // buf.copy: at eight octets native call's JS validation floor is the whole cost
            // (26.0 ns against 12.1, #56). Length check above load-bearing: copy clamps a range
            // past the source, stores do not.
            const pong = Buffer.allocUnsafe(8);
            f.copyInto(pong, 0, buf, start, start + 8);
            entry.cb(null, duration, pong);
          }
        } else {
          if (this._ackFlooded()) {
            return this._open;
          }
          // Peer-originated PING answered then handed to app: node's onPing runs on both halves,
          // emits ('ping', payload). Payload its own buffer, not a socket view (app may keep it,
          // AGENTS.md 5); same octets go into ACK, which _frame copies to staging.
          const payload = Buffer.allocUnsafe(8);
          f.copyInto(payload, 0, buf, start, start + 8);
          this._frame(PING, F_ACK, 0, payload, true);
          // node isolates a listener throw here (onPing, MakeCallback): measured v26.15.0,
          // one uncaughtException, session survives, no GOAWAY, later frames still delivered.
          isolateAppCallback(() => this.emit('ping', payload));
        }
        return this._open;
      case HEADERS:
        this._beginHeaders(sid, flags, buf, start, len);
        return this._open;
      case CONTINUATION:
        if (this._hdrSid !== sid) {
          return this._fatal(PROTOCOL_ERROR, 'CONTINUATION without HEADERS');
        }
        if (++this._hdrCont > MAX_CONTINUATIONS) {
          return this._fatal(PROTOCOL_ERROR, 'CONTINUATION: too many frames for one block');
        }
        this._headerContinuationFlags(flags);
        this._appendHdr(buf, start, len);
        if (flags & F_END_HEADERS) {
          this._finishHeaders();
        }
        return this._open;
      case DATA:
        this._onDataFrame(sid, flags, buf, start, len);
        return this._open;
      case WINDOW_UPDATE:
        if (len !== 4) {
          return this._fatal(FRAME_SIZE_ERROR, 'WINDOW_UPDATE payload');
        }
        this._onWindowUpdate(sid, buf.readUInt32BE(start) & 0x7fffffff);
        return this._open;
      case RST_STREAM:
        if (len !== 4) {
          return this._fatal(FRAME_SIZE_ERROR, 'RST_STREAM payload');
        }
        this._onRst(sid, buf.readUInt32BE(start));
        return this._open;
      case GOAWAY:
        return this._onGoaway(buf, start, len);
      case PRIORITY:
        if (len !== 5) {
          return this._fatal(FRAME_SIZE_ERROR, 'PRIORITY payload must be 5 octets');
        }
        if (sid === 0) {
          return this._fatal(PROTOCOL_ERROR, 'PRIORITY on stream 0');
        }
        this._chargeGlitch(); // nghttp2 1.71 session_update_glitch_ratelim
        return this._open; // contents deprecated (RFC 9218)
      case PUSH_PROMISE:
        return this._beginPushPromise(sid, flags, buf, start, len);
      case ALTSVC: {
        // RFC 7838: informational frame. Malformed content discarded, never fatal ("unknown
        // type 10 is ignored" test stays green). Event carries decoded field value, origin
        // (URL origin string, '' on a specific stream) and stream id.
        const a = parseAltSvc(buf, start, len);
        if (a !== null) {
          // node isolates a listener throw here (onAltSvc, MakeCallback): measured v26.15.0
          // on a live client, one uncaughtException, session survives, no GOAWAY.
          isolateAppCallback(() => this.emit('altsvc', a.alt, a.origin, sid));
        }
        return this._open;
      }
      case ORIGIN: {
        // RFC 8336: server asserts an origin authoritative for this connection. TLS only;
        // malformed discarded, never fatal. core.js onOrigin adds every origin, applies
        // maxOriginSetSize cap, destroys with ERR_HTTP2_TOO_MANY_ORIGINS on overflow, then emits
        // 'origin' once with the whole array.
        const os = parseOrigins(buf, start, len);
        if (os === null) {
          return this._open;
        }
        if (!this.encrypted || this.destroyed) {
          return this._open;
        }
        const set = this._initOriginSet();
        for (let i = 0; i < os.length; i++) {
          if (set.size >= this._maxOriginSetSize) {
            const err = new Error(
              'The server sent more ORIGIN frames than the allowed number of ' +
              `${this._maxOriginSetSize}`);
            err.code = 'ERR_HTTP2_TOO_MANY_ORIGINS';
            this.destroy(err);
            return this._open;
          }
          set.add(os[i]);
        }
        // node isolates a listener throw here (onOrigin, MakeCallback): measured v26.15.0
        // over TLS, one uncaughtException, session survives, no GOAWAY, peer still served.
        isolateAppCallback(() => this.emit('origin', os));
        return this._open;
      }
      default:
        // RFC 9113 5.5: discard unknown; nghttp2 1.71 charges the discard to the
        // glitch bucket, so the 10001st inside one second is fatal on both roles.
        this._chargeGlitch();
        return this._open;
    }
  }

  _checkSettingsCount(len) {
    if (len / 6 > MAX_SETTINGS_ENTRIES) {
      this._fatal(PROTOCOL_ERROR, 'SETTINGS: too many entries');
      return false;
    }
    return true;
  }

  // RFC 9113 6.5.2: server MUST NOT send SETTINGS_ENABLE_PUSH=1 -- only a client may enable
  // push -- receiving 1 is PROTOCOL_ERROR (measured on node: GOAWAY(PROTOCOL_ERROR)). Server
  // sending 0 is legal: node reads `enablePush: false`, session stays up. Value decides, not
  // presence; test/inbound-limits.test.js pins 1, too-many-settings port drives
  // settings({enablePush:false}).
  // Extended CONNECT cannot be turned off once advertised: node ends session with
  // ERR_HTTP2_ERROR "Protocol error" on SETTINGS_ENABLE_CONNECT_PROTOCOL=0 after 1 (measured,
  // test/upstream/connect-method-extended-cant-turn-off.test.js). Fatal deferred to an immediate:
  // SETTINGS must finish ('remoteSettings' still reports the submit-time value); a tick would
  // run before the request's promise microtasks and report ERR_HTTP2_INVALID_SESSION.
  // _fatal() supplies GOAWAY, session error, request error with rstCode 2.
  _validatePeerSetting(id, value, seen) {
    if (id === 0x2 && value === 1) {
      this._fatal(PROTOCOL_ERROR, 'SETTINGS_ENABLE_PUSH from server');
      return false;
    }
    if (id === 0x8 && value === 0 && seen.enableConnectProtocol === true) {
      setImmediate(() => this._fatal(PROTOCOL_ERROR,
        'SETTINGS: server attempted to disable SETTINGS_ENABLE_CONNECT_PROTOCOL'));
    }
    return true;
  }

  // A window delta on this half can also free a stream stalled for lack of room.
  _afterWindowDelta(s) {
    this._pump(s);
  }
  // New SETTINGS_MAX_CONCURRENT_STREAMS may open a slot (a raised limit frees several); frame
  // can also end a pending-ack wait and unblock queued sends.
  _afterSettings() {
    this._drainQueue();
    for (const s of this._streams.values()) {
      this._pump(s);
    }
  }


  // ---- PUSH_PROMISE (RFC 9113 6.6) --------------------------------------------
  // Server promises a resource on a client-owned (odd) stream: 4-octet promised even id +
  // HPACK request-header block. Same CONTINUATION rules as HEADERS, so assembly machinery
  // (_hdrSid/_hdrLen/_appendHdr/_finishHeaders) reused with _hdrPush holding the promised id
  // to route the finish to _processPushPromise.
  _beginPushPromise(sid, flags, buf, start, len) {
    // RFC 9113 6.6: PUSH_PROMISE MUST be on a client-initiated (odd) stream, open or
    // half-closed(remote). Stream 0 or even id = connection error (measured node v26.12.1:
    // GOAWAY(PROTOCOL_ERROR)).
    if (sid === 0 || (sid & 1) === 0) {
      return this._fatal(PROTOCOL_ERROR, 'PUSH_PROMISE on a non-client stream');
    }
    // RFC 9113 6.6: SETTINGS_ENABLE_PUSH=0 makes receipt a PROTOCOL_ERROR connection error
    // (measured on node).
    if (!this.localSettings.enablePush) {
      return this._fatal(PROTOCOL_ERROR, 'PUSH_PROMISE with push disabled');
    }
    if (len < 4) {
      return this._fatal(FRAME_SIZE_ERROR, 'PUSH_PROMISE payload too short');
    }
    let p = start;
    let l = len;
    if (flags & F_PADDED) {
      if (len < 1) {
        return this._fatal(PROTOCOL_ERROR, 'padded PUSH_PROMISE with an empty payload');
      }
      const pad = buf[p];
      p += 1;
      l -= 1 + pad;
      if (l < 4) {
        return this._fatal(PROTOCOL_ERROR, 'pad larger than the PUSH_PROMISE payload');
      }
    }
    const promisedSid = buf.readUInt32BE(p) & 0x7fffffff;
    p += 4;
    l -= 4;
    // The promised id must be even and non-zero (RFC 9113 6.6).
    if (promisedSid === 0 || (promisedSid & 1) !== 0) {
      return this._fatal(PROTOCOL_ERROR, 'PUSH_PROMISE promised id is not even');
    }
    // A promised id already in use is a connection error (RFC 9113 5.1.1).
    if (this._streams.has(promisedSid)) {
      return this._fatal(PROTOCOL_ERROR, 'PUSH_PROMISE promised id already in use');
    }
    this._hdrCont = 0;
    if (flags & F_END_HEADERS) {
      this._processPushPromise(sid, promisedSid, buf.subarray(p, p + l));
      return this._open;
    }
    this._hdrSid = sid;
    this._hdrEnd = false;
    this._hdrPush = promisedSid;
    this._hdrLen = 0;
    this._appendHdr(buf, p, l);
    return this._open;
  }

  // Decode promise block and create pushed stream. HPACK MUST be decoded even if the app
  // refuses the push: dynamic table advances for every block on the connection.
  _processPushPromise(parentSid, promisedSid, block) {
    const flat = FLAT;
    try {
      this._decoder.decode(block, 0, block.length, flat);
    } catch (err) {
      if (err instanceof HPackError) {
        this._fatal(COMPRESSION_ERROR, err.message);
      } else {
        throw err;
      }
      return;
    }
    const fields = flat.items;
    let fcount = flat.count;
    let flags = this._decoder.neverCount > 0 ? this._decoder.neverFlags : null;
    const filtered = filterFieldValues(fields, fcount, flags, this._strictWhitespace);
    fcount = filtered.count;
    flags = filtered.flags;
    // maxReservedRemoteStreams: pushed stream reserved until response HEADERS arrive (measured:
    // releases on HEADERS, not 'end'). Over cap: refuse with RST_STREAM(CANCEL), create no stream;
    // late HEADERS/DATA silently discarded below (_maxPushSid). nghttp2 refuses the same way;
    // block decoded either way, HPACK state advances.
    let reserved = 0;
    for (const s of this._streams.values()) {
      if (s._pushed && !s.responseEmitted) {
        reserved++;
      }
    }
    if (reserved >= this._maxReservedRemoteStreams) {
      if (promisedSid > this._maxPushSid) {
        this._maxPushSid = promisedSid;
      }
      const body = Buffer.allocUnsafe(4);
      body.writeUInt32BE(CANCEL, 0);
      this._frame(RST_STREAM, 0, promisedSid, body, true);
      return;
    }
    const pushHeaders = this.listenerCount('stream') === 0
      ? null
      : this._toObject(fields, fcount, neverNames(fields, fcount, flags));
    // Pushed stream's writable half pre-ended: client never sends a push body (node:
    // writableEnded=true, writableFinished=true at 'stream' event, measured v26.12.1).
    const stream = new Http2ClientStream(this, promisedSid);
    stream._pushed = true;
    stream.rstCode = 0;
    stream._headersSent = true;
    stream._endSent = true;
    stream._opened = true;
    if (promisedSid > this._maxPushSid) {
      this._maxPushSid = promisedSid;
    }
    this._streams.set(promisedSid, stream);
    // End writable without wire bytes: _pump sees _endSent=true, does nothing; _writableDone
    // fires the Duplex final callback.
    stream.end();
    stream._writableDone();
    // Duplex defers writableFinished to nextTick, but app must see true at 'stream' event
    // (node: measured v26.12.1). Settle now.
    stream._writableState.finished = true;
    // Session 'stream' with (pushedStream, requestHeaders, flags=4); 4 = NGHTTP2_FLAG_END_HEADERS,
    // the only flag PUSH_PROMISE surfaces to JS (measured v26.12.1). Synchronous so the app's
    // 'push' subscription is in place before response HEADERS in the same read batch. Promise
    // headers exist only for that argument, so no listener skips the build -- unobservable
    // either way.
    // node isolates a listener throw here (sessionOnStream, MakeCallback): measured
    // v26.15.0, one uncaughtException, session survives, no GOAWAY, batch continues.
    isolateAppCallback(() => this.emit('stream', stream, pushHeaders, 4));
  }

  _processBlock(sid, end, block, pieces, from, to, flags) {
    const stream = this._streams.get(sid);
    // Field list: scratch backing array on decode, cached copy on shape hit -- both indexed,
    // valid length travels alongside (server session same). blockFlags is the never-indexed
    // marker of the same lines: decoder list on decode, cached snapshot on hit, null if none --
    // neverNames() reads it where _toObject hangs the `sensitiveHeaders` symbol node puts on
    // every inbound object.
    let fields;
    let fcount;
    let blockFlags;
    try {
      if (this.decodeShape(block, pieces, from, to, FLAT, stream !== undefined, true)) {
        const hit = SHAPE_BLOCK.hit;
        // Cached flat array shared by every response of this shape; stream hands it out as
        // third 'response' arg (rawHeaders), app may mutate, so each response gets its own copy.
        // On decode the list is already a per-response slice, needs none.
        fields = hit.flat.slice();
        fcount = fields.length;
        blockFlags = hit.flags;
      } else {
        fields = SHAPE_BLOCK.fields;
        fcount = SHAPE_BLOCK.fcount;
        blockFlags = SHAPE_BLOCK.flags;
        const slot = SHAPE_BLOCK.slot;
        // Stream's field list must outlive this decode: scratch backing array cleared in place
        // by the next one. Shape cache copy is a separate snapshot -- handing the same array to
        // the stream would let a 'response'/'push' listener mutate the cache and poison later
        // responses of that shape. With no cache entry the copy is the stream's own.
        let copy = null;
        const shapes = stream === undefined ? null : this._shapes;
        if (shapes !== null) {
          if (++this._shapeMisses > 64 && this._shapeHits * 4 < this._shapeMisses) {
            this._shapes = null;
          } else {
            if (shapes.size >= MAX_SHAPES) {
              shapes.clear();
            }
            copy = fields.slice(0, fcount);
            // Owned snapshot for the shape cache: allocUnsafe + copyInto, not Buffer.from (#18).
            let blockCopy = null;
            if (block !== null) {
              blockCopy = Buffer.allocUnsafe(block.length);
              f.copyInto(blockCopy, 0, block, 0, block.length);
            }
            shapes.set(slot, {
              block: blockCopy !== null ? blockCopy : pieceConcat(pieces, from, to),
              flat: copy,
              // Snapshot copy, not decoder's live array: next decode clears it in place,
              // this entry survives.
              flags: blockFlags !== null ? blockFlags.slice() : null
            });
          }
        }
        fields = copy !== null ? copy.slice() : fields.slice(0, fcount);
      }
    } catch (err) {
      if (err instanceof HPackError) {
        this._fatal(COMPRESSION_ERROR, err.message);
      } else {
        throw err;
      }
      return;
    }
    // nghttp2 receive filter runs before app sees the block: control-bearing values always drop
    // the field, edge SP/HTAB only under strict validation. Fields compacted in place; flags
    // copied only when a drop requires it.
    const filtered = filterFieldValues(fields, fcount, blockFlags, this._strictWhitespace);
    fcount = filtered.count;
    blockFlags = filtered.flags;
    if (stream === undefined) {
      // HPACK in sync. nghttp2 owns the verdict for a block naming no live stream
      // (session_process_headers_frame -> nghttp2_session_on_request_headers_received,
      // nghttp2_session.c): for a client an idle stream -- any id not sent, odd or even -- is a
      // connection error (NGHTTP2_ERR_PROTO, GOAWAY(PROTOCOL_ERROR) on wire, ERR_HTTP2_ERROR on
      // stream and session); a closed stream at or below last_sent_stream_id is silently ignored
      // (NGHTTP2_ERR_IGN_HEADER_BLOCK). Both measured node v26.12.1
      // (tools/probe-client-unopened-headers.js). Odd ids below _nextSid are the opened-and-closed
      // ones.
      if ((sid & 1) === 1 && sid < this._nextSid) {
        return;
      }
      // Pushed stream app destroyed: late frames silently ignored, session lives (measured node
      // v26.12.1).
      if ((sid & 1) === 0 && sid <= this._maxPushSid) {
        return;
      }
      return this._fatal(PROTOCOL_ERROR, 'response HEADERS on an unopened stream id');
    }
    // nghttp2 drops a block for a stream both wire halves done (client-fatal.test.js: second
    // HEADERS/ES on a completed id). Id stays in _streams until Duplex closes, so the old
    // "no stream" branch misses this shape; without the guard it reads as trailers.
    if (stream._rEof && stream._endSent) {
      return;
    }
    const status = this._refuseHeaders(sid, stream, fields, fcount, end);
    if (status === null) {
      return;
    }
    const sensitive = neverNames(fields, fcount, blockFlags);
    // Response object built at first read, not here (lib/client/Http2ClientStream.js
    // _onHeaders): body-only clients pay no per-response object: #48 in OPTIMIZATION.md.
    // The status came back from _refuseHeaders, which already walks the pseudo fields to
    // vouch for the block (item 109 in OPTIMIZATION.md); a trailer block carries no
    // :status and comes back undefined -- what the old second walk reported; _onHeaders
    // picks the trailer branch off responseEmitted.
    // RFC 8336 2.3 + core.js emitStreamEvent: 421 (Misdirected Request) deletes the request's
    // origin from originSet here -- before 'response' is scheduled, so a handler reading
    // `session.originSet` inside 'response' sees it gone. Helper called for its lazy-seed side
    // effect, as node's `session[kState].originSet = initOriginSet(session)` does: first 421
    // seeds the set from the socket before delete; over h2c both stacks leave it unobservable
    // (encrypted-gated).
    if (status === 421) {
      this._initOriginSet().delete(stream._origin);
    }
    stream._onHeaders(status, fields, fcount, sensitive, end, flags);
    if (end) {
      this._dropStream(sid, true);
    }
  }

  // Response pseudo rules from nghttp2's C layer (nghttp2_http.c
  // nghttp2_http_on_response_headers), not in node's JS; verdicts measured
  // (tools/probe-client-status.js): response without exactly one :status, request-only pseudo on
  // response, any pseudo in trailers (RFC 9113 8.1) -- all the same per-stream verdict:
  // ERR_HTTP2_STREAM_ERROR, RST_STREAM(PROTOCOL_ERROR), session stays up. Returns true when
  // refused, so no header object is built or handed over. nghttp2_http.c's
  // http_response_on_header also refuses :status 101; a 1xx block with END_STREAM fails
  // nghttp2_http_on_remote_end_stream once on_response_headers marked the stream
  // EXPECT_FINAL_RESPONSE. node emits no event for either (measured against a raw peer,
  // pinned in test/client/client-1xx-refusal.test.js). Returns the block's :status code
  // when a response block is accepted, undefined for an accepted trailer block (no
  // status to report) and null when refused -- the caller takes the status from this
  // return instead of a second walk over the same fields (item 109 in OPTIMIZATION.md).
  _refuseHeaders(sid, stream, fields, count, end) {
    // maxHeaderListPairs counts every field, :status included. Each block checked on its own --
    // a 1xx and the later response do not accumulate. Refusal per stream:
    // RST_STREAM(ENHANCE_YOUR_CALM), ERR_HTTP2_STREAM_ERROR, session up (measured v26.12.1).
    if (count / 2 > this._maxHeaderListPairs) {
      this.rstStream(sid, ENHANCE_YOUR_CALM);
      stream._onRst(ENHANCE_YOUR_CALM);
      return null;
    }
    let status = 0;
    let statusCode = 0;
    let bad = null;
    for (let i = 0; i < count; i += 2) {
      const name = fields[i];
      if (name.charCodeAt(0) !== 58) {
        continue;
      }
      // First block = response, exactly one :status; later blocks are trailers, any pseudo
      // malformed (RFC 9113 8.1).
      if (!stream.responseEmitted && name === ':status') {
        status++;
        statusCode = fields[i + 1] | 0;
      } else {
        bad = name;
        break;
      }
    }
    if (stream.responseEmitted) {
      // Trailers legal whenever no pseudo at all -- in particular no :status (node:http2
      // server's addTrailers blocks are the differential case,
      // test/client/client-stream.test.js).
      if (bad === null) {
        return undefined;
      }
    } else if (bad === null && status === 1) {
      // The response: exactly one :status and no other pseudo-header.
      if (statusCode === 101 || (statusCode >= 100 && statusCode < 200 && end)) {
        this.rstStream(sid, PROTOCOL_ERROR);
        stream._onRst(PROTOCOL_ERROR);
        return null;
      }
      return statusCode;
    }
    // Per-stream verdict: RST_STREAM on wire, ERR_HTTP2_STREAM_ERROR on stream, no
    // 'response'/'trailers' event, connection lives on.
    this.rstStream(sid, PROTOCOL_ERROR);
    stream._onRst(PROTOCOL_ERROR);
    return null;
  }


  _onWindowUpdate(sid, inc) {
    if (inc === 0) {
      this._fatal(PROTOCOL_ERROR, 'WINDOW_UPDATE increment of 0'); return;
    }
    // RFC 9113 6.9.1: WINDOW_UPDATE pushing a send window past 2^31-1 is a connection error, not
    // stream error -- nghttp2 ends the whole session for both per-stream and per-connection
    // windows (measured live node v26.12.1 client: GOAWAY(FLOW_CONTROL_ERROR) out, ERR_HTTP2_ERROR
    // on stream and session, stream rstCode NGHTTP2_INTERNAL_ERROR). Without the cap the window
    // absorbs every increment -- an unbounded number a peer controls.
    if (sid === 0) {
      if (this._connSendWin + inc > 0x7fffffff) {
        this._fatal(FLOW_CONTROL_ERROR, 'connection window overflow'); return;
      }
      this._connSendWin += inc;
      for (const s of this._streams.values()) {
        this._pump(s);
      }
      return;
    }
    const stream = this._streams.get(sid);
    if (stream === undefined) {
      return;
    }
    if (stream._sendWin + inc > 0x7fffffff) {
      this._fatal(FLOW_CONTROL_ERROR, 'stream window overflow'); return;
    }
    stream._sendWin += inc;
    if (stream._pending === null) {
      this._pump(stream);
    } else {
      // CVE-2019-9511: the octets are credited above; the WAKE is paced (shared base).
      this._creditWake(stream, inc);
    }
  }

  _onRst(sid, code) {
    // Rapid-reset budget (lib/Http2Session.js _chargeRst): charged per frame received,
    // before the stream lookup. node's client has no such limit (3000 resets in 16 ms,
    // no GOAWAY/error/close), so this is a deliberate divergence; outbound resets this
    // client sends through rstStream() never reach this method and are not charged.
    if (!this._chargeRst()) {
      return;
    }
    const stream = this._streams.get(sid);
    // node's onStreamClose guard (core.js:609): an already-destroyed stream -- including one
    // auto-destroyed on a tick not yet at 'close' -- is gone at C layer, reset ignored. Also one
    // whose two wire halves are done: nghttp2 closed it, no further close callback to JS, so a
    // reset after a completed request keeps rstCode 0 (test/client/client-rst.test.js).
    if (stream === undefined || stream._destroyFlag ||
        (stream._rEof && stream._endSent)) {
      return;
    }
    // Native push(null) schedules 'end' on a nextTick; flush a queued wire EOF synchronously
    // before _onRst emits 'aborted', or the two events invert (client-rst.test.js).
    stream._flushWireEnd();
    this._dropStream(sid);
    stream._onRst(code);
  }

  // Outbound reset: stream abandoned mid-flight (destroy/close) owes peer RST_STREAM. No-op once
  // gone -- including inbound-RST path, where _onRst already dropped it, so we never answer a
  // reset with a reset of our own.
  rstStream(sid, code) {
    const stream = this._streams.get(sid);
    // Both wire halves done = closed in nghttp2 even while Duplex finishes: destroy finds no
    // handle to submit a reset (client-destroy-code.test.js, closed-stream cases).
    if (this.destroyed || !this._open || stream === undefined ||
        (stream._rEof && stream._endSent)) {
      return;
    }
    const body = Buffer.allocUnsafe(4);
    body.writeUInt32BE((code === undefined ? CANCEL : code) >>> 0, 0);
    this._frame(RST_STREAM, 0, sid, body, true);
    this._dropStream(sid);
  }

  _onGoaway(buf, start, len) {
    if (len < 8) {
      this._fatal(FRAME_SIZE_ERROR, 'GOAWAY payload too short'); return this._open;
    }
    const lastStreamID = buf.readUInt32BE(start) & 0x7fffffff;
    const code = buf.readUInt32BE(start + 4);
    let debug = null;
    if (len > 8) {
      // allocUnsafe + copy rather than Buffer.from(subarray) for pooled allocation: #18 in
      // OPTIMIZATION.md.
      debug = Buffer.allocUnsafe(len - 8);
      f.copyInto(debug, 0, buf, start + 8, start + len);
    }
    this._goawayCode = code;
    this._goawayLastStreamID = lastStreamID;
    // node hands third goaway arg undefined when no debug data (not an empty buffer); event
    // shape matches only if we do.
    // node isolates a listener throw here (onGoawayData, MakeCallback): measured v26.15.0,
    // one uncaughtException, session survives, no GOAWAY, teardown still runs.
    isolateAppCallback(() => {
      this.emit('goaway', code, lastStreamID, debug === null || debug.length === 0
        ? undefined : debug);
    });
    // onGoawayData (core.js:770-782) branches on code; the branch is the teardown rule.
    // NO_ERROR begins graceful shutdown regardless of live streams -- "No new streams permitted,
    // but existing streams may close naturally on their own"; closing only on an empty map left
    // the session open when the last stream ended after GOAWAY (measured live node: it closes,
    // h2lean hung). Non-zero destroys at once, ERR_HTTP2_SESSION_ERROR(code) but NO_ERROR on the
    // wire -- node's reason: "there was no error condition on this side of the session that
    // caused the shutdown". Measured live node client: codes 1, 2, 7, 8, lastStreamID 0, 1, 3, 5;
    // session and every open stream error/close in that order, destroyed true, closed false,
    // GOAWAY(0,0) alone, no RST_STREAM. Pinned test/client/client-goaway-inbound.test.js.
    // nghttp2 refuses streams above lastStreamID: every locally-initiated stream closes with
    // NGHTTP2_REFUSED_STREAM, ERR_HTTP2_STREAM_ERROR naming it, rstCode 7, destroyed true,
    // aborted false (writable ended), then session 'close' with no session 'error'. Order measured
    // live with two unanswered requests, lastStreamID 0, 5/5 identical rounds per binary:
    // node 26.12.1 and 26.13.1 refused NEWEST first (id 3 before id 1, the old pin); 24.24.0,
    // 26.14.0, 26.15.0 refuse ASCENDING, as non-zero destroy does. 26.15.0 is reference
    // (AGENTS.md 1), so h2lean walks the map forward. lastStreamID above open ids refuses nothing
    // (h2lean's old behaviour, stays pinned). Without refusal streams lived at rstCode 0 and
    // graceful close waited for work the peer disowned.
    if (code === NO_ERROR) {
      if (lastStreamID < this._nextSid - 2) {
        const refused = [];
        for (const [sid, stream] of this._streams) {
          if ((sid & 1) !== 0 && sid > lastStreamID) {
            refused.push([sid, stream]);
          }
        }
        // Refused streams are dead to peer: nothing staged/queued for them may reach the wire.
        // Mixed batch carved (their frames out, live frames in place) before flush, instead of
        // uncork() flying the whole batch and paying for bytes the peer disowned.
        if (refused.length !== 0) {
          const dead = new Set();
          for (let i = 0; i < refused.length; i++) {
            dead.add(refused[i][0]);
          }
          this._purgeQueued(dead);
        }
        // Client ids opened ascending, so map insertion order is ascending; forward walk is
        // node's refusal on 26.15.0.
        for (let i = 0; i < refused.length; i++) {
          const [sid, stream] = refused[i];
          this._dropStream(sid);
          stream._onRst(REFUSED_STREAM);
        }
      }
      this.close();
    } else {
      this.destroy(httpErr('ERR_HTTP2_SESSION_ERROR',
        `Session closed with error code ${code}`), NO_ERROR);
    }
    return this._open;
  }

  // Credit release: updates due from one batch serialized into session-owned `_wuBuf`, one write
  // at pass end (see _creditRecv); this only appends. Buffer never handed to app, so kept and
  // rewritten: one 13-octet memcpy replaces one Buffer.allocUnsafe plus copy per update, an
  // eight-step download closes with one write instead of eight. Callers must be inside a credit
  // pass -- bytes reach socket only when _creditRecv() empties _wuBuf at sweep end.
  _windowUpdate(sid, inc) {
    if (inc <= 0) {
      return;
    }
    let buf = this._wuBuf;
    if (buf === null) {
      buf = this._wuBuf = Buffer.allocUnsafe(13 * 8);
    }
    const len = this._wuLen;
    if (len + HEADER_LEN + 4 > buf.length) {
      const bigger = Buffer.allocUnsafe((len + HEADER_LEN + 4) * 2);
      f.copyInto(bigger, 0, buf, 0, len);
      buf = this._wuBuf = bigger;
    }
    writeHeader(buf, len, 4, WINDOW_UPDATE, 0, sid);
    buf.writeUInt32BE(inc >>> 0, len + HEADER_LEN);
    this._wuLen = len + HEADER_LEN + 4;
  }

  // ---- session API ------------------------------------------------------------
  // node cancels pings whose pong can no longer arrive with ERR_HTTP2_PING_CANCEL, off synchronous
  // teardown: measured unfired in destroy() and process.nextTick, fired by setImmediate. Without
  // it the callback never runs when the connection dies with a ping outstanding, entry stays.
  _cancelPings() {
    if (this._pingQ.length === 0) {
      return;
    }
    const pending = this._pingQ;
    this._pingQ = [];
    setImmediate(() => {
      for (const entry of pending) {
        entry.cb(pingCancelled());
      }
    });
  }

  // node's settings() takes a settings OBJECT, not a SETTINGS payload (core.js settings() ->
  // submitSettings()). Only named entries go on the wire, ascending setting-id order not key order:
  // measured live node 26 client vs raw peer, {headerTableSize, maxConcurrentStreams, enablePush}
  // arrived headerTableSize=8192, enablePush=0, maxConcurrentStreams=7. Server settings()
  // (lib/server/Http2ServerSession.js) also submits only current call's entries (measured live
  // node server: 5=32768 then 3=5). node copies at the call (submitSettings.bind(this,
  // { ...settings }), core.js), so mutation before a deferred submit changes nothing named;
  // customSettings read at pack time through the same reference.
  _submitSettings(settings, cb) {
    const snapshot = settings && { ...settings };
    const submit = () => {
      // submitSettings returns without submitting on a destroyed session, and the
      // 'connect' listener below can fire after one (core.js).
      if (this.destroyed) {
        return;
      }
      if (this._settingsPending >= this._maxSettingsAck) {
        this.destroy(httpErr('ERR_HTTP2_MAX_PENDING_SETTINGS_ACK',
          'Maximum number of pending settings acknowledgements'));
        return;
      }
      const built = buildSubmission(submissionValues(snapshot || {}),
        snapshot?.customSettings);
      // Custom view accumulates at SUBMIT, not ACK: measured live node client, 'connect'
      // reports submitted customs while named values still read nghttp2's defaults.
      this._addCustomEntries(built.rest);
      // Values applied when THIS submit's ACK arrives, not now: measured live node 26 client
      // for all seven settings, first 'localSettings' event (ACK of connection's own initial
      // frame) still old, second new -- headerTableSize 8192 as [4096, 8192],
      // maxHeaderListSize 1234 as [4294967295, 1234]. Effect at ACK, so the queue entry carries
      // what it will change; a fold lands converted as getSettings reports (buildSubmission's
      // ackValues).
      this._settingsAcks.push({ cb, values: built.ackValues });
      this._frame(SETTINGS, 0, 0, built.body, true);
      this._settingsPending++;
      this.pendingSettingsAck = true;
    };
    // While connecting node defers the whole submit to 'connect' rather than refusing it.
    if (this.connecting) {
      this.once('connect', submit);
      return;
    }
    submit();
  }

  goaway(code, lastStreamID, reason) {
    if (this.destroyed) {
      throw httpErr('ERR_HTTP2_INVALID_SESSION', 'The session has been destroyed');
    }
    if (code === undefined) {
      code = NO_ERROR;
    }
    if (lastStreamID === undefined || lastStreamID === null || lastStreamID <= 0) {
      // node's goaway() defaults lastStreamID to 0; C layer substitutes
      // nghttp2_session_get_last_proc_stream_id (src/node_http2.cc Http2Session::Goaway:
      // `if (lastStreamID <= 0) lastStreamID = ...get_last_proc_stream_id`). For a CLIENT
      // processed streams are server-initiated pushes (even ids), so that number is the highest
      // promised id seen -- _maxPushSid, 0 with no pushes. Deriving from _nextSid named a
      // client-initiated stream the server opened, nghttp2 reads PROTOCOL_ERROR: a graceful
      // close() echo after peer GOAWAY killed the peer's open stream (measured live node: node
      // client sends last=0, h2lean last=1, node server answered ERR_HTTP2_ERROR). C++ substitution
      // applies to an explicitly non-positive id too (node_http2.cc Http2Session::Goaway), so -1
      // is not sent as 0xffffffff.
      lastStreamID = this._maxPushSid;
    }
    // node accepts Buffer and any TypedArray/DataView as opaqueData; keep the older string form
    // too (server's sendGoaway).
    let opaque;
    if (reason !== undefined && reason !== null) {
      opaque = ArrayBuffer.isView(reason)
        ? Buffer.from(reason.buffer, reason.byteOffset, reason.byteLength)
        : Buffer.from(String(reason), 'latin1');
    }
    const tail = opaque === undefined ? 0 : opaque.length;
    const body = Buffer.allocUnsafe(8 + tail);
    body.writeUInt32BE(lastStreamID >>> 0, 0);
    body.writeUInt32BE(code >>> 0, 4);
    if (tail) {
      opaque.copy(body, 8);
    }
    this._frame(GOAWAY, 0, 0, body, true);
    // No closed marking: node's goaway() (core.js:1602-1618) validates, submits, never touches
    // SESSION_FLAGS_CLOSED. Measured live node client: after bare goaway() closed false, next
    // request() reaches wire; h2lean marked closed and refused with ERR_HTTP2_GOAWAY_SESSION.
  }

  _initOriginSet() {
    // Client half of core.js's shared base: same lazy helper, same seed rule. Reads `this.socket`
    // (proxySocket getter, raw socket underneath) for servername/remoteAddress/remotePort/
    // remoteFamily.
    let set = this._originSet;
    if (set === undefined) {
      const socket = this.socket;
      set = this._originSet = new Set();
      let hostName = socket.servername;
      if (hostName === null || hostName === false || hostName === undefined) {
        hostName = socket.remoteFamily === 'IPv6'
          ? `[${socket.remoteAddress}]`
          : socket.remoteAddress;
      }
      let originString = `https://${hostName}`;
      if (socket.remotePort != null) {
        originString += `:${socket.remotePort}`;
      }
      set.add(urlOrigin(originString));
    }
    return set;
  }


  close(code, cb) {
    if (typeof code === 'function') {
      cb = code; code = undefined;
    }
    // close() owns closed flag, goaway() does not (core.js:1653-1657); second close() is a no-op
    // -- guard keeps the goodbye from going twice.
    if (this.closed || this.destroyed) {
      return;
    }
    this.closed = true;
    this._closeRequested = true;
    this.goaway(code === undefined ? NO_ERROR : code);
    this._maybeClose();
    if (typeof cb === 'function') {
      // node's close() always once('close', cb) (core.js:1652): callback follows session 'close',
      // even with no stream opened (test/upstream/client-shutdown-before-connect.test.js).
      this.once('close', cb);
    }
  }

  // node routes an async listener's rejection when EventEmitter captureRejections is on
  // (internal/http2/core.js:1668, shared Http2Session base): 'stream' rejection destroys that
  // stream (for a push, the pushed stream handed to the listener), every other event's destroys
  // the session.
  [EventEmitter.captureRejectionSymbol](err, event, ...args) {
    if (event === 'stream') {
      const stream = args[0];
      // node streams run autoDestroy:false (measured live node: _readableState.autoDestroy false
      // on a pushed stream), so destroy(err) reaches a live Duplex, emits 'error'. h2lean's
      // Http2ClientStream auto-destroys when both halves complete, and streams.destroy() silently
      // drops an error on an already-destroyed stream -- a rejection after a small push body was
      // read closes with no 'error' (upstream capture-rejection block-4, measured live node: node
      // routes 'kaboom', h2lean silent). A destroy(err) landing while autoDestroy is queued loses
      // the error the same way; a flag catches it: a stream not reporting synchronously gets a
      // direct 'error' emit, reproducing node's race behaviour; a still-live stream keeps the
      // normal destroy(err) path and its RST.
      if (stream.destroyed) {
        if (!stream._readableState.errorEmitted && !stream._writableState.errorEmitted) {
          stream.emit('error', err);
        }
        return;
      }
      let reported = false;
      stream.once('error', () => {
        reported = true;
      });
      stream.destroy(err);
      if (!reported) {
        stream.emit('error', err);
      }
    } else {
      this.destroy(err);
    }
  }

  destroy(err, code) {
    if (this.destroyed) {
      return;
    }
    // node's destroy(error = NGHTTP2_NO_ERROR, code) normalizes before closeSession
    // (core.js:1622-1637): a number IS the code, builds ERR_HTTP2_SESSION_ERROR for any non-zero
    // value; an error with no code implies INTERNAL_ERROR. Measured live node client: destroy(8)
    // reports 'Session closed with error code 8' on session and open stream, rstCode 8;
    // destroy(new Error('boom'), 1) keeps caller's error, stream rstCode 1. Code recorded for
    // streams' _destroy derivation as sessionCode.
    if (typeof err === 'number') {
      code = err;
      err = code !== NO_ERROR
        ? httpErr('ERR_HTTP2_SESSION_ERROR', `Session closed with error code ${code}`)
        : undefined;
    }
    if (code === undefined && err != null) {
      code = INTERNAL_ERROR;
    }
    this._destroyCode = code === undefined ? NO_ERROR : code;
    // Goodbye staged before teardown, while goaway() still accepts a call. node's closeSession
    // terminates nghttp2 with this code (core.js:1265 handle.destroy(code, socket.destroyed)):
    // GOAWAY(lastStreamID, code) on the wire before socket goes. Measured live node client:
    // destroy(), destroy(err), destroy(8), destroy(err,1) -- codes 0, 2, 8, 1, last=0 no pushes --
    // and after graceful close() already sent one, so goodbye is not conditional on session being
    // open. Nothing before handshake (_started): destroy while connecting left peer a bare close.
    // Open streams reset all but last. Measured one to four streams: N-1 RST_STREAM ascending,
    // then GOAWAY; one stream no reset, already-destroyed stream not counted. Why last is exempt is
    // in C++ (node_http2.cc / nghttp2), not read -- rule is the wire measurement, not derivation.
    if (this._started) {
      // Non-zero inbound GOAWAY already closed streams in nghttp2: closeSession's stream.destroy
      // finds no handle, submits no reset (core.js:2526, `hasHandle ? kForceRstStream :
      // kNoRstStream`). Measured: zero RST_STREAM for one to three streams, any lastStreamID.
      // nghttp2 half not read; an inbound NO_ERROR GOAWAY leaves handles alive, destroy(err) after
      // one does reset (RST(1,2)).
      // _fatal already sent a terminal GOAWAY: node's closeSession destroys the stream
      // handles with that code (core.js:1256-1282), so Http2Stream._destroy passes
      // kNoRstStream (core.js:2595) and zero RST_STREAMs reach the wire.
      if (!this._goawayTerminal && (this._goawayCode === null
        || this._goawayCode === NO_ERROR)) {
        // Reset code is the stream's own derivation, not the goodbye's. Http2Stream._destroy
        // (core.js:2504-2521) reads sessionCode = goawayCode || destroyCode, falls back to the
        // error only when zero: AbortError to CANCEL, else INTERNAL_ERROR. Measured live node
        // client: destroy(new Error('boom'), 0) puts RST_STREAM(2) beside GOAWAY(0) -- explicit
        // zero does not zero the resets.
        const sessionCode = this._goawayCode || this._destroyCode;
        let rst = sessionCode;
        if (err != null && !sessionCode) {
          rst = err instanceof AbortError ? CANCEL : INTERNAL_ERROR;
        }
        const open = [...this._streams.keys()];
        for (let i = 0; i < open.length - 1; i++) {
          const body = Buffer.allocUnsafe(4);
          body.writeUInt32BE(rst >>> 0, 0);
          this._frame(RST_STREAM, 0, open[i], body, true);
        }
      }
      // Fatal inbound frame already sent terminal GOAWAY in _fatal: node does not answer a
      // refused frame with a second goodbye. Graceful close()/goaway() differ -- destroy() still
      // sends one.
      if (!this._goawayTerminal) {
        this.goaway(this._destroyCode);
      }
    }
    // node's closeSession clears the idle timeout BEFORE setting SESSION_FLAGS_DESTROYED:
    // setTimeout() is a no-op once destroyed, so an armed timer would keep the session
    // reachable and `timeout` would still read its delay at 'close'. Measured v26.15.0:
    // after destroy node reports timeout 0 and no 'timeout' listeners; the server half
    // already does the same (lib/server/Http2ServerSession.js).
    this.setTimeout(0);
    this.destroyed = true;
    // closed stays false: node's destroy() never sets SESSION_FLAGS_CLOSED, only close() does
    // (core.js:1657); live node client reports closed false sync and after teardown, for destroy()
    // and inbound GOAWAY.
    this._open = false;
    this._closeError = err || null;
    this._destroyScheduled = true;
    for (const s of this._streams.values()) {
      if (!s.destroyed) {
        s.destroy(err);
      }
    }
    this._streams.clear();
    this._clearWakeTimer();
    this._cancelPings();
    this.removeAllListeners('timeout');
    // Requests whose HEADERS never went on the wire are cancelled, NOT handed the session's
    // error: node distinguishes (internal/http2/core.js:1254-1260,
    // state.pendingStreams.forEach((stream) => stream.destroy(cancel))) so the app can tell
    // "never sent" from "connection broke". Measured TLS handshake failure: node answers a queued
    // request with ERR_HTTP2_STREAM_CANCEL before the session error, h2lean used to be silent.
    if (this._queuedReq !== null && this._queuedReq.length > 0) {
      for (const r of this._queuedReq) {
        if (!r.stream.destroyed) {
          r.stream.destroy(cancelErr(err));
        }
      }
      this._queuedReq = null;
    }
    for (const r of this._outboundQueue) {
      if (!r.stream.destroyed) {
        r.stream.destroy(cancelErr(err));
      }
    }
    // Reassigned, not length-cleared: #38 in OPTIMIZATION.md.
    this._outboundQueue = [];
    const socket = this._socket;
    // Goodbye must reach socket before it goes: destroy() used to drop staged batch
    // (_discardOut), peer saw a bare close. Batch handed over as _fatal hands over GOAWAY, end()
    // flushes it ahead of FIN.
    this._commit();
    const batch = this._outQ;
    this._outQ = [];
    this._outLen = 0;
    // Buffers handed to socket with NO callback, terminal close follows: socket may still read
    // them after return. Never pool them: drop both lists, dying session retains nothing.
    this._pending = [];
    this._returning = null;
    // _commit drops stage only when it held bytes; _discardOut and this drop it either way.
    this._stage = null;
    this._stageLen = 0;
    if (batch.length !== 0 && socket.writable && !socket.destroyed) {
      if (batch.length === 1) {
        socket.write(batch[0]);
      } else {
        socket.cork();
        for (let i = 0; i < batch.length - 1; i++) {
          socket.write(batch[i]);
        }
        socket.write(batch[batch.length - 1]);
        socket.uncork();
      }
    }
    if (!socket.destroyed) {
      // Bytes already handed to socket (fatal GOAWAY from _fatal) flushed by end() before FIN;
      // an outright destroy() drops them when a write is still in flight. With nothing queued,
      // destroy is the immediate kill.
      if (socket.writable && !socket.writableEnded && socket.writableLength > 0) {
        socket.end();
      } else {
        socket.destroy();
      }
    }
    this._tick(() => {
      if (!this._closeEmitted) {
        this._emitClose(err);
      }
    });
  }

  // Client idle timer is a native handle: callback clears the stored handle before emitting;
  // only the server auto-destroys on timeout with no application listener (core.js
  // sessionOnTimeout).
  _clearIdleTimer() {
    clearTimeout(this._idleTimer);
  }
  _armIdleTimer(ms) {
    return setTimeout(() => {
      this._idleTimer = null;
      this.emit('timeout');
    }, ms);
  }
  // node's session[kUpdateTimer] (core.js:1453-1456), called from stream writes
  // (core.js:2215-2222, 2390): a trickled upload counts as activity and holds off the idle
  // deadline. A destroyed session has no timer (destroy() disarms before setting destroyed).
  _touchIdleTimer() {
    if (!this.destroyed && this._idleTimer) {
      this._idleTimer.refresh();
    }
  }

  _setNextStreamIdTail(id) {
    this._nextSid = id;
  }

  _localWindowTail(size) {
    // core.js:1462 -> nghttp2_session_set_local_window_size on stream 0: a raise grants the peer
    // WINDOW_UPDATE(0, size - available), live window becomes size; a decrease moves only the
    // advertised stream window (nghttp2 never reclaims connection credit). Measured v26.14.0: 2^20
    // on 'connect' sends WU(0,983041), eff/live 1048576/1048576; 20 leaves live 65535. Without the
    // grant release step becomes size>>1 (524288), unreachable against the peer's 65535 budget:
    // download stalls at 65535 octets.
    this._effectiveLocalWindowSize = size;
    this._resetCreditSteps();
    const available = this._connRecvWin - this._connRecvUsed;
    if (size > available) {
      const wu = Buffer.allocUnsafe(4);
      wu.writeUInt32BE(size - available, 0);
      this._frame(WINDOW_UPDATE, 0, 0, wu, true);
      // Keep availability = _connRecvWin - _connRecvUsed: grant raises availability to size, so
      // size becomes size + used; getter and release guard read the new size exactly.
      this._connRecvWin = size + this._connRecvUsed;
    }
  }

  // ---- teardown ---------------------------------------------------------------
  // Client connection keep-alive: finishing the last stream must NOT tear the session down, or
  // the next request() finds it destroyed. Only close() (sets _closeRequested), a peer GOAWAY
  // leaving nothing live, or destroy() ends it -- once outbound queue and open streams drained.
  // Pre-connect request queue counts as live: node's kMaybeDestroy refuses while
  // state.pendingStreams non-empty (core.js:1689-1691); a request waiting for 'connect' is that
  // set. Without it close() before connect destroys at the first write callback and cancels the
  // request, where node's drain refuses with ERR_HTTP2_GOAWAY_SESSION
  // (test/upstream/client-destroy.test.js).
  _maybeClose() {
    if (this.destroyed || this._closeEmitted) {
      return;
    }
    if (this._closeRequested && this._streams.size === 0 && this._wireDone.size === 0
      && this._outboundQueue.length === 0 && this._outLen === 0
      && (this._queuedReq === null || this._queuedReq.length === 0)) {
      this.destroy();
    }
  }

  // Called by stream close delivery, right before app listeners see 'close' (old subscription's
  // position); no listener or closure kept per stream. Marks cleared let a graceful close outlive
  // an unread response body (_wireDone) and retire a half-closed id (_dropStream's `keep`).
  _trackClose(stream) {
    this._wireDone.delete(stream);
    if (this._streams.get(stream.id) === stream) {
      this._streams.delete(stream.id);
      // Queued request waited for this stream's concurrency slot; old _dropStream drained at
      // END_STREAM, now the id is retired here.
      this._drainQueue();
    }
    if (this.destroyed && !this._closeEmitted && !this._destroyScheduled
      && this._wireDone.size === 0) {
      // Socket already gone (_onSocketClose deferred here): last wire-done stream closed, session
      // 'close' owed now -- after the stream's, node's order. When destroy() owns emission
      // (_destroyScheduled) it runs its own error-carrying nextTick after streams close; do not
      // race it.
      this._emitClose();
    } else {
      this._maybeClose();
    }
  }

  // _debt drained at every stream-life end -- _dropStream (inbound END_STREAM, RST, outbound
  // reset, destroy via rstStream) -- so list never grows on a long-lived connection and never
  // visits a closed stream. Mark is the guard: a stream with no pending credit costs one
  // property read, scan runs only for the few that did.
  // Dropping a stream with unannounced consumed credit or unread bytes emits nothing: the
  // stream is closed, so no sender waits on its window, and node returns no credit for unread
  // bytes at teardown. The connection's share was already released on arrival.
  _removeDebt(stream) {
    const debt = this._debt;
    for (let i = 0; i < debt.length; i++) {
      if (debt[i] === stream) {
        debt[i] = debt[debt.length - 1];
        debt.pop();
        stream._debtMarked = false;
        stream._unannounced = 0;
        return;
      }
    }
  }

  // `keep` = inbound END_STREAM shape: remote half done, Duplex may still owe 'finish'/'close',
  // RST_STREAM can arrive in that window. node keeps the id in state.streams until destroy
  // (core.js:2531), so it stays here; _trackClose retires it. Other callers finish wire life for
  // good, drop the id at once.
  _dropStream(sid, keep) {
    const stream = this._streams.get(sid);
    if (stream !== undefined && stream._debtMarked) {
      this._removeDebt(stream);
    }
    if (!keep) {
      this._streams.delete(sid);
    }
    if (stream !== undefined) {
      if (!this._wireDone.has(stream)) {
        // Counted once: a second _dropStream for the same half-closed stream must not free the
        // concurrency slot twice.
        this._liveWire--;
        // Wire life over; Duplex may still owe 'end'/'close' (unread body); graceful close waits
        // for that 'close' (_wireDone).
        this._wireDone.add(stream);
      }
    }
    this._drainQueue();
    this._maybeClose();
  }


  // The PING/SETTINGS flood guard (shared _ackFlooded): node's GOAWAY(INTERNAL_ERROR) with
  // empty debug, ERR_HTTP2_ERROR and nghttp2's -904 errno, on both transports.
  _fatalAckFlood() {
    this._discardFloodOutput();
    return this._fatal(INTERNAL_ERROR, '', 'ERR_HTTP2_ERROR', ACK_FLOOD_MSG, NGHTTP2_ERR_FLOODED);
  }

  // Glitch bucket (shared _chargeGlitch): the client's _fatal takes the GOAWAY reason first
  // and the error message fourth. Node's client transcript matches the server's: empty debug,
  // ERR_HTTP2_ERROR "Protocol error", errno -505.
  _fatalGlitch() {
    return this._fatal(ENHANCE_YOUR_CALM, '', 'ERR_HTTP2_ERROR', 'Protocol error', -505);
  }

  _fatal(code, reason, errCode, errMessage, ngerrno) {
    if (!this._open) {
      return false;
    }
    this._open = false;
    // GOAWAY on wire and ERR_HTTP2_ERROR on stream/session (measured,
    // tools/probe-client-pad-bad.js, tools/probe-client-hdr-pad.js). destroy() drops staged batch
    // and resets socket, so hand the batch here (GOAWAY + anything behind it); destroy() leaves a
    // queued batch alive -- ends socket instead of resetting while bytes queued, so an in-flight
    // write drains first.
    this._goawayTerminal = true;
    this.goaway(code, undefined, reason);
    this._commit();
    const batch = this._outQ;
    this._outQ = [];
    this._outLen = 0;
    const socket = this._socket;
    if (batch.length !== 0 && socket.writable && !socket.destroyed) {
      if (batch.length === 1) {
        socket.write(batch[0]);
      } else {
        socket.cork();
        for (let i = 0; i < batch.length - 1; i++) {
          socket.write(batch[i]);
        }
        socket.write(batch[batch.length - 1]);
        socket.uncork();
      }
    }
    // C layer names the two fatal classes, not the triggering frame: measured v26.12.1, every
    // fatal reports 'Protocol error' except FLOW_CONTROL_ERROR's 'Flow control error' (GOAWAY
    // debug still carries this frame's own reason).
    const message = errMessage !== undefined ? errMessage
      : (code === FLOW_CONTROL_ERROR ? 'Flow control error' : 'Protocol error');
    // Fatal class from nghttp2's integer error, not the frame: v26.12.1 reports -524 for flow
    // control, -505 for every other fatal.
    const err = ngerrno !== undefined ? nghttpError(ngerrno, message)
      : errCode === undefined
        ? nghttpError(code === FLOW_CONTROL_ERROR ? -524 : -505, message)
        : httpErr(errCode, message);
    err.http2Code = code;
    this.destroy(err);
    return false;
  }

  _onSocketError(err) {
    if (err && err.code === 'ECONNRESET' && this._goawayCode !== null) {
      return this.destroy();
    }
    this.destroy(err);
  }

  _onSocketClose() {
    // Restore handle's original onread before socket goes. Slab stays on the dying handle:
    // useUserBuffer(null) crashes native.
    if (this._detachRead !== undefined) {
      this._detachRead();
      this._detachRead = undefined;
    }
    // node cleanupSession unbinds socket from proxy on close, so a saved Proxy refuses every use.
    // Real socket stays for teardown; only the proxy gets the unbound verdict.
    this._socketUnbound = true;
    this._socket[kBoundSession] = undefined;
    this._proxySocket = undefined;
    if (this._closeEmitted) {
      return;
    }
    this.destroyed = true;
    // node's socketOnClose (internal/http2/core.js:3653) closes every live and pending stream
    // with NGHTTP2_CANCEL before the session; CANCEL is not an error (core.js:2543), so app sees
    // 'close' with rstCode 8 and no 'error'. Without this sweep a request whose HEADERS went out
    // but answer never came stayed in _streams forever: session 'close' with stream live, never
    // destroyed (measured server destroying session from 'stream' handler: node req-close 8,
    // h2lean left req.destroyed false indefinitely).
    for (const stream of [...this._streams.values()]) {
      if (!stream.destroyed) {
        this._dropStream(stream.id);
        stream._onRst(CANCEL);
      }
    }
    for (const q of [this._queuedReq, this._outboundQueue]) {
      if (q === null) {
        continue;
      }
      for (const r of q) {
        if (!r.stream.destroyed) {
          r.stream._onRst(CANCEL);
        }
      }
    }
    this._cancelPings();
    this._queuedReq = null;
    // Reassigned, not length-cleared: #38 in OPTIMIZATION.md.
    this._outboundQueue = [];
    // destroy() owns emission when called (fatal or graceful): nextTick carries the error, runs
    // after streams' 'close'. Only pure peer-FIN (destroyed here, no destroy() pending) defers to
    // _trackClose.
    if (this._destroyScheduled) {
      return;
    }
    // Wire-done stream whose Duplex has not closed (empty body ends next tick) still owes 'close'.
    // node emits session 'close' after streams', not ahead (kMaybeDestroy waits for state.streams
    // empty), so emission waits for _wireDone to clear -- _trackClose finishes it. Without this
    // the peer's FIN raced the stream 'close' and app never saw the stream event (measured live
    // node, upstream capture-rejection shape).
    if (this._wireDone.size > 0) {
      return;
    }
    this._emitClose();
  }

  _emitClose(err) {
    if (this._closeEmitted) {
      return;
    }
    this._closeEmitted = true;
    // node's cleanupSession unbinds socket from proxy when session closes, which can precede the
    // socket's own 'close'. A saved proxy must refuse use from this point.
    this._socketUnbound = true;
    this._proxySocket = undefined;
    // Deferred emission (graceful peer-FIN) still carries whatever error destroy() was handed, so
    // a fatal teardown never loses its 'error'.
    if (!err) {
      err = this._closeError;
    }
    if (err) {
      this.emit('error', err);
    }
    this.emit('close');
  }

  // ---- read-only surface (node-compatible) ------------------------------------
  // goawayCode, goawayLastStreamID, originSet and socket live on Http2Session.

  // node's `state` is an nghttp2-internal snapshot. Provided fields: window sizes and stream id
  // bookkeeping (app-readable); dynamic-table figures reported live off the codecs.
  get state() {
    return {
      effectiveLocalWindowSize: this._effectiveLocalWindowSize,
      effectiveRecvDataLength: 0,
      nextStreamID: this._nextSid,
      localWindowSize: this._connRecvWin - this._connRecvUsed,
      lastProcStreamID: this._goawayLastStreamID === null ? 0 : this._goawayLastStreamID,
      remoteWindowSize: this._connSendWin,
      outboundQueueSize: this._outboundQueue.length,
      deflateDynamicTableSize: this._encoder.size,
      inflateDynamicTableSize: this._decoder.size
    };
  }
}

// Helpers ---------------------------------------------------------------------

function noop() {}

// Freezing a headers object fixes its slots, not the objects held in them. A mutable toString
// (or an array whose elements change) stringifies differently next request, so a memo built from
// it goes stale. Pairs-form keys are raw values too, can carry their own toLowerCase.
function isReference(value) {
  return value !== null && (typeof value === 'object' || typeof value === 'function');
}

// Pseudos precede regular fields (RFC 9113 8.1); node's buildNgHeaderString
// (internal/http2/util.js) moves each pseudo to front *in encounter order*, regular fields stay.
// App may interleave, so pass 1 stable-partitions; pass 2 drops later duplicate pseudo names (as
// this encoder always did). No canonical re-sort: node keeps caller order, completion in request()
// supplies missing ones in node's method/authority/scheme/path order. Flat list is this request's
// own (built by _addField), so both passes work in place.
function orderPseudo(list) {
  let w = 0;
  for (let i = 0; i < list.length; i += 3) {
    if (list[i].charCodeAt(0) === 58) {
      if (i !== w) {
        const a = list[i];
        const b = list[i + 1];
        const c = list[i + 2];
        for (let k = i; k > w; k -= 3) {
          list[k] = list[k - 3];
          list[k + 1] = list[k - 2];
          list[k + 2] = list[k - 1];
        }
        list[w] = a;
        list[w + 1] = b;
        list[w + 2] = c;
      }
      w += 3;
    }
  }
  const n = w / 3;
  // Old out.indexOf() dropped every later pseudo line whose name was already emitted, duplicates
  // included; keep that exact behaviour.
  let kept = 0;
  for (let j = 0; j < n; j++) {
    const name = list[j * 3];
    let dup = false;
    for (let q = 0; q < kept; q++) {
      if (list[q * 3] === name) {
        dup = true;
        break;
      }
    }
    if (dup) {
      continue;
    }
    if (kept !== j) {
      list[kept * 3] = list[j * 3];
      list[kept * 3 + 1] = list[j * 3 + 1];
      list[kept * 3 + 2] = list[j * 3 + 2];
    }
    kept++;
  }
  if (kept !== n) {
    let d = kept * 3;
    for (let s = n * 3; s < list.length; s += 3) {
      list[d] = list[s];
      list[d + 1] = list[s + 1];
      list[d + 2] = list[s + 2];
      d += 3;
    }
    list.length = d;
  }
}

// node's request() validates four options before reserving a stream (internal/http2/core.js
// setAndValidatePriorityOptions, validateBoolean(options.endStream, 'options.endStream')). h2lean
// ignores priority VALUES -- RFC 9113 removed signalling -- but type checks are public surface: a
// wrong type must throw node's error, not be accepted. Checks kept out of request() so the common
// no-options path pays one call with an immediate return.
function checkRequestOptions(options) {
  if (options === undefined) {
    return;
  }
  if ('weight' in options) {
    deprecateWeight();
  }
  const parent = options.parent;
  if (parent !== undefined) {
    if (typeof parent !== 'number') {
      throw extError('ERR_INVALID_ARG_TYPE',
        `The "options.parent" property must be of type number. Received ${received(parent)}`);
    }
    if (parent < 0) {
      const err = new RangeError('The value of "options.parent" is out of range. '
        + `It must be >= 0. Received ${parent}`);
      err.code = 'ERR_OUT_OF_RANGE';
      throw err;
    }
  }
  const exclusive = options.exclusive;
  if (exclusive !== undefined && typeof exclusive !== 'boolean') {
    throw extError('ERR_INVALID_ARG_TYPE',
      `The "options.exclusive" property must be of type boolean. Received ${received(exclusive)}`);
  }
  const silent = options.silent;
  if (silent !== undefined && typeof silent !== 'boolean') {
    throw extError('ERR_INVALID_ARG_TYPE',
      `The "options.silent" property must be of type boolean. Received ${received(silent)}`);
  }
  const endStream = options.endStream;
  if (endStream !== undefined && typeof endStream !== 'boolean') {
    throw extError('ERR_INVALID_ARG_TYPE',
      `The "options.endStream" property must be of type boolean. Received ${received(endStream)}`);
  }
}

// node's internal/errors.js gives these two codes fixed classes; default stays Error for other
// callers.
function httpErr(code, msg, Ctor = Error) {
  const err = new Ctor(msg);
  err.code = code;
  return err;
}

// Shape of node's ERR_HTTP2_STREAM_CANCEL (internal/errors.js:1335): cause rides as .cause,
// message names it as util did when node built the string; with no cause (plain destroy()) the
// bare message is what node emits.
function cancelErr(cause) {
  const err = httpErr('ERR_HTTP2_STREAM_CANCEL', 'The pending stream has been canceled'
    + (cause ? ` (caused by: ${cause.message})` : ''));
  if (cause) {
    err.cause = cause;
  }
  return err;
}

// Top-level emit helper for deferred END_STREAM: matches module-level `emit()` pattern so the
// process.nextTick call in _pump does not capture a closure over the stream.
function emitWantTrailers(stream) {
  // node's onStreamTrailers sets state.trailersReady first, then checks liveness; it closes the
  // deferred END_STREAM itself when the app never asked for the event: empty trailer block.
  // Without that fallback a waitForTrailers request with no listener leaves the message
  // unfinished.
  stream._trailersReady = true;
  if (stream.destroyed) {
    return;
  }
  if (!stream.emit('wantTrailers')) {
    stream.sendTrailers({});
  }
}

module.exports = { Http2ClientSession };

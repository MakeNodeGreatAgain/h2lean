// HTTP/2 client connection state machine (h2c and h2s). The mirror of lib/server/Http2ServerSession.js.
//
// The server file is hard-locked to its role -- it reads the client preface
// (session.js:771), refuses even stream ids (session.js:968) and treats the
// rapid-reset budget as "server side only". A client does the exact inverse on
// every one of those: it WRITES the preface, opens ODD ids, parses `:status`
// instead of `:method`, obeys the peer's SETTINGS rather than advertising its
// own limits, and returns flow-control credit for bytes it consumed instead of
// granting it from its window. So this is a second state machine sharing the
// role-neutral primitives, not a `role` flag on the first.
//
// Reference for the JS-visible client surface is node's own bundled
// internal/http2/core.js: connect() (arg normalisation), ClientHttp2Session
// .request() (defaults + endStream = isPayloadMeaningless(method)) and
// ClientHttp2Stream (a Duplex). Measured off node v26.12.1 in the same session.
//
// The two performance decisions are the server's, ported rather than re-invented
// (AGENTS.md 1), because a client and a server move the same bytes in opposite
// directions and the shape of the work is identical:
//  * a whole frame is parsed in place out of the chunk node handed us. A frame
//    that straddles two reads is not assembled at all: its payload is kept as
//    the views of the chunks it arrived in, one view per read, delivered in the
//    very read that produced it. A DATA payload reaches the application that way,
//    which is what node does with the same frame (tools/probe-chunking.js measures
//    both stacks delivering a cut payload as the pieces it arrived in), and a
//    header block is decoded out of the views (lib/hpack.js decodePieces). A
//    padded DATA payload is no copy either: its views are not the payload (RFC
//    9113 6.1 -- the first octet is the pad length, the last ones are the
//    padding), so each read emits only its slice of the data region;
//  * one output staging buffer per batch: every frame produced while handling one
//    read or one tick is serialised into it and leaves through a single write (or a
//    single corked writev for a body that travels by reference above BODY_MIN), so a
//    HEADERS + WINDOW_UPDATE batch costs no per-frame allocation and no per-frame
//    syscall. The credit release has its own coalescing buffer (_windowUpdate), because
//    it is due at the end of a read batch, when the previous one is usually still in
//    flight and the queue would hold it a whole poll cycle.
// What still differs from the server, deliberately: receive credit is returned for
// bytes as they ARRIVE, not when the application reads them (so a slow reader does
// not throttle the peer -- read-side backpressure is a behaviour change that needs
// its own differential tests, not a performance tweak), and a body is never deferred
// for lack of queue room because the staging bound above already caps what one
// connection can make us hold.
// A fatal inbound frame ends the session the way node's does: GOAWAY on the wire
// -- flushed out of the staging batch before the socket is closed (_fatal; the
// server side does it the same way, lib/server/Http2ServerSession.js _fatal -> sendGoaway -> _flush)
// -- and ERR_HTTP2_ERROR reported on the stream and on the session. Measured
// against node v26.12.1 on a malformed padded DATA frame
// (tools/probe-client-pad-bad.js) and on padded HEADERS frames
// (tools/probe-client-hdr-pad.js). That first GOAWAY is the only one: _fatal marks
// it terminal so destroy() skips its own goodbye, while close()/goaway() keep
// the second goodbye a destroy() after them still sends (DIVERGENCES.md entry 2).
// The padded-frame rules are the server's, ported (lib/server/Http2ServerSession.js _headersPrefix
// and _onDataFrame): a padded HEADERS whose padding does not fit is a connection
// error of type PROTOCOL_ERROR (RFC 9113 6.2: "If the length of the padding is
// the length of the frame payload or greater"), and so is a padded frame with no
// payload at all -- no pad-length octet to read (_beginHeaders refuses both). The
// DATA rule is RFC 9113 6.1, measured by tools/probe-client-pad-bad.js
// (_onDataFrame). The response pseudo-header rules are checked in
// _refuseHeaders before the application sees the object: a response without
// exactly one :status, a request-only pseudo-header on a response, and a
// pseudo-header in a trailer block (RFC 9113 8.1) are all per-stream refusals
// -- ERR_HTTP2_STREAM_ERROR, RST_STREAM(PROTOCOL_ERROR), the session stays up
// (measured, tools/probe-client-status.js; this closes the empty-block
// divergence).
//
// A stream leaves _streams only when its Duplex closes (_trackClose), the way node
// removes it from state.streams only in the stream's destroy path (core.js:2531). END_STREAM
// ends the wire half but not the stream: a request whose writable was never ended, or
// whose response body is still buffered unread, stays reachable so a later RST_STREAM
// still reaches onStreamClose (core.js:607) -- aborted/finish/close with rstCode 0 on a
// NO_ERROR reset, or a deferred close once the buffered body is consumed. _dropStream's
// `keep` argument is that half-closed state; the bookkeeping it still does is what the
// graceful close needs. Measured with tools/probe-client-unfinished-post.js and pinned in
// test/client/client-rst.test.js.
//
// settings() and the initial submission take customSettings, node-shaped and measured on
// a live node 26 client against a raw frame-decoding peer (test/custom-settings.test.js):
// entries below the flags slot fold into the named setting at node's enum index (custom
// id 4 is enum MAX_CONCURRENT_STREAMS, wire id 3), the rest rides the custom section, the
// packer checks -- id/value ranges, the ten-entry cap, a non-number value skipped -- run
// where node's run, and the section accumulates into the view localSettings.customSettings
// reports at submit, before the ACK moves the named values. Two things still differ.
// nghttp2 refuses to SUBMIT a frame whose folded values it considers invalid -- custom id
// 1 with a value other than 0/1 (ENABLE_PUSH), id 2 above 2**31-1 (INITIAL_WINDOW_SIZE),
// id 6 other than 0/1 (ENABLE_CONNECT_PROTOCOL) -- and node dies with a native abort;
// h2lean has no C layer to abort and sends the frame instead. And localSettings is
// readable before the socket connects: node answers {} while connecting, h2lean the
// option bag's values, and the custom view appears at the setup call here, where node's
// appears at its setup call too.
//
// The standard-object path -- argument checks, id-ordered payload, the (null,
// localSettings, duration) callback, the 'localSettings' event, the 'connect' deferral
// and the ten-pending-ACK limit -- is node's, measured on a live node 26 client against a
// raw frame-decoding peer. The server half submits only the entries the current call
// names too (lib/server/Http2ServerSession.js settings(): node's shape, measured on a live node server --
// two calls produced 5=32768 then 3=5), pinned as parity in
// test/settings-validation.test.js.
//
// destroy() terminates the connection the way node's closeSession does: the derived code
// goes out as GOAWAY(last=0, code) before the socket goes, preceded by a RST_STREAM for
// every open stream but the last. Measured on a live node client for destroy(),
// destroy(err), destroy(8) and destroy(err, 1) -- codes 0, 2, 8 and 1 -- for one to four
// open streams, after a graceful close() had already sent a goodbye, and with a stream
// destroyed beforehand. The resets carry each stream's own derived code, which is not
// always the goodbye's: destroy(err, 0) resets with INTERNAL_ERROR beside GOAWAY(0). The
// rule and its C++ caveat are at destroy() below; the shapes are pinned by
// test/client/client-destroy-goaway.test.js.
//
// An inbound GOAWAY branches on its code the way onGoawayData does (core.js:770-782):
// NO_ERROR begins the graceful close, a non-zero code destroys the session at once with
// ERR_HTTP2_SESSION_ERROR(code) and answers GOAWAY(NO_ERROR) -- no error condition on
// this side caused the shutdown. Every open stream errors and closes with the goaway
// code as its rstCode, and no RST_STREAM goes out: nghttp2 has already closed them, so
// closeSession's stream.destroy finds no handle to submit through (core.js:2526).
// Measured for codes 1, 2, 7 and 8, lastStreamID 0, 1, 3 and 5, and one to three open
// streams; pinned by test/client/client-goaway-inbound.test.js.
//
// The closed flag belongs to close() alone (core.js:1657). Neither goaway() nor destroy()
// sets it: a bare application goaway() leaves closed false and the next request() still
// reaches the wire, and a destroyed session reports closed false. Measured on a live
// node client for all three calls.
//
// A NO_ERROR GOAWAY whose lastStreamID is below the open ids refuses the retired streams
// here, as node does: every locally-initiated (odd) stream above lastStreamID closes with
// NGHTTP2_REFUSED_STREAM -- rstCode 7, ERR_HTTP2_STREAM_ERROR naming it, no session-level
// error -- and the graceful close completes once they are gone. A mark above the open ids
// refuses nothing. Measured with two unanswered requests and lastStreamID 0 and 5 against
// a raw peer; both shapes pinned by test/client/client-goaway-inbound.test.js.
'use strict';

const { EventEmitter } = require('node:events');
const net = require('node:net');
const tls = require('node:tls');
const { deprecate } = require('node:util');
const f = require('../frames');
const fh = f.fh;
const { Decoder, Encoder, HPackError } = require('../hpack');
const FlatList = require('../flat-list');
const fastTick = require('../fast-tick');
// The process-wide inbound decode scratch, same shape and size as the server
// session's; the full why-sharing-is-safe argument lives with the server's
// instance (lib/server/Http2ServerSession.js). A module-level instance here too, not the server's
// list: the two never meet the same fill, and coupling the client module to the
// server's scratch would buy nothing.
const FLAT = new FlatList(64);
const { nullProto, isFieldName, lowerName, neverNames, illegalConnectionField,
  SINGLE_VALUE_FIELDS, OUTBOUND_SINGLE_VALUE_FIELDS, filterFieldValues,
  KSensitiveHeaders } = require('../headers');
const { Http2ClientStream, AbortError } = require('./Http2ClientStream');
const { streamErrorOf, nghttpError, validateTimeout } = require('../Http2Stream');
const { pieceSlice, pieceConcat, pieceEquals } = require('../pieces');
const { attachRead } = require('../socket-read');
// The settings tables, defaults and buffer-path constants are the server's, reused
// verbatim so a client and a server in this one library never disagree about what a
// SETTINGS id means, what node advertises, or where the copy/reference break-even sits.
const {
  OUR_DEFAULTS, PEER_DEFAULTS, SETTINGS_BY_ID, ID_BY_SETTING, BODY_MIN, MAX_OUT_BATCH,
  STAGE_MIN, MAX_SHAPES, MAX_SEND_BLOCK, PRIORITY_SPECLEN,
  strictSingleValueFields, hashBlock, hashPieces, kBoundSession,
  proxySocketHandler, urlOrigin, parseAltSvc, parseOrigins, received, outOfRangeValue,
  extError, checkPing,
  pingCancelled, checkSettings, buildSubmission, submissionValues, accumulateCustom,
  customView, checkRemoteCustomEntries
} = require('../server/Http2ServerSession');

const {
  DATA, HEADERS, PRIORITY, RST_STREAM, SETTINGS, PUSH_PROMISE, PING, GOAWAY,
  WINDOW_UPDATE, CONTINUATION, ALTSVC, ORIGIN,
  F_END_STREAM, F_ACK, F_END_HEADERS, F_PADDED, F_PRIORITY,
  NO_ERROR, PROTOCOL_ERROR, INTERNAL_ERROR, FLOW_CONTROL_ERROR, FRAME_SIZE_ERROR, COMPRESSION_ERROR, CANCEL, REFUSED_STREAM,
  ENHANCE_YOUR_CALM,
  HEADER_LEN, PREFACE, PREFACE_LEN, readHeader, writeHeader
} = f;

const MAX_SETTINGS_ENTRIES = 32; // CVE-2020-11080; same bound as the server
const MAX_CONTINUATIONS = 8; // CVE-2024-28182; same bound as the server
// node's default outstanding-ping cap (initializeOptions, internal/http2/util.js),
// mirrored from the server (lib/server/Http2ServerSession.js).
const DEFAULT_MAX_OUTSTANDING_PINGS = 10;
// Cap on the pool of completed staging buffers, so what one client retains for reuse is
// bounded independently of how many batches it sends. Same number as the server's.
const MAX_STAGE_POOL = 32;

// Identifies the 9-octet head of an owned pair (a body at or above BODY_MIN that
// travels by reference): _frame tags its own allocation, so _purgeQueued can tell
// a pair head from a 9-octet staged chunk without guessing from the length.
const kOwnedHead = Symbol('ownedHead');

// Walks a staged region back into its frames. Everything a session stages -- _frame
// in its copy path, and the in-place header blocks -- is a sequence of whole
// 9-octet-headed frames, so the frame boundaries are always there for the walking;
// nothing in the write path records them, because the walk runs only when a purge
// is asked for. A region that does not walk (the one thing that can ever land
// unframed, the client preface, leaves in its own write at _start, before any
// purge can run) answers null and the caller keeps the region untouched -- the old
// behaviour, never a corruption. readHeader()'s FH_* slots are module-global and
// shared with the read path (another connection's readHeader() in between would
// overwrite them), so the walk keeps its own locals. Flat quadruples, one
// [len, type, flags, sid] per frame.
function walkStagedFrames(buf, end, maxFrameSize) {
  const frames = [];
  let off = 0;
  while (off < end) {
    if (off + HEADER_LEN > end) {
      return null;
    }
    const len = (buf[off] << 16) | (buf[off + 1] << 8) | buf[off + 2];
    const type = buf[off + 3];
    if (len > maxFrameSize || type > CONTINUATION) {
      return null; // nothing this session stages is longer, or of a later type
    }
    frames.push(len, type, buf[off + 4], buf.readUInt32BE(off + 5) & 0x7fffffff);
    off += HEADER_LEN + len;
    if (off > end) {
      return null;
    }
  }
  return frames;
}

// The frames a purge may take: a stream's DATA, header blocks, RST_STREAM and
// PUSH_PROMISE. Everything else -- the credit-release WINDOW_UPDATEs, SETTINGS,
// PING, GOAWAY -- is session-level and stays even when its stream is gone. A
// CONTINUATION always names the same stream as the HEADERS it belongs to, so a
// flat per-frame decision cannot split a header block (RFC 9113 4.3 lets a
// CONTINUATION follow only its HEADERS).
function purgeableType(type) {
  return type === DATA || type === HEADERS || type === CONTINUATION
    || type === RST_STREAM || type === PUSH_PROMISE;
}

// Decides each frame of a walked region: 1 drops it, 0 keeps it.
function purgePlan(frames, dead) {
  const n = frames.length >> 2;
  const plan = new Uint8Array(n);
  for (let i = 0; i < n; i++) {
    if (purgeableType(frames[(i << 2) + 1]) && dead.has(frames[(i << 2) + 3])) {
      plan[i] = 1;
    }
  }
  return plan;
}
// nghttp2 refuses a SETTINGS submit once ten frames are awaiting an ACK, and node
// turns that refusal into a destroyed session (core.js submitSettings: a false return
// from handle.settings() -> destroy(ERR_HTTP2_MAX_PENDING_SETTINGS_ACK)). Measured on
// a live node 26 client against a peer that never ACKs: the connection's own first
// SETTINGS plus nine settings() calls go out (ten frames), the tenth call submits
// nothing and destroys the session with that error; the call after it throws
// ERR_HTTP2_INVALID_SESSION because the session is already gone.
const MAX_PENDING_SETTINGS_ACK = 10;
// node's initializeOptions clamps an explicit option to at least 1 (util.js:274-277).
const MIN_PENDING_SETTINGS_ACK = 1;
// RFC 7540 6.9.2 / 6.5.2: what an endpoint that has not been told otherwise runs a
// stream's flow control with. The reason it matters here is ordering: a server writes
// its SETTINGS -- advertising its own window -- before it has read ours, so any stream it
// answers on is sized by OUR advertised value if that has landed by then and by this
// default if it has not. The client cannot tell which happened, so credit release is
// planned against the smaller of the two -- see _creditRecv().
const DEFAULT_WINDOW = 65535;

// The field-name checks are the server's, imported rather than restated: `isFieldName`
// carries the cache of names already known to be legal (lib/headers.js, and
// OPTIMIZATION.md item 7 for what it measures on the names a request really
// carries). Re-running an uncached regex here would be the same work the response
// path has already learned to skip.

// node's kNoPayloadMethods (internal/http2/util.js) is exactly DELETE, GET and
// HEAD. CONNECT leaves the writable half open so the tunnel can carry bytes;
// trailing CONNECT on END_STREAM stopped the peer from emitting 'connect'
// (test/upstream/client-connection-tunnelling). OPTIONS and TRACE are not in
// node's set either -- a request body on them is legal and must stay open.
function payloadMeaningless(method) {
  return method === 'GET' || method === 'HEAD' || method === 'DELETE';
}

// assertIsObject + validateSettings live in lib/server/Http2ServerSession.js as checkSettings, beside checkPing:
// settings() and ping() are methods of node's Http2Session, so both halves of this library take
// both validators from the same place.

// The request method request() fills ':method' from when the application did not
// supply one. Hoisted for reuse, not for speed: V8 interns string literals, so the
// measured position is unchanged (OPTIMIZATION.md item 36).
const DEFAULT_METHOD = 'GET';
const TOO_MANY_INVALID_FRAMES = 'Too many invalid HTTP/2 frames';

// node's request() deprecates the priority `weight` option with DEP0194
// (internal/http2/core.js setAndValidatePriorityOptions). A module-level
// util.deprecate shares node's process-wide codesWarned, so the warning fires
// once no matter how many sessions pass the option.
const deprecateWeight = deprecate(() => {},
  'Priority signaling has been deprecated as of RFC 9113.', 'DEP0194');

// The estimate _encodeRequest just computed, read by its caller immediately after --
// the result-slot shape lib/frames.js and lib/headers.js use, for the same reason: no
// allocation per block. Only _encodeRequest writes it.
let sentBound = 0;

class Http2ClientSession extends EventEmitter {
  constructor(socket, options, scheme, authority) {
    super();
    const opts = options || {};
    // The same ownership mark the server session takes (node's one Http2Session base
    // constructor): a socket bound to any session -- client or server -- cannot be
    // bound again, so performServerHandshake on a client's socket throws too.
    if (socket[kBoundSession] !== undefined) {
      const err = new Error('The socket is already bound to an Http2Session');
      err.code = 'ERR_HTTP2_SOCKET_BOUND';
      throw err;
    }
    socket[kBoundSession] = this;
    this._socket = socket;
    // Read by _setup at the setup call -- the socket's connect event for a connecting
    // socket, the constructor tail for an already-connected one -- where node's
    // setupHandle re-runs settings() (core.js binds setupHandle to the whole options).
    this._opts = opts;
    // Opt-in: read socket bytes into this session's slab and hand out borrowed
    // views. null keeps node's stable per-read buffers and the public "issued
    // buffers stay valid" invariant (AGENTS.md 5). A Buffer here is the slab,
    // resolved once by connect(); a caller may pass the same Buffer to several
    // sessions because parsing is synchronous inside one read callback. It
    // governs session-scoped borrows (split HEADERS accumulation); the stream's
    // borrowBuffers governs DATA delivery.
    this._ephemeralBuffers = Buffer.isBuffer(opts.ephemeralBuffers)
      ? opts.ephemeralBuffers : null;
    // Every deferred callback this session schedules runs through ONE route:
    // node's own tick queue (default) or the shared batched pump of
    // lib/fast-tick.js (`batchNextTick: true`) -- see session.js. Streams and
    // anything else derived from the session copy this reference.
    this._tick = fastTick.resolve(opts);
    // public `socket` returns node's safe Proxy, built lazily; close drops it (see session.js)
    this._proxySocket = null;
    this.type = 1; // NGHTTP2_SESSION_CLIENT
    this.closed = false;
    this.destroyed = false;
    this.connecting = true;
    // encrypted/alpnProtocol are derived from the socket once it is connected
    // (_start), the way node's setupHandle fills them after 'secureConnect':
    // before that node's getters read undefined.
    this.pendingSettingsAck = true;
    // node seeds `originSet` lazily from the TLS socket's servername/remoteAddress
    // and adds the ORIGIN frames the server sent on top of it (encrypted
    // connections only). It starts undefined; the getter builds it on first read,
    // exactly as core.js does with initOriginSet.
    this._originSet = undefined;
    // maxOriginSetSize is client-only and validated by connect(); the server
    // session leaves it undefined so ORIGIN frames over h2s accumulate unbounded.
    this._maxOriginSetSize = opts.maxOriginSetSize;
    // paddingStrategy is a per-session node option (internal/http2/util.js:259)
    // and applies to every outbound HEADERS/DATA frame. maxSessionMemory is
    // accepted by connect() and forwarded to the C++ session, but a client's
    // streams are created locally by request(): measured on a live node 26
    // client with a 1 MB budget and 3000 unanswered requests, none is refused
    // and no session error fires. The server-side budget is the one that bounds
    // untrusted inbound work; there is nothing for the client to enforce here.
    this._padding = opts.paddingStrategy === f.PADDING_ALIGNED ? f.PADDING_ALIGNED
      : opts.paddingStrategy === f.PADDING_MAX ? f.PADDING_MAX : f.PADDING_NONE;
    // enablePush defaults to true on the client (node's initializeOptions sets
    // NGHTTP2_SETTINGS_ENABLE_PUSH = 1 for clients; the server's OUR_DEFAULTS has
    // false because a server does not receive pushes). The application can override
    // via opts.settings.enablePush.
    // node's localSettings reports what nghttp2 has in effect, not what
    // getDefaultSettings() prints: a live node 26 client reports maxHeaderListSize and
    // maxHeaderSize 4294967295 where getDefaultSettings() says 65535, and getSettings()
    // (internal/http2/util.js) emits the eight keys in the order below -- maxHeaderSize
    // is an alias of maxHeaderListSize, enableConnectProtocol a boolean, whether or not
    // the application named either. The settings() callback hands this object out, so
    // both the order and the numbers are observable. Nothing here is a guard: the client
    // enforces no inbound header-list bound, and _advertised still decides what is sent.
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
    // maxHeaderSize is the deprecated alias of maxHeaderListSize and wins whenever the
    // two differ (updateSettingsBuffer); node warns at the pack, which for this half is
    // the setup call -- _setup below -- so the movement here stays silent. The client
    // enforces no inbound header-list bound, so nothing guard-coupled rides on it.
    if (typeof opts.settings?.maxHeaderSize === 'number'
      && opts.settings.maxHeaderSize !== this.localSettings.maxHeaderListSize) {
      this.localSettings.maxHeaderListSize = opts.settings.maxHeaderSize;
    }
    this.localSettings.maxHeaderSize = this.localSettings.maxHeaderListSize;
    // The custom entries this side has SUBMITTED (accumulated for the view) and the
    // declared/received pair the peer's customs surface through (see _applySettings).
    // Filled by _setup, where node's setupHandle runs.
    this._customEntries = new Map();
    this._remoteCustomIds = new Set(opts.remoteCustomSettings || []);
    this._remoteCustomValues = new Map();
    // SETTINGS submits awaiting an ACK, and the callbacks they owe, oldest first. The
    // public pendingSettingsAck stays the boolean it has always been; node's own getter
    // is `pendingAck > 0` (core.js), so the counter is what makes it accurate when more
    // than one submit is outstanding.
    this._settingsPending = 0;
    this._settingsAcks = [];
    this._maxSettingsAck = typeof opts.maxOutstandingSettings === 'number'
      ? Math.max(MIN_PENDING_SETTINGS_ACK, opts.maxOutstandingSettings)
      : MAX_PENDING_SETTINGS_ACK;
    this.remoteSettings = { ...PEER_DEFAULTS };
    this._scheme = scheme || 'http';
    this._authority = authority || 'localhost';
    // The outbound header-block bound, the same option and the same coercion the server
    // session takes: node's updateOptionsBuffer gates it on `typeof === 'number'` alone
    // and writes it into a Uint32 slot (internal/http2/util.js:249), so a non-number is
    // ignored and 200.9 behaves as 200. connect() passes its options through whole.
    this._maxSendBlock = typeof opts.maxSendHeaderBlockLength === 'number'
      ? opts.maxSendHeaderBlockLength >>> 0 : MAX_SEND_BLOCK;

    // Only what the application asked for is advertised (see session.js _advertised:
    // a number we advertise is a number a peer plans around). Empty by default, which
    // is node's usual client SETTINGS frame too.
    this._advertised = new Set((opts.advertised !== undefined
      ? opts.advertised : Object.keys(opts.settings || {}))
      .filter((k) => ID_BY_SETTING[k] !== undefined));

    this._nextSid = 1; // client owns odd ids
    // Highest even id promised by the peer via PUSH_PROMISE. Used to silently
    // ignore late frames for a pushed stream the application already destroyed
    // (node does the same: session stays alive, measured v26.12.1).
    this._maxPushSid = 0;
    // node's maxReservedRemoteStreams connect option: the cap on pushed streams
    // still waiting for their response HEADERS (reserved(remote) in RFC 9113
    // terms). The default 200 and the refusal shape -- RST_STREAM(CANCEL), no
    // 'stream' event, no client error -- were measured on v26.12.1 with 500
    // silent pushes; nghttp2 owns the
    // counter in node, the count is rebuilt from the live streams here.
    this._maxReservedRemoteStreams = opts.maxReservedRemoteStreams === undefined
      ? 200 : opts.maxReservedRemoteStreams;
    // nghttp2 keeps one session-lifetime invalid-frame budget on the client too
    // (node_http2.cc: invalid_frame_count_, default 1000). The counted class on
    // this path is zero-length DATA without END_STREAM; immediate protocol
    // violations are fatal on their own. Measured on v26.12.1: the (limit+2)-th
    // counted frame trips, valid frames never reset the count.
    this._invalidFrames = 0;
    this._maxInvalidFrames = typeof opts.maxSessionInvalidFrames === 'number'
      ? opts.maxSessionInvalidFrames : 1000;
    this._streams = new Map();
    // Streams whose wire life is still open. A stream that took END_STREAM stops
    // counting against the peer's max_concurrent_streams as soon as nghttp2 closes
    // its C-side handle, even while its Duplex is finishing on the JS side. The id
    // stays in _streams until 'close' (so a late RST can find it), so concurrency
    // has to use this count rather than the map's size.
    this._liveWire = 0;
    // Streams whose wire life is over (_dropStream) but whose Duplex has not
    // emitted 'close' yet -- an unread response body keeps the readable half
    // open. node's session counts a stream until it is destroyed, not until
    // END_STREAM (internal/http2/core.js kMaybeDestroy reads state.streams.size,
    // and the stream leaves that map in its destroy path), so a graceful close
    // waits for these too. Without the wait the session destroyed itself ahead
    // of the stream's 'close' and orphaned it: the event never fired at all
    // (measured on live node: it emits req end/close then session
    // close; h2lean hung with the stream alive and unreachable).
    this._wireDone = new Set();
    this._outboundQueue = []; // requests waiting for a concurrency slot
    this._decoder = new Decoder(this.localSettings.headerTableSize);
    this._encoder = new Encoder(this.remoteSettings.headerTableSize,
      this.localSettings.headerTableSize);
    this._blocks = new WeakMap();
    // node's strictSingleValueFields option (validateSessionOptions, default true,
    // internal/http2/core.js): gates the strict-single-value rule on the request list
    // (_addField below). The connect() call surfaces the validation the way
    // node's connect() does.
    this._strictSingle = strictSingleValueFields(opts);
    // node's strictFieldWhitespaceValidation: only boolean false relaxes the
    // receive-side value filter, the same rule as on the server.
    this._strictWhitespace = opts.strictFieldWhitespaceValidation !== false;
    // scratch for the duplicate half of that rule: one array per session, cleared
    // per request. node grows a fresh one lazily per call (buildNgHeaderString);
    // the reuse is measured in OPTIMIZATION.md item 36.
    this._singlesSeen = [];

    // Send-side windows: our budget to write, governed by the peer's window. Both
    // start at 65535 and move with the peer's SETTINGS delta and its WINDOW_UPDATEs.
    this._connSendWin = PEER_DEFAULTS.initialWindowSize;
    this._prevInitialWin = PEER_DEFAULTS.initialWindowSize;
    // The receive side's mirror: octets consumed from the CONNECTION window whose
    // credit is not yet announced. Released in half-window steps -- see
    // _creditRecv() and the server's _creditConnection() for the measurement.
    this._connRecvUsed = 0;
    // The connection receive window we maintain, as node's nghttp2 does: a SIZE, not
    // an availability. The unannounced share is _connRecvUsed, so the window the peer
    // may still fill is _connRecvWin - _connRecvUsed, and a release grants that share
    // back -- it restores the availability to _connRecvWin without growing the size.
    // The size starts at 65535: SETTINGS_INITIAL_WINDOW_SIZE raises stream windows
    // only, never the connection's (RFC 9113 6.9.2), so there is nothing to take the
    // smaller of -- see _creditRecv(). connectionWindowSize replaces it below.
    this._connRecvWin = DEFAULT_WINDOW;
    // The size `state.effectiveLocalWindowSize` reports and the base of the connection
    // credit step: the CONNECTION window, not the per-stream one. node's getter reports
    // the connection window (measured on v26.14.0: with settings.initialWindowSize
    // 1048576 it stays 65535, and with connectionWindowSize 1024 it reports 1024).
    // The stream window is localSettings.initialWindowSize; _creditRecv() reads it
    // directly for the stream step, so raising settings alone cannot inflate this.
    // setLocalWindowSize still replaces the value, while the connection window itself
    // never shrinks (core.js:1457, measured on v26.12.1).
    this._effectiveLocalWindowSize = DEFAULT_WINDOW;
    // node's connectionWindowSize option (IDX_OPTIONS_CONNECTION_WINDOW_SIZE in
    // internal/http2/util.js) is the connection RECEIVE window, not the send window:
    // it seeds the window we maintain and the size the state getter reports, and
    // _start() grants the peer the delta above 65535 with one WINDOW_UPDATE(0).
    // Node leaves the per-stream windows (SETTINGS_INITIAL_WINDOW_SIZE) and the
    // connection SEND window at their defaults. connect() validates the option.
    if (opts.connectionWindowSize !== undefined) {
      // A WINDOW_UPDATE cannot shrink a live window, so the available connection
      // credit starts at the default even when the option (and the size reported
      // by effectiveLocalWindowSize) is smaller. Measured on v26.12.1: with 1024,
      // localWindowSize stays 65535 while effectiveLocalWindowSize reports 1024.
      this._connRecvWin = Math.max(DEFAULT_WINDOW, opts.connectionWindowSize);
      this._effectiveLocalWindowSize = opts.connectionWindowSize;
    }
    // Streams that took DATA since the last credit pass. _creditRecv() visits only
    // these instead of scanning every open stream: with the default 100 concurrent
    // streams a download that touches one of them used to pay ~100 property reads per
    // socket read (OPTIMIZATION.md item 19).
    this._debt = [];
    // The credit pass writes every WINDOW_UPDATE due from one batch into this one
    // session-owned buffer -- reused, never handed to the application -- so the batch
    // costs one small write instead of one allocation and one write call per update.
    this._wuBuf = null;
    this._wuLen = 0;

    // Inbound parsing, the server's design: frames are read straight out of the chunk
    // node gave us, and a frame that straddles two reads is kept as the views it
    // arrived in. The only octets the session copies are the nine of a frame header
    // that a read split: they wait in this scratch until the header is complete.
    this._fragHdr = Buffer.allocUnsafe(HEADER_LEN);
    this._frag = 0; // bytes of a straddling frame
    this._fragTarget = null;
    // A straddling DATA payload is NOT assembled: each read's slice of the frame's
    // data region is handed to the application inside that very read's callback,
    // and no array of pieces outlives it. Node does the same: its payload reaches
    // the application in the pieces it arrived in, not in one piece per frame
    // (measured with a frame whose payload was cut in two: node's client gets two
    // chunks, tools/probe-chunking.js).
    //
    // A PADDED payload is the one case where the views are not the payload: its
    // first octet is the pad length and its last octets are padding (RFC 9113
    // 6.1). The pad-length octet gives the data region [1, len - pad) up front,
    // so each read emits only its slice of that region -- the padding never
    // reaches the application and no copy is made.
    // The header of the frame being assembled, kept HERE and not read back from
    // frames.js's FH_TYPE/FH_FLAGS/FH_SID. Those are module-level slots shared by every
    // session in the process, and a straddling frame is dispatched in a LATER _onData()
    // call: another connection's readHeader() in between replaces them, and this session
    // delivers a frame its peer never sent. Measured with 8 sessions x 64 streams of
    // 256 kB (bench/micro/probe-client-framedrop.js): a DATA frame dispatched as WINDOW_UPDATE/0,
    // one whole 16 384-octet frame missing per affected stream, then HPACK
    // COMPRESSION_ERROR and the connection destroyed -- which is what the paired
    // benchmark had been reading as "the client's download is 2.5x slower".
    this._fragType = 0;
    this._fragFlags = 0;
    this._fragSid = 0;
    // Per-frame state of a straddling payload, reset by _startFragFrame: the
    // payload range [from, to) that is delivered, the stream credit was taken
    // from, whether the pad-length octet is still to come, how much of a HEADERS
    // prefix has been copied, and the bounded control-frame scratch.
    this._fragFrom = 0;
    this._fragTo = 0;
    this._fragStream = null;
    this._fragNeedPad = false;
    this._fragPrefixSeen = 0;
    this._fragCtrl = null;
    // CONTINUATION assembly for one inbound header block. A block whose frames all
    // arrived whole is kept in one buffer (_hdr); a block with a frame that straddled
    // a read is kept as the views it arrived in (_hdrPieces). _hdr above the
    // STAGE_MIN floor goes back to the pool one setImmediate after the block
    // finishes -- the release-when-idle rule of item 92, mirrored from the
    // server session (_hdrShrinkQueued arms it; _finishHeaders re-arms after
    // every block).
    this._hdr = null;
    this._hdrPieces = null;
    this._hdrLen = 0;
    this._hdrShrinkQueued = false;
    this._hdrSid = -1;
    this._hdrEnd = false;
    this._hdrFlags = 0; // the HEADERS frame's flags, surfaced on 'response'/'push'
    this._hdrCont = 0;
    // Non-zero while a PUSH_PROMISE block is being assembled: the promised even
    // stream id. _finishHeaders routes to _processPushPromise when this is set.
    this._hdrPush = 0;
    // The first octets of a HEADERS payload -- the pad length and the priority
    // block -- are at most six, and a payload that arrived in pieces has no
    // buffer to read them from: they are copied into this scratch.
    this._hdrPrefix = Buffer.allocUnsafe(6);

    // Outbound: frames are serialised into one staging buffer per batch and queued by
    // reference only when the payload is big enough for the extra writev chunk to beat
    // the memcpy (BODY_MIN). See _frame/_need/_commit/_writePending, which mirror the
    // server's queue exactly.
    this._outQ = [];
    // Bodies of requests whose HEADERS were staged in the current turn. Drained by
    // _flush so every HEADERS of a burst precedes every DATA (see _flush).
    this._bodyQ = null;
    this._stage = null;
    this._stageLen = 0; // bytes of _stage not yet queued
    this._stageCap = STAGE_MIN; // size of the next staging buffer
    this._reuseBuffers = opts.reuseBuffers !== false;
    // A pool is per connection here: connect() has no server object to own a shared one,
    // so a caller that wants one across sessions passes it as `stagingPool`. Default on;
    // `false` keeps the allocate-per-batch behaviour (`_pool === null`).
    this._pool = this._reuseBuffers
      ? (opts.stagingPool === undefined ? [] : opts.stagingPool) : null;
    // _pending collects the full stage buffers of a batch; _returning is the batch whose
    // write callback is still owed, so only one list is in flight at a time (server's shape).
    this._pending = [];
    this._returning = null;
    // A net/TLS socket copies (or encrypts) the bytes at flush, so its write callback is
    // a real ownership boundary and a completed stage can be written into again. A
    // generic stream (stream.duplexPair, a custom createConnection) can push the very
    // buffer we hand it to its peer and hold it until the peer reads -- the callback then
    // fires while the peer is still parsing, and a reused stage would rewrite bytes
    // already promised. Measured on the paused-duplexPair case in
    // test/server-handshake.test.js: GOAWAY(COMPRESSION_ERROR). Those sockets keep the
    // old allocate-per-batch path; TLSSocket is a net.Socket, so one check covers both.
    this._canPool = this._pool !== null && socket instanceof net.Socket;
    this._outLen = 0; // bytes the socket has not been given
    this._writing = false; // one batch in flight per connection
    this._flushScheduled = false;
    this._open = true;
    this._started = false;
    this._queuedReq = null; // requests made before 'connect'
    this._closeRequested = false; // close()/goaway asked to end once drained
    // The error destroy() was handed, and whether destroy() owns the pending
    // 'close' emission. A fatal inbound frame destroys with an ERR_HTTP2_ERROR
    // that must reach the session 'error' event; the deferred emissions below
    // (_onSocketClose / _trackClose) are for the graceful peer-FIN shape only and
    // must neither steal destroy()'s error-carrying nextTick nor fire ahead of it
    // (the documented teardown order is stream error, stream close, session
    // error, session close -- test/client/client-fatal.test.js).
    this._closeError = null;
    this._destroyScheduled = false;
    this._goawayCode = null;
    this._goawayLastStreamID = null;
    // A terminal GOAWAY for a fatal inbound frame has already gone on the wire:
    // node sends one goodbye for a refused frame, while destroy() after a
    // graceful close() still sends a second one (DIVERGENCES.md entry 2/4).
    // Only _fatal sets this: goaway(), close() and an inbound GOAWAY are not a
    // fatal refusal and must leave destroy()'s goodbye alone.
    this._goawayTerminal = false;
    // node's state.destroyCode, set by closeSession from destroy(error, code)
    // (core.js:1246). A stream destroyed while the session is going away derives its
    // rstCode from `goawayCode || destroyCode` (core.js:2503), so the number has to be
    // kept separately from the error object the session reports.
    this._destroyCode = NO_ERROR;
    // One entry per ping awaiting its pong, oldest first: node answers pings out of a queue
    // rather than by matching octets (measured with a raw peer that acknowledges only the
    // second of two outstanding pings -- the FIRST callback fires, with the second ping's
    // octets as its pong). Matching by payload would hand those octets to the wrong callback
    // and, for two identical payloads, lose one of them outright.
    this._pingQ = [];
    // Unbounded-work-per-peer guard (SECURITY §8B): node caps the unanswered-ping
    // queue at maxOutstandingPings (default 10). A full queue is not an error: node
    // calls the callback synchronously with ERR_HTTP2_PING_CANCEL and ping() returns
    // false, and the refused ping never reaches the wire (measured on v26.12.1).
    this._maxPingQ = typeof opts.maxOutstandingPings === 'number'
      ? opts.maxOutstandingPings : DEFAULT_MAX_OUTSTANDING_PINGS;
    // node's inbound header-pair cap (initializeOptions, internal/http2/util.js):
    // default 128, counting every decoded field (pseudo-headers included) per
    // block. A block over the cap is refused per stream with
    // RST_STREAM(ENHANCE_YOUR_CALM) and ERR_HTTP2_STREAM_ERROR (measured on
    // v26.12.1: default boundary at 128 fields, 5 fields refused with cap 4).
    this._maxHeaderListPairs = typeof opts.maxHeaderListPairs === 'number'
      ? opts.maxHeaderListPairs : 128;
    // Response header shapes seen before: the cached object for a block whose bytes
    // we have already decoded under this dynamic-table state (the server's cache).
    this._shapes = opts.shapeCache === false ? null : new Map();
    this._shapeEpoch = 0;
    this._shapeHits = 0;
    this._shapeMisses = 0;

    this._flushSoon = () => {
      this._flushScheduled = false; this._flush();
    };
    this._onWrittenCb = () => this._onWritten();

    this._attachOrSubscribe();
    socket.on('error', (err) => this._onSocketError(err));
    socket.on('close', () => this._onSocketClose());
    socket.on('end', () => { /* peer FIN; 'close' does the teardown */ });
    // The socket setup node's Http2Session constructor does when a handle is
    // available (core.js): no Nagle, and no TLS renegotiation under TLS.
    if (typeof socket.setNoDelay === 'function') {
      socket.setNoDelay();
    }
    if (typeof socket.disableRenegotiation === 'function') {
      socket.disableRenegotiation();
    }
    // The preface and our SETTINGS may only go out once the socket is connected;
    // under TLS that is 'secureConnect' -- the handshake has to complete and pick
    // ALPN before the first octet is written (core.js defers setupHandle the same
    // way: "socket.connecting || socket.secureConnecting"). A createConnection
    // socket can already be established, so start immediately then -- and node's
    // setupHandle runs synchronously in the constructor there, so the setup (the
    // option validations and the initial submission build) runs unguarded and a
    // refused value throws out of connect().
    if (socket.connecting || socket.secureConnecting) {
      const ev = socket instanceof tls.TLSSocket ? 'secureConnect' : 'connect';
      socket.once(ev, () => {
        // node wraps the deferred setupFn in try/catch and destroys the socket with
        // the error (core.js setupHandle's caller): the session reports it through
        // 'error' and no 'connect' fires -- measured on a live node client with
        // remoteCustomSettings: ['x'] (ERR_HTTP2_INVALID_SETTING_VALUE, no uncaught).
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

  // Install the slab adapter or keep node's ordinary 'data' subscription. A
  // still-connecting socket defers this to its connect/secureConnect callback:
  // the TLSWrap cannot take a user buffer before the handshake completes.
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

  // node's setupHandle, in its order: the declared remote custom ids are imported
  // (remoteCustomSettingsToBuffer), then options.settings re-runs through settings() --
  // validateSettings and the packer, whose throw for a refused value (a custom id of 0,
  // say) lands where node's lands: escaping connect() for an already-connected socket,
  // reaching 'error' through socket.destroy(error) for a connecting one. The build
  // parks the initial frame for _sendSettings and accumulates the section into the
  // custom view; the fold-converted named values ride the initial ACK slot, because
  // named values take effect at ACK on this half (see _settingsAcks).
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

  // Joins one submission's custom section into the session's accumulated view: node
  // accumulates at submit (node_http2.cc UpdateLocalCustomSettings) and getSettings
  // reads the list back, so localSettings.customSettings appears as soon as a custom
  // entry was submitted and keeps every entry ever submitted (see accumulateCustom).
  _addCustomEntries(rest) {
    accumulateCustom(rest, this._customEntries);
    if (this._customEntries.size === 0) {
      delete this.localSettings.customSettings;
    } else {
      this.localSettings.customSettings = customView(this._customEntries);
    }
  }

  // ---- start / connect --------------------------------------------------------
  _start() {
    if (this._started) {
      return;
    }
    this._started = true;
    this.connecting = false;
    // What node's setupHandle records once the socket is connected: whether the
    // transport is a TLSSocket, and what ALPN negotiated on it -- 'h2' normally,
    // false when the peer ignored ALPN (prior knowledge over TLS), 'h2c' on a
    // plain socket. Reported as measured off the socket; node does not check the
    // client side against a required value, and neither do we.
    if (this._socket.encrypted) {
      this.encrypted = true;
      this.alpnProtocol = this._socket.alpnProtocol;
    } else {
      this.encrypted = false;
      this.alpnProtocol = 'h2c';
    }
    // Client magic: 24-octet preface, then SETTINGS. This is the frame ordering the
    // server validates on the way in (session.js:771) and the one we owe here.
    // Anything the application queued before the socket connected (a control frame,
    // say) must follow the handshake, never precede it -- so those bytes are set aside,
    // the handshake is staged in front of them, and the set-aside bytes go back into the
    // queue afterwards, which puts them behind SETTINGS on the wire.
    this._commit();
    const preQueued = this._outQ;
    this._outQ = [];
    this._need(PREFACE_LEN);
    f.copyInto(this._stage, this._stageLen, PREFACE, 0, PREFACE_LEN);
    this._stageLen += PREFACE_LEN;
    this._outLen += PREFACE_LEN;
    this._sendSettings();
    // node's connectionWindowSize raises the connection receive window above the
    // 65535 default by granting the difference with one WINDOW_UPDATE(0) at setup
    // (nghttp2_session_set_local_window_size on stream 0). A value at or below the
    // default cannot shrink the live window: no update goes out (an increment must
    // be positive), which is why the peer still reports 65535 on an upload.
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
    // Node's ClientHttp2Session defers 'connect' unconditionally — even for an
    // already-established socket passed via createConnection — so that the caller
    // has a chance to attach a listener after connect() returns and before the
    // event fires.  Without the deferral, this pattern misses the event:
    //   const sess = lite.connect(url, { createConnection: () => alreadyOpenSocket });
    //   sess.on('connect', handler);   // attached after emit already ran synchronously
    this._tick(() => {
      // node's setupHandle emits 'connect' on the next tick even when close() or
      // destroy() already happened while the socket was connecting (core.js:1110).
      // The queued requests below keep their own liveness checks, so a session
      // that died in the meantime submits nothing.
      this.emit('connect');
      if (this._queuedReq !== null) {
        const q = this._queuedReq;
        this._queuedReq = null;
        for (const r of q) {
          // node's requestOnConnect (internal/http2/core.js) opens with
          // `if (session === undefined || session.destroyed) return;` -- and a
          // destroyed stream has already cleared its own kSession (_destroy:2546).
          // So a request the application abandoned while the socket was still
          // connecting (req.destroy(), an aborted signal) submits nothing: the
          // server never sees a stream for it. A session closed in the meantime
          // refuses the request instead, with the same GOAWAY_SESSION error
          // request() itself would have produced. A close() parked before connect
          // is the exception: it is not destroyed and still owes the peer its
          // HEADERS and RST_STREAM (core.js:2113-2122).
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
  // A payload reaches the socket either by reference or by copy, and the difference is
  // who owns the memory. `owned` says it may be kept by reference: the buffer is either
  // one this session allocated for the frame (SETTINGS, RST_STREAM, GOAWAY, PING) or a
  // view of what the application handed to stream.write()/end(), which it may not mutate
  // before the bytes are on the wire -- the same guarantee node:http2 gives. Bodies above
  // BODY_MIN take that path and are never copied. Everything else travels by copy into the
  // staging buffer, because it is a view into memory the next call rewrites -- the HPACK
  // scratch block -- and those payloads are tens of bytes.
  _frame(type, flags, sid, payload, owned) {
    const bodyLen = payload === null || payload === undefined ? 0 : payload.length;
    let len = bodyLen;
    let pad = 0;
    let padded = false;
    if (this._padding !== f.PADDING_NONE && (type === f.DATA || type === f.HEADERS)) {
      const total = f.padTotal(len, this._padding, this.remoteSettings.maxFrameSize);
      if (total > len) {
        pad = total - len - 1;
        padded = true;
        flags |= f.F_PADDED;
        len = total;
      }
    }
    if (owned && bodyLen >= BODY_MIN) {
      this._commit(); // what is staged was produced earlier, so it
      // has to go out first
      const head = Buffer.allocUnsafe(HEADER_LEN);
      writeHeader(head, 0, len, type, flags, sid);
      head[kOwnedHead] = true; // _purgeQueued: the buffer behind this is the body
      let body = payload;
      if (padded) {
        body = Buffer.allocUnsafe(len);
        body[0] = pad;
        if (bodyLen) {
          f.copyInto(body, 1, payload, 0, bodyLen);
        }
        body.fill(0, 1 + bodyLen, len);
      }
      this._outQ.push(head, body);
    } else {
      this._need(HEADER_LEN + len);
      const off = this._stageLen;
      writeHeader(this._stage, off, len, type, flags, sid);
      if (padded) {
        this._stage[off + HEADER_LEN] = pad;
        if (bodyLen) {
          f.copyInto(this._stage, off + HEADER_LEN + 1, payload, 0, bodyLen);
        }
        this._stage.fill(0, off + HEADER_LEN + 1 + bodyLen, off + HEADER_LEN + len);
      } else if (bodyLen) {
        f.copyInto(this._stage, off + HEADER_LEN, payload, 0, bodyLen);
      }
      this._stageLen = off + HEADER_LEN + len;
    }
    this._outLen += HEADER_LEN + len;
    if (!this._inBatch) {
      this._schedule();
    }
  }

  // Room in the staging buffer for n more bytes, committing what it holds to the queue
  // if it does not fit. A buffer that goes into _outQ is never written into again --
  // those bytes may already be on their way to the peer -- so a full buffer is handed
  // over and a fresh one started, one allocation per batch instead of one per frame.
  _need(n) {
    if (this._stage !== null && this._stageLen + n <= this._stage.length) {
      return;
    }
    this._commit();
    let cap = this._stageCap;
    while (cap < n) {
      cap *= 2;
    }
    this._stageCap = Math.min(cap, MAX_OUT_BATCH);
    // Best fit, and a scan rather than the old pop-and-discard; see the
    // server session's _need for the full argument.
    const pool = this._canPool ? this._pool : null;
    let stage;
    if (pool !== null) {
      let best = -1;
      for (let i = pool.length - 1; i >= 0; i--) {
        const b = pool[i];
        if (b.length >= cap && (best === -1 || b.length < pool[best].length)) {
          best = i;
        }
      }
      if (best !== -1) {
        stage = pool.splice(best, 1)[0];
      }
    }
    this._stage = stage !== undefined ? stage : Buffer.allocUnsafe(cap);
  }

  _commit() {
    if (this._stageLen === 0) {
      return;
    }
    this._outQ.push(this._stage.subarray(0, this._stageLen));
    this._pending.push(this._stage); // keep the whole buffer, for reuse after the write
    this._stage = null; // the queued bytes are not ours to write
    this._stageLen = 0;
  }

  // Returns the connection-window octets a dropped DATA frame was charged: the
  // peer will never account octets it never receives, and a purge that forgot
  // the refund would leak the window one dead stream at a time until the
  // connection stalled. Only the data octets were charged (padding is added
  // after the window charge), so only they come back.
  _purgeRefund(len, flags, pad) {
    this._connSendWin += (flags & F_PADDED) !== 0 ? len - 1 - pad : len;
  }

  // Carves the frames of dead streams out of the outbound queue -- the way out
  // of the bind the staging design puts a purge in. One committed chunk of _outQ
  // holds the frames of every stream that wrote while the batch was open, so a
  // "these streams are dead" event (a GOAWAY that refuses them) cannot reach
  // their frames through the queue, and uncork() would fly the whole mixed
  // batch out. The batch is still a frame sequence, though, and every frame
  // names its stream, so the boundaries are walked back out of the bytes
  // (walkStagedFrames) and only the dead streams' frames are taken out: the
  // live staging buffer is compacted in place, and a committed chunk is
  // re-sliced into its kept ranges. Kept frames keep their order, a dropped
  // DATA returns its window (_purgeRefund), and nothing here runs on the
  // write path -- a purge is asked for only by a stream-death event, and a
  // region that does not walk as whole frames is kept untouched, which is the
  // old behaviour and never a corruption. Frames already handed to the socket
  // (the in-flight batch, _returning) belong to the socket -- past recall for
  // everyone, node included; only _outQ and the live _stage are carved.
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
        // an owned pair: the head is the whole frame header, the entry behind
        // it is the body, and the two leave or stay together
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

  // Frames produced outside a read batch -- a request made from an 'open' handler or
  // after an await -- would otherwise sit in the queue until the next frame arrived.
  // Node drains the tick queue before microtasks, so one microtask per batch still
  // coalesces everything produced in the same turn of the loop into a single write.
  _schedule() {
    if (this._flushScheduled) {
      return;
    }
    this._flushScheduled = true;
    queueMicrotask(this._flushSoon);
  }

  _flush() {
    // Bodies of requests framed in this turn wait until here. node's C++ submits every
    // HEADERS produced by a run of request() calls before it pumps any queued body DATA
    // (measured on v26.12.1 with two requests and end()/write()/end('x') bodies: HEADERS
    // 1, HEADERS 3, then DATA 1 on the wire in all three shapes). Releasing the body in
    // _afterRequestHeaders would instead put DATA 1 between the two HEADERS, so a peer
    // with SETTINGS_MAX_CONCURRENT_STREAMS=1 frees the slot and dispatches a second
    // 'stream' handler where node refuses the second stream (test/upstream/
    // max-concurrent-streams.test.js).
    if (this._bodyQ !== null) {
      const q = this._bodyQ;
      this._bodyQ = null;
      // Frames produced by the pump belong to this flush: the write they schedule
      // is the one just below, not a new microtask.
      this._inBatch = true;
      for (let i = 0; i < q.length; i++) {
        q[i]._bodyDeferred = false;
        this._pump(q[i]);
      }
    }
    // leaving a batch, whatever the reason: from here on frames are produced outside a
    // socket read and have to schedule their own write
    this._inBatch = false;
    this._writePending();
  }

  // Hands the queued frames to the socket. The batch is written corked, so the whole of
  // it goes out through one _writev -- both transports implement it -- which is what
  // keeps a HEADERS + DATA + WINDOW_UPDATE batch in a single TCP segment even though the
  // frames were never concatenated into one buffer. Only one batch is ever in flight:
  // the buffers handed over belong to the socket until the callback fires (a TLS socket
  // encrypts at flush time, well after the next read), and an application that keeps
  // writing into a buffer it passed to stream.end() would otherwise change bytes already
  // promised. The queue fills up behind the outstanding write and leaves on _onWritten.
  _writePending() {
    if (this._outLen === 0) {
      return;
    }
    // Nothing leaves before the handshake is laid down: a frame flushed to the socket
    // ahead of PREFACE + SETTINGS makes the peer read it as a pre-preface violation
    // (nghttp2 answers GOAWAY(INTERNAL_ERROR)). _start sets _started and drives the
    // first write itself; until then queued frames simply wait in the staging buffer.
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
    this._commit();
    const batch = this._outQ;
    this._outQ = [];
    const buffers = this._pending;
    this._pending = [];
    this._returning = buffers;
    this._outLen = 0;
    const s = this._socket;
    if (batch.length === 1) {
      // the common case: everything the batch holds went into one staging buffer, so
      // there is nothing to coalesce and corking would only add a round trip through the
      // stream's own buffer (OPTIMIZATION.md item 16).
      s.write(batch[0], this._onWrittenCb);
    } else {
      // one callback for the batch, put on its last chunk: writes complete in order, so
      // the last one is the point at which every buffer in it is the socket's no longer
      s.cork();
      for (let i = 0; i < batch.length - 1; i++) {
        s.write(batch[i]);
      }
      s.write(batch[batch.length - 1], this._onWrittenCb);
      s.uncork();
    }
  }

  _onWritten() {
    this._writing = false;
    // The callback is the ownership boundary: every buffer of the batch is the socket's
    // no longer, so _need can write into one of them again. Cap what we keep so a quiet
    // connection cannot grow the pool without bound.
    const done = this._returning;
    this._returning = null;
    if (done !== null && this._canPool) {
      for (const b of done) {
        if (this._pool.length >= MAX_STAGE_POOL) {
          break;
        }
        this._pool.push(b);
      }
    }
    // Dropping the batch is the whole release: the frames were never assembled into
    // anything shared, so there is no tail to move down and nothing to reset.
    this._writePending();
    // The graceful-close gate counts _outLen, so a close() whose goodbye was still
    // staged when the last stream closed has to be re-checked once the bytes leave.
    // Nothing else runs after the final write: the peer's GOAWAY echo used to supply
    // the second close() that re-checked it, and close() is a no-op the second time
    // (core.js:1654).
    this._maybeClose();
  }

  _discardOut() {
    // The uncommitted stage never reached the socket, so it is ours to hand back; the
    // committed ones in _pending/_returning may be in flight and are dropped, not reused.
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

  _sendSettings() {
    // Built in _setup, where node's setupHandle runs settings() (see the comment
    // there). The initial frame carries the advertised named values, the option bag's
    // folded customs and the custom section.
    this._frame(SETTINGS, 0, 0, this._initialSettings, true);
    this.pendingSettingsAck = true;
    this._settingsPending++;
    // The connection's own first SETTINGS occupies a slot in the ACK queue with no
    // callback, exactly as it occupies one in nghttp2's pending count: its ACK emits
    // 'localSettings' and answers nothing else. Without the slot the first ACK would
    // answer the application's first settings() call instead, and the callback would
    // fire one ACK early (measured against a live node 26 client: event, callback,
    // event). The slot carries the fold-converted named values: named values take
    // effect at ACK on this half.
    this._settingsAcks.push({ cb: undefined, values: this._initialAckValues });
  }

  // The tail shared by a fresh normalisation and a memo hit. `shared` carries the
  // values derived from the headers object; everything read from `options` here is
  // this CALL's, never the first call's.
  _finishRequest(shared, headersParam, options, requestError) {
    const list = shared.list, neverList = shared.nl, method = shared.method;
    let endStream = options === undefined ? undefined : options.endStream;
    if (endStream === undefined) {
      endStream = payloadMeaningless(method);
    }

    // node's refused stream has no id at all: nghttp2 never reserved one, so the
    // binding leaves stream.id undefined even though the session's nextStreamID has
    // advanced past the ceiling (measured on v26.12.1). The id is only assigned to
    // the returned object, never used for wire bookkeeping on a refused request --
    // rstStream and _trackClose find nothing under undefined and are no-ops.
    const stream = new Http2ClientStream(this, requestError === undefined ? this._nextSid : undefined, {});
    // node records what the application passed at this point (kSentHeaders / kRawHeaders,
    // internal/http2/core.js:1902-1904); the getter folds it into the request map on read.
    stream._sentSrc = headersParam;
    // A refusal reserves no id: node's binding never submits the request, so a
    // later request sees the same nextStreamID (client-onconnect-errors).
    if (requestError === undefined) {
      this._nextSid += 2; // the id is reserved now, HEADERS may wait
    }
    // RFC 8336: a 421 (Misdirected Request) answer removes the origin that request
    // was sent to from `originSet`. node records the origin on the stream at
    // request() time -- `stream[kOrigin] = ${scheme}://${authority}` (core.js). It was
    // resolved while the list was normalised from the session's scheme/authority and
    // the application's own pseudo-headers, so a memo hit carries the same value.
    stream._origin = shared.origin;
    // The request-side record that HEADERS carried END_STREAM. Not node's public
    // `endAfterHeaders` -- that flag is set only on an inbound stream whose HEADERS
    // carried END_STREAM (core.js onSessionHeaders), and a PUSH_PROMISE cannot carry
    // it (RFC 9113 6.6), so on a client request it never reads true. The pump reads
    // this internal one to suppress an empty trailing DATA (lib/client/Http2ClientStream.js).
    stream._endOnHeaders = endStream;
    // node's ClientHttp2Session.request() reads options.waitForTrailers to set
    // STREAM_FLAGS_HAS_TRAILERS on the stream, which is what defers the END_STREAM
    // on the last DATA and emits 'wantTrailers'. The flag is only meaningful while
    // the writable half is not already finished by HEADERS (a GET has nothing to
    // trailer) -- node's C++ sets the flag unconditionally, but nghttp2 will not
    // emit wantTrailers for a stream whose writable half is already ended, so h2lean
    // mirrors that observable behaviour.
    stream._waitForTrailers = !!(options && options.waitForTrailers) && !endStream;
    if (endStream) {
      stream.end();
    }
    // node's ClientHttp2Session.request() wires options.signal via
    // internal/http2/core.js: `validateAbortSignal`, then an abort listener that
    // destroys the stream with an AbortError whose cause is signal.reason. The
    // listener is disposed on stream 'close'. An already-aborted signal destroys
    // the stream immediately, without a wire frame. The error has to be an instance
    // of the class, not merely named 'AbortError': _destroy derives CANCEL from
    // `err instanceof AbortError` (core.js:2516) and INTERNAL_ERROR from anything else.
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

    // hp: the original headersParam object. When the application reuses the same
    // object across requests, the HPACK encoder produces identical bytes every time
    // after the dynamic table stabilises, and _sendRequest can use _blocks to replay
    // the encoded block without re-encoding. (The server's shareHeaders equivalent.)
    const req = { stream, list, nl: neverList, end: endStream, hp: headersParam };
    if (requestError !== undefined) {
      // node's requestOnError: destroy the stream with the captured error on the
      // next tick, and submit nothing. The id is never used here: a destroyed or
      // GOAWAYed session submits nothing, and at the ID ceiling no id was
      // reserved at all.
      this._tick(() => stream.destroy(requestError));
    } else if (this._started) {
      this._enqueue(req);
    } else {
      // node's request() keeps ONE internal once('connect') listener for the
      // whole pending batch (core.js kPendingRequestCalls), so eleven requests
      // before connect do not trip MaxListenersExceededWarning. h2lean drains
      // _queuedReq in the same tick after emit('connect'); the listener only
      // carries the public listener-count shape.
      if (this._queuedReq === null) {
        this._queuedReq = [];
        this.once('connect', noop);
      }
      this._queuedReq.push(req);
    }
    return stream;
  }

  // request(): the node-shaped surface. Accepts an object, an array of pairs, or
  // nothing; fills the request pseudo-headers from the session's scheme/authority
  // unless the application supplied them; returns a ClientHttp2Stream.
  request(headersParam, options) {
    // Argument validation stays synchronous, but a session-state failure is deferred
    // to the returned stream: node's request() captures it here and dispatches
    // `process.nextTick(requestOnError)` -- `this.destroy(error)` -- instead of
    // submitting (internal/http2/core.js:1836-1844, :1930-1931). The reason is in
    // node's own comment: a retry issued from a stream callback must not throw
    // before the session's lifecycle handlers have run.
    let requestError;
    if (this.destroyed) {
      requestError = httpErr('ERR_HTTP2_INVALID_SESSION', 'The session has been destroyed');
    } else if (this.closed) {
      requestError = httpErr('ERR_HTTP2_GOAWAY_SESSION',
        'New streams cannot be created after receiving a GOAWAY');
    } else if (this._nextSid > 0x7fffffff) {
      // node's binding refuses the 2^31st client id with STREAM_ID_NOT_AVAILABLE,
      // which requestOnConnect reports on the stream (internal/http2/core.js).
      // The reserved id is not advanced by a refusal -- state.nextStreamID stays
      // 2147483649 after setNextStreamID(0x7fffffff) and two requests.
      requestError = httpErr('ERR_HTTP2_OUT_OF_STREAMS',
        'No stream ID is available because maximum stream ID has been reached');
    }
    checkRequestOptions(options);
    // A frozen headers object (or array of pairs) fixes its own slots, so the list
    // normalised on its first sighting stays valid on later ones -- provided every
    // field converted to a string there was a primitive. A nested object can still
    // change what String() produces after the freeze, and so can the array behind
    // sensitiveHeaders; those objects are re-normalised instead (see `stable` below).
    // Options are never memoized.
    const hpObj = headersParam !== undefined && headersParam !== null
      && typeof headersParam === 'object';
    const frozen = hpObj && Object.isFrozen(headersParam);
    if (frozen && this._prepared !== undefined) {
      const memo = this._prepared.get(headersParam);
      if (memo !== undefined) {
        return this._finishRequest(memo, headersParam, options, requestError);
      }
    }
    // No defensive copy of options: node spreads it because it validates and
    // then MUTATES the copy (setAndValidatePriorityOptions, options.endStream =
    // ... in internal/http2/core.js request()); h2lean has no priority options
    // and only reads endStream below, so the copy had no reader -- one object
    // allocation per request removed. A null options now throws where it used
    // to be silently accepted; node throws ERR_INVALID_ARG_TYPE there too
    // (assertIsObject, measured live), so the throw is the closer shape.
    const list = [];
    let method = DEFAULT_METHOD;
    let sawMethod = false;
    // Only primitive keys and values stringify identically on every sighting of a
    // frozen headers param; a nested object's toString (or toLowerCase) may change.
    // The check rides the normalisation loop, so the common all-string case pays
    // only one typeof per field and a frozen object still gets its memo entry.
    let stable = true;

    const src = headersParam === undefined ? {} : headersParam;
    // node's request-header completion differs by input shape: the array path
    // (prepareRequestHeadersArray) PREPENDS missing pseudos before the caller's
    // fields, the object path (prepareRequestHeadersObject) APPENDS them after.
    // buildNgHeaderString then moves every pseudo line to the front in encounter
    // order, so the wire order is method/authority/scheme/path on both paths.
    const arrayForm = Array.isArray(src);
    // node reads the never-indexed names off the headers param's sensitiveHeaders
    // symbol in both shapes -- array or object (buildNgHeaderString reads
    // arrayOrMap[kSensitiveHeaders], internal/http2/util.js) -- lowercases them,
    // and flags every field line whose name is in the list as a never-indexed
    // literal. The wire half is pinned by the server-side receive in
    // test/upstream/sensitive-headers.test.js, the object half by sentHeaders.
    const sensitive = src[KSensitiveHeaders];
    // The array itself is not frozen by freezing its owner; a later push would
    // change which fields are never-indexed, so such an object is not memo-safe.
    if (sensitive !== undefined) {
      stable = false;
    }
    let neverList = null;
    if (Array.isArray(sensitive) && sensitive.length > 0) {
      neverList = new Set();
      for (let i = 0; i < sensitive.length; i++) {
        neverList.add(lowerName(sensitive[i]));
      }
    }
    if (this._strictSingle) {
      // the duplicate check rides _addField's own loop, the way node's
      // processHeader runs it inside buildNgHeaderString's one pass; the scratch
      // is dropped here -- reassigned, not length-cleared, for the same
      // right-trim reason as the module scratch in headers.js (OPTIMIZATION.md item 38)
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
    // list may already contain app pseudo-headers; extract method for the endStream
    // default and the pseudo-header completion node performs.
    for (let i = 0; i < list.length; i += 3) {
      if (list[i] === ':method') {
        method = list[i + 1]; sawMethod = true; break;
      }
    }
    // A plain CONNECT (no :protocol) gets no default :path/:scheme/:authority:
    // node's prepareRequestHeadersObject/Array (internal/http2/util.js) requires
    // the application to supply :authority and refuses a :scheme or :path. An
    // extended CONNECT with :protocol keeps the ordinary pseudo-header fills.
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
      let hasAuthority = false;
      let hasScheme = false;
      let hasPath = false;
      for (let i = 0; i < list.length; i += 3) {
        const key = list[i];
        if (key === ':authority') {
          hasAuthority = true;
        } else if (key === ':scheme') {
          hasScheme = true;
        } else if (key === ':path') {
          hasPath = true;
        }
      }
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

    // Complete the pseudos node fills in, in node's order (:method, :authority,
    // :scheme, :path). The never-indexed flag is the one processHeader would
    // assign to the filled name, so an application that marked e.g. ':path'
    // still marks the default. One unshift/push keeps the array path's fill
    // ahead of the caller's fields and the object path's behind them.
    if (!plainConnect) {
      const missing = [];
      if (!sawMethod) {
        missing.push(':method', method, neverList !== null && neverList.has(':method'));
      }
      if (!list.includes(':authority')) {
        missing.push(':authority', this._authority,
          neverList !== null && neverList.has(':authority'));
      }
      if (!list.includes(':scheme')) {
        missing.push(':scheme', this._scheme, neverList !== null && neverList.has(':scheme'));
      }
      if (!list.includes(':path')) {
        missing.push(':path', '/', neverList !== null && neverList.has(':path'));
      }
      if (missing.length > 0) {
        if (arrayForm) {
          list.unshift(...missing);
        } else {
          list.push(...missing);
        }
      }
    } else if (!sawMethod) {
      list.push(':method', method, neverList !== null && neverList.has(':method'));
    }

    // RFC 8336: a 421 (Misdirected Request) answer removes the origin that request
    // was sent to from `originSet`. node records the origin on the stream at
    // request() time -- `stream[kOrigin] = ${scheme}://${authority}` (core.js), where
    // `scheme`/`authority` are the values `prepareRequestHeadersObject`/`...Array`
    // (util.js) resolved for this request: the application's own ':scheme', or
    // `session[kProtocol].slice(0, -1)` when it gave none; and `getAuthority()`'s
    // choice of ':authority', then 'host', then `session[kAuthority]`. The pseudo-
    // headers are only filled into the outbound list later, in _sendRequest, so the
    // same resolution is done here against the list as it stands.
    let originScheme, originAuthority;
    for (let i = 0; i < list.length; i += 3) {
      const key = list[i];
      if (key === ':scheme') {
        if (originScheme === undefined) {
          originScheme = list[i + 1];
        }
      } else if (key === ':authority') {
        originAuthority = list[i + 1]; break;
      } else if (key === 'host' && originAuthority === undefined) {
        originAuthority = list[i + 1];
      }
    }
    const origin = `${originScheme === undefined ? this._scheme : originScheme}`
      + `://${originAuthority === undefined ? this._authority : originAuthority}`;
    // A frozen headers object with only primitive fields fixes both the list and the
    // origin derived from them: a second sighting reuses both, while every option is
    // still read from the current call in _finishRequest. The WeakMap drops the entry
    // with the object, the way _blocks does for encoded blocks.
    const stream = this._finishRequest({ list, nl: neverList, method, origin },
      headersParam, options, requestError);
    if (frozen && stable) {
      if (this._prepared === undefined) {
        this._prepared = new WeakMap();
      }
      this._prepared.set(headersParam, { list, nl: neverList, method, origin });
    }
    return stream;
  }

  // Open a request if a concurrency slot is free, otherwise park it. The peer's
  // SETTINGS_MAX_CONCURRENT_STREAMS bounds how many streams may be open at once; a
  // request beyond that limit keeps its reserved id but its HEADERS wait in the queue
  // until an open stream closes (RFC 9113 5.1.2, 6.5.2).
  //
  // The request is NOT held back until the peer's SETTINGS have been applied. Node
  // does not hold it back either: its client emits 'connect' as soon as the socket
  // is up (internal/http2/core.js setupHandle -> nextTick(emit, 'connect')) and
  // submits the request then, so the request goes out in the first flight. Measured
  // against a raw server that delays its SETTINGS by 200 ms: node's request HEADERS
  // arrive at 5 ms, while h2lean's used to arrive at 225 ms -- after the SETTINGS it
  // was waiting for -- which is a round trip on every session's first request
  // (tools/probe-client-first.js).
  //
  // What the peer's SETTINGS would have told us is applied when it is known: the
  // window a stream runs on is taken when the stream is opened (_openStream), and a
  // peer that will not take the stream answers REFUSED_STREAM -- which is what
  // node's client gets for a burst fired before the peer's SETTINGS land too.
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
    // RFC 9113 6.9.2: a stream runs on the peer's SETTINGS_INITIAL_WINDOW_SIZE. The
    // stream object was built when the application asked for the request, which may
    // have been before the peer's SETTINGS arrived -- and the delta a later SETTINGS
    // applies reaches only the streams that are open by then (see _applySettings).
    // Taking the window here, where the stream is actually opened, is what makes it
    // the peer's number and not the 65535 default the peer may never have chosen.
    req.stream._sendWin = this.remoteSettings.initialWindowSize;
    req.stream._opened = true;
    this._liveWire++;
    this._streams.set(req.stream.id, req.stream);
    this._sendRequest(req.stream, req.list, req.nl, req.end, req.hp);
    // node's request() creates a pending stream and calls [kInit](id, handle) when
    // the id is assigned (core.js:853, 2186-2200); that emits 'ready' after the
    // HEADERS have been submitted and before the peer can answer. A request made
    // while the session is connecting is how an application observes it; a
    // request on an already-connected session gets its id inside request(), so
    // node's own listener has to have been attached before that call.
    req.stream.emit('ready');
    if (req.stream._pendingCloseCode !== undefined) {
      // node's finishCloseStream defers the reset to 'ready' for a stream closed
      // while pending (core.js:2113). _sendRequest has framed the HEADERS by now;
      // rstStream() would skip the stream because push(null) set _rEof and the
      // empty body set _endSent, so submit the frame here and retire the id the
      // same way rstStream does, before the stream's own teardown runs. The body is
      // still owed (close(NO_ERROR) after end()), so release it before the reset
      // retires the id.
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

  // A slot just freed (a stream closed): start queued requests while the peer's
  // concurrency limit and the live connection allow.
  _drainQueue() {
    if (this.destroyed || this._closeEmitted) {
      return;
    }
    const max = this.remoteSettings.maxConcurrentStreams;
    while (this._outboundQueue.length > 0 && (max === undefined || this._liveWire < max)) {
      const req = this._outboundQueue.shift();
      if (this.closed && req.stream.id > (this._goawayLastStreamID || 0)) {
        // past the peer's GOAWAY mark: this request will not be carried; surface it.
        req.stream.destroy(httpErr('ERR_HTTP2_GOAWAY_SESSION',
          'New streams cannot be created after receiving a GOAWAY'));
        continue;
      }
      if (req.stream.destroyed) {
        // The 'connect' tick skips a request the application abandoned while the
        // socket was still connecting (node's requestOnConnect destroy check); a
        // request queued behind the concurrency limit abandoned the same way must
        // not open either -- opening it would frame HEADERS for a stream nobody
        // holds and set _opened on a torn-down object.
        continue;
      }
      this._openStream(req);
    }
  }

  // Normalises one application-supplied field into the flat [name, value, never, ...]
  // list: lower-cases names, coerces pseudo/regular, rejects connection-specific
  // fields (RFC 9113 8.2.2) and a non-token name (RFC 9113 8.2.1) exactly as node's
  // prepareRequestHeaders* does for a client request. The third slot carries the
  // never-indexed flag the encoder writes into the literal form (0x10): node flags
  // each line whose lower-cased name is in the headers param's sensitiveHeaders
  // list (buildNgHeaderString, internal/http2/util.js), and `neverList` is that
  // list as a Set, or null when the application marked nothing.
  //
  // The strict single-value rule rides this same loop, the way node's processHeader
  // runs it inside buildNgHeaderString's one pass (internal/http2/util.js): a
  // multi-element array on one of the fields throws before anything is pushed, and
  // a second copy of a field already seen throws against _singlesSeen. Both verdicts
  // were measured on v26.12.1 -- the array case before the pseudo-header is looked
  // at, which is why the check stands above the pseudo branch; an empty array is
  // skipped before any bookkeeping (node's `case 0: return`), so it neither pushes
  // a value nor spends a slot in _singlesSeen. The check uses the outbound set:
  // content-encoding left it on v26.15.0 and its array now travels as two field
  // lines here too; the inbound set is untouched.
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
    // The colon test is spelled as a code-point read, where lib/headers.js uses
    // `key[0] === ':'`. Not a style difference: the one-character read boxes a new
    // one-char string, and charCodeAt is the cheaper spelling on every input --
    // the fall-through case and the match case alike (OPTIMIZATION.md item 33).
    if (key.charCodeAt(0) === 58 /* : */) {
      // assertValidPseudoHeaderTrailer (internal/http2/util.js) throws for EVERY
      // colon key, including the request pseudo-headers. A trailer block carries
      // no pseudo-header at all (measured on v26.12.1 with all five request
      // pseudo-keys and with an unknown one: TypeError ERR_HTTP2_INVALID_PSEUDOHEADER
      // and the same message shape, lowercased from the key the caller passed).
      if (isTrailer) {
        throw httpErr('ERR_HTTP2_INVALID_PSEUDOHEADER',
          `"${key}" is an invalid pseudoheader or is used incorrectly`, TypeError);
      }
      // node's JS-layer assertValidPseudoHeader (internal/http2/util.js:114-121)
      // admits all six names on a request, ':status' included; whether nghttp2 later
      // accepts the block is a different question from this synchronous verdict.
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

  // The bound node checks before submitting a HEADERS block, from the same list the
  // encoder consumes. Computed separately so a refused request keeps the old
  // encode-then-refuse path and its encoder state, while an accepted one can skip the
  // per-request buffer entirely.
  _boundOfList(list) {
    let bound = 12;
    for (let i = 0; i < list.length; i += 3) {
      bound += 12 + list[i].length + list[i + 1].length;
    }
    return bound;
  }

  _sendRequest(stream, list, neverList, end, hp) {
    // The pseudo-headers were completed in request(), in node's shape-specific
    // order. Hand the whole list to HPACK.
    //
    // The outbound block cache: when the same headersParam object is passed to
    // request() again and the encoder's dynamic-table epoch has not moved since
    // we last encoded it, the HPACK block is byte-identical to the cached form.
    // Replaying the cached bytes skips orderPseudo and _encodeRequest entirely; on
    // a memo hit _addField was skipped too, because request() reuses the list it
    // normalised from the frozen object on its first sighting. A fresh object still
    // pays for _addField there -- the block cache alone does not remove that work.
    // This is the server's shareHeaders mechanism inverted: on the
    // server the same idea caches outbound response blocks; here it caches outbound
    // request blocks. The WeakMap entry is dropped with the object itself (no
    // explicit invalidation), and epoch mismatch handles dynamic-table changes.
    // The subarray the cache holds is stable: _encodeRequest's buf is freshly
    // allocated each call, so the view stays alive as long as the entry is reachable.
    const cached = hp !== undefined && hp !== null && typeof hp === 'object'
      ? this._blocks.get(hp) : undefined;
    let block;
    let bound;
    if (cached !== undefined && cached.epoch === this._encoder.epoch) {
      block = cached.block;
      bound = cached.bound;
    } else {
      // in place: `list` is built by _addField for this request only
      orderPseudo(list);
      bound = this._boundOfList(list);
      if (bound + PRIORITY_SPECLEN <= this._maxSendBlock) {
        // Accepted: encode straight into the session's staging buffer -- no
        // per-request block allocation and no block copy. The rare refusal below
        // keeps the old path, so the encoder advances there exactly as it did before.
        stream._sid = stream.id;
        this._writeRequestBlockAt(stream.id, list, end, hp);
        this._afterRequestHeaders(stream);
        return;
      }
      const epoch0 = this._encoder.epoch;
      const once0 = this._encoder.onceCount;
      block = this._encodeRequest(list);
      bound = sentBound;
      if (hp !== undefined && hp !== null && typeof hp === 'object') {
        // A block is replayable only when the object cannot mutate and the encode left
        // the table exactly as it found it (lib/headers.js block cache rule): a first
        // or second sighting changes how the same fields encode next time.
        const enc = this._encoder;
        if (Object.isFrozen(hp) && enc.epoch === epoch0 && enc.onceCount === once0) {
          this._blocks.set(hp, { epoch: enc.epoch, block, bound });
        } else {
          this._blocks.delete(hp);
        }
      }
    }
    stream._sid = stream.id;
    if (this._sendHeaders(stream.id, block, end, bound, true)) {
      // The HEADERS never reached the wire, so the stream never opened: no body may
      // follow it and _headersSent stays false. The deferred close in _refuseBlock is
      // what finishes the Duplex.
      return;
    }
    this._afterRequestHeaders(stream);
  }

  // Release a body parked for the flush ahead of a local stream close (NO_ERROR
  // after end()). The body is still owed to the peer; only the write() queue the
  // close drops is what this settles.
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

  // HEADERS is now queued. The application may still write to the stream later in
  // this same turn; node's C++ submits every HEADERS of such a burst before any body
  // DATA, so hold this stream's pump until _flush (which runs after the turn).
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

  _encodeRequest(list) {
    const enc = this._encoder;
    // The dynamic-table-size announcement has to precede the block it applies to, and its
    // length is not known before the block is written: the field lines are what change the
    // table, and the announcement reports where the table ended up. Five octets are
    // reserved at the front of the one buffer this block is encoded into, and
    // takeSizeUpdateInto() writes the announcement there and returns the exact offset
    // the field lines start at -- no intermediate Buffer and no copy.
    let cap = 0;
    // nghttp2's outbound estimate, accumulated in the pass that already sizes the
    // scratch -- the same formula and the same string-length-not-octets rule
    // lib/headers.js encodeAt states. Published in a module slot rather than returned
    // alongside the buffer: the block cache below has to carry it too, and a second
    // return value would mean an object per request.
    let bound = 12;
    for (let i = 0; i < list.length; i += 3) {
      cap += Encoder.maxBytesOf(list[i], list[i + 1]);
      bound += 12 + list[i].length + list[i + 1].length;
    }
    sentBound = bound;
    // Without a size update the block IS the buffer: _sendHeaders runs before any later
    // encode can rewrite it, and _frame(owned=false) puts a stable copy in the batch.
    // With one, the old form was Buffer.concat([update, block]) -- a second allocation,
    // a second copy of the whole block and a temporary array per request. The announcement
    // now goes straight into the reserved headroom (OPTIMIZATION.md item 14). The returned
    // view then starts past the front of its buffer -- every consumer here reads
    // .length/.copy/write(), all of which honour byteOffset.
    const buf = Buffer.allocUnsafe(5 + cap);
    enc.unsettled = false;
    let off = enc.takeSizeUpdateInto(buf, 0);
    for (let i = 0; i < list.length; i += 3) {
      off = enc.write(buf, off, list[i], list[i + 1], list[i + 2]);
    }
    return buf.subarray(0, off);
  }

  // The accepted-request path: the size update is consumed into the destination, every
  // field line is encoded there, and the 9-octet frame headers are inserted in place
  // from the last CONTINUATION backwards -- the same shape as the server's
  // _writeBlockAt (OPTIMIZATION.md items 14, 68). The cache gets one owned snapshot;
  // later sightings of the same object replay it through _sendHeaders as before.
  _writeRequestBlockAt(sid, list, end, hp) {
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
      // Padding is opt-in, so keep the single-stage layout of the common path.
      // Encode into one owned buffer and let _sendHeaders/_frame pad each frame;
      // the table-size update has to be written before the fields either way.
      const raw = Buffer.allocUnsafe(cap);
      let endOff = enc.takeSizeUpdateInto(raw, 0);
      enc.unsettled = false;
      for (let i = 0; i < list.length; i += 3) {
        endOff = enc.write(raw, endOff, list[i], list[i + 1], list[i + 2]);
      }
      if (hp !== undefined && hp !== null && typeof hp === 'object') {
        if (Object.isFrozen(hp) && enc.epoch === epoch0 && enc.onceCount === once0) {
          this._blocks.set(hp, { epoch: enc.epoch,
            block: Buffer.from(raw.subarray(0, endOff)), bound });
        } else {
          this._blocks.delete(hp);
        }
      }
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
      if (Object.isFrozen(hp) && enc.epoch === epoch0 && enc.onceCount === once0) {
        this._blocks.set(hp, { epoch: enc.epoch,
          block: Buffer.from(dst.subarray(payloadOff, o)), bound });
      } else {
        this._blocks.delete(hp);
      }
    }
    if (!this._inBatch) {
      this._schedule();
    }
  }

  // Returns true when the block was refused. `opening` says whether this HEADERS is the
  // one that opens the stream on the wire, which is what decides the refusal's shape:
  // nghttp2's prep-error path closes a stream-opening request HEADERS itself with
  // NGHTTP2_REFUSED_STREAM (nghttp2_session.c, session_prep_frame), while a trailer block
  // is refused on a stream that is already open and nghttp2 closes nothing -- so there
  // node's own deferred close(FRAME_SIZE_ERROR) is what lands. Both were measured on
  // v26.12.1 against a node server: the request refusal puts NOTHING on the wire (the
  // server sees no stream at all and its session closes with goawayCode 0) and reports
  // rstCode 7; the trailer refusal puts RST_STREAM(6) out and the peer reports
  // ERR_HTTP2_STREAM_ERROR / rstCode 6.
  _sendHeaders(sid, block, end, bound, opening) {
    if (bound + PRIORITY_SPECLEN > this._maxSendBlock) {
      this._refuseBlock(sid, opening ? REFUSED_STREAM : FRAME_SIZE_ERROR, !opening);
      return true;
    }
    const max = this.remoteSettings.maxFrameSize;
    // END_STREAM belongs on the HEADERS frame, not on the CONTINUATION that finishes the
    // block -- RFC 9113 6.2 / 5.1 / 8.1, the same rule lib/server/Http2ServerSession.js sendHeaders states.
    const es = end ? F_END_STREAM : 0;
    if (block.length <= max) {
      // owned=false: the batch keeps a copy, because `block` may be the encoder
      // scratch; one memcpy, and the double allocation the old by-reference path cost
      // is gone.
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

  // node's onFrameError (internal/http2/core.js:677): 'frameError' goes out synchronously
  // on the stream while the session still holds it, and the close is deferred a turn so a
  // GOAWAY already in flight can arrive first. `onWire` is whether this stream's HEADERS
  // reached the peer -- see _sendHeaders for why the two refusals differ.
  _refuseBlock(sid, code, onWire) {
    const stream = this._streams.get(sid);
    (stream === undefined ? this : stream).emit('frameError', HEADERS, FRAME_SIZE_ERROR, sid);
    setImmediate(() => {
      if (stream !== undefined && !stream.destroyed) {
        // closeStream (core.js:2071) records the code and finishes the writable half the
        // application left open. Recording it is what makes the destroy below derive the
        // error from this code instead of overriding it with INTERNAL_ERROR.
        stream._reset = true;
        stream._closeStream(code);
        // The RST_STREAM is submitted here with the refusal's own code, not left to the
        // Duplex's _destroy. node submits it from closeStream (core.js:2095) before the
        // destroy derives the error from rstCode, and the peer is measured to report the
        // code this stream closed with. Both branches drop the id, so the rstStream inside
        // _destroy finds nothing and puts no second reset on the wire.
        if (onWire) {
          this.rstStream(sid, code);
        } else {
          // nghttp2 closed the stream itself at prep time, so no RST_STREAM is
          // submitted for it at all -- a reset for a stream the peer never saw would
          // be a connection error (measured: the server arm sees nothing).
          this._dropStream(sid);
        }
        // No error argument: onStreamClose destroys with none (core.js:624) and _destroy
        // synthesizes ERR_HTTP2_STREAM_ERROR from rstCode, which is null for codes 0 and 8.
        stream.destroy();
      }
      this.close();
    });
  }

  // Flow-controlled send for the writable half of a stream. Called from the Duplex's
  // _write/_final and again from WINDOW_UPDATE / SETTINGS to resume a stalled body.
  _pump(stream) {
    // A body written in the same turn as the request's HEADERS waits for _flush,
    // which releases it behind every HEADERS of that turn (node's frame order).
    // Once released the flag is clear and later writes pump inline as before.
    if (stream._bodyDeferred) {
      return;
    }
    // The peer reset this stream. nghttp2 refuses DATA and HEADERS on a closed stream
    // ("After calling close ... no DATA and HEADERS frames may be sent",
    // internal/http2/core.js), but closeStream called end() anyway, so the Duplex still
    // owes its 'finish'. Settle the writable here rather than frame an END_STREAM for a
    // stream the peer has already closed.
    if (stream._reset) {
      stream._pending = null;
      stream._pendingOff = 0;
      if (stream._writeCb !== null) {
        stream._writeCb = null; stream._writeCbNT();
      }
      stream._writableDone();
      return;
    }
    // No bytes may leave before the stream's HEADERS: DATA on an unopened stream id
    // is a connection error, and nghttp2 answers it with GOAWAY(INTERNAL_ERROR). A
    // write() that arrives before 'connect' parks its payload in _pending and waits
    // for _sendRequest to flip _headersSent and call us again.
    if (!stream._headersSent) {
      return;
    }
    const max = this.remoteSettings.maxFrameSize;
    // waitForTrailers defers the END_STREAM: the last DATA goes out without the flag,
    // 'wantTrailers' fires on the next tick, and sendTrailers() puts HEADERS with
    // END_STREAM later. Mirrors node's STREAM_FLAGS_HAS_TRAILERS path in core.js
    // finishWrite -- shutdownWritable is skipped so the wire stays open, and the
    // Duplex's 'finish' is still emitted because finishWrite itself runs.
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
          // node's client order: 'wantTrailers' fires from nghttp2's shutdown
          // callback and THEN the Duplex 'finish' runs via finishWrite's cb. Do
          // the same here: emit synchronously into the stream's emit queue, then
          // hand the writable back so the Duplex's _final callback runs after.
          emitWantTrailers(stream);
          stream._writableDone();
          return;
        }
        break; // a further write may follow
      }
    }
    // The write callback asked _driveW for the next chunk. In the trampoline that
    // request is deferred to the active loop, so do not finalize END_STREAM here
    // while queued bytes are still owed -- the outer loop frames them first.
    if (stream._driveAgain) {
      return;
    }
    // Everything is framed and we are finalizing: close the message with END_STREAM,
    // unless the GET put it on HEADERS already.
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

  // Put a trailer HEADERS+END_STREAM block on the wire for a stream whose last DATA
  // withheld its END_STREAM flag (waitForTrailers). Called by Http2ClientStream.
  // sendTrailers(). Mirrors what the server path does in lib/Http2Stream.js: encode the
  // field lines through the session's HPACK encoder (never a pseudo-header) and hand
  // them to _sendHeaders with end=true.
  _sendTrailers(stream, trailers) {
    if (this.destroyed || stream.destroyed) {
      return;
    }
    const list = [];
    this._singlesSeen = [];
    const src = trailers === undefined || trailers === null ? {} : trailers;
    // The never-indexed mark rides the trailers param's sensitiveHeaders symbol the
    // same way it does on a request (buildNgHeaderString reads it in both shapes).
    const sensitive = src[KSensitiveHeaders];
    let neverList = null;
    if (Array.isArray(sensitive) && sensitive.length > 0) {
      neverList = new Set();
      for (let i = 0; i < sensitive.length; i++) {
        neverList.add(lowerName(sensitive[i]));
      }
    }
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
    // RFC 9113 8.1: a trailer block carries no pseudo-header. _addField throws
    // ERR_HTTP2_PSEUDOHEADER_NOT_ALLOWED for one, and node does the same here.
    const block = this._encodeRequest(list);
    const bound = sentBound;
    if (block.length === 0) {
      // An empty trailer map is not a HEADERS frame: the END_STREAM that waitForTrailers
      // withheld from the body rides on a zero-length DATA instead (the same rule the
      // server path applies in lib/Http2Stream.js sendTrailers, measured against node). A
      // pending table-size update makes the block non-empty, so it is never dropped here.
      // With padding enabled the empty DATA end() submits alongside the
      // trailers carries a pad-length octet and becomes visible on the wire,
      // ahead of the END_STREAM frame (measured on node 26).
      if (this._padding !== f.PADDING_NONE) {
        this._frame(DATA, 0, stream.id, null, false);
      }
      this._frame(DATA, F_END_STREAM, stream.id, null, false);
    } else {
      if (this._sendHeaders(stream.id, block, true, bound, false)) {
        // The END_STREAM this block carried never went out; _refuseBlock's deferred
        // close finishes the writable half instead.
        return;
      }
    }
    stream._endSent = true;
    this._flush();
  }

  // ---- inbound ----------------------------------------------------------------
  // The server's parse loop, mirrored: a frame that fits inside the chunk is handled
  // in place with no copy at all, and a straddling frame's payload is delivered in
  // the very read that produced it -- a DATA slice reaches the application as the
  // view node handed us, a header block is accumulated out of those views, and a
  // control frame is put in a buffer of its own for the parse. Nothing that could
  // grow with a slow peer is retained between reads.
  _onData(chunk) {
    const n = chunk.length;
    let i = 0;
    this._inBatch = true;

    while (i < n) {
      if (this._frag > 0) {
        // continuing a frame that straddles reads: take no more than it wants
        const want = this._fragTarget === null
          ? HEADER_LEN - this._frag
          : this._fragTarget - this._frag;
        const take = Math.min(want, n - i);
        if (take <= 0) {
          break;
        }
        if (this._fragTarget === null) {
          // the frame's header is still incomplete: its octets wait in the
          // scratch until the header is whole
          f.copyInto(this._fragHdr, this._frag, chunk, i, i + take);
        } else {
          // Payload bytes of a straddling frame: deliver this read's slice now.
          // Nothing is kept for the next read -- no array of DATA pieces.
          if (!this._feedFragPayload(chunk.subarray(i, i + take), this._frag - HEADER_LEN)) {
            return;
          }
        }
        this._frag += take;
        i += take;
        if (this._fragTarget === null && this._frag === HEADER_LEN) {
          readHeader(this._fragHdr, 0);
          if (!this._allowFrame(fh.type, fh.len, fh.flags)) {
            return;
          }
          this._fragTarget = HEADER_LEN + fh.len;
          this._fragType = fh.type;
          this._fragFlags = fh.flags;
          this._fragSid = fh.sid;
          // Set up the per-frame state before any of its payload is delivered.
          if (!this._startFragFrame()) {
            return;
          }
        }
        if (this._fragTarget !== null && this._frag === this._fragTarget) {
          if (!this._finishFragFrame()) {
            return;
          }
          this._frag = 0;
          this._fragTarget = null;
        }
        continue;
      }

      if (n - i < HEADER_LEN) { // even the header is incomplete
        this._fragTarget = null;
        this._frag = n - i;
        f.copyInto(this._fragHdr, 0, chunk, i, n);
        break;
      }

      readHeader(chunk, i);
      if (!this._allowFrame(fh.type, fh.len, fh.flags)) {
        return;
      }
      const total = HEADER_LEN + fh.len;
      if (n - i < total) { // header known, payload straddles
        this._fragTarget = total;
        this._fragType = fh.type;
        this._fragFlags = fh.flags;
        this._fragSid = fh.sid;
        this._frag = n - i;
        // Set up, then feed the payload octets already in this chunk right now.
        // The rest arrives in later reads, each delivered in its own callback.
        if (!this._startFragFrame()) {
          return;
        }
        const piece = chunk.subarray(i + HEADER_LEN, n);
        if (piece.length > 0 && !this._feedFragPayload(piece, 0)) {
          return;
        }
        break;
      }
      if (!this._handle(fh.type, fh.flags, fh.sid, chunk, i + HEADER_LEN, fh.len)) {
        return;
      }
      i += total;
      if (!this._open) {
        return;
      }
    }

    this._endBatch();
  }

  // Called once a straddling frame's header is whole: run the checks that must
  // precede any delivered byte and set up the state the reads feed. Nothing of
  // the payload is retained here.
  _startFragFrame() {
    const type = this._fragType;
    const flags = this._fragFlags;
    const sid = this._fragSid;
    const len = this._fragTarget - HEADER_LEN;
    // RFC 9113 6.10: the same rule the whole-frame path applies (see _handle).
    if (this._hdrSid !== -1 && type !== CONTINUATION) {
      return this._fatal(PROTOCOL_ERROR, 'frame interleaved with an unfinished header block');
    }
    this._fragFrom = 0;
    this._fragTo = len;
    this._fragStream = null;
    this._fragNeedPad = false;
    this._fragPrefixSeen = 0;
    this._fragCtrl = null;
    if (type === DATA) {
      // RFC 9113 6.1: a padded payload's views are not the payload -- the pad
      // length is at the front and the padding at the back -- so the data region
      // is known only when the pad-length octet arrives in a read.
      if (flags & F_PADDED) {
        if (len === 0) {
          return this._fatal(PROTOCOL_ERROR, 'padded DATA frame with an empty payload');
        }
        this._fragNeedPad = true;
        this._fragFrom = 1;
        return true;
      }
      const stream = this._accountData(sid, len, flags);
      if (stream === undefined) {
        return false;
      }
      this._fragStream = stream;
      return true;
    }
    if (type === HEADERS) {
      // the pad length and priority block are copied into _hdrPrefix as they arrive
      return true;
    }
    if (type === CONTINUATION) {
      // the same two rules the whole-frame path applies (see _handle)
      if (this._hdrSid !== sid) {
        return this._fatal(PROTOCOL_ERROR, 'CONTINUATION without HEADERS');
      }
      if (++this._hdrCont > MAX_CONTINUATIONS) {
        return this._fatal(PROTOCOL_ERROR, 'CONTINUATION: too many frames for one block');
      }
      return true;
    }
    // Control frames are rare and their length is already bounded: grow a
    // scratch only as bytes actually arrive, so a declared-but-unsent PING or
    // SETTINGS (which _allowFrame does not cap) cannot allocate a huge buffer.
    if (len === 0) {
      this._fragCtrl = Buffer.allocUnsafe(0);
    }
    return true;
  }

  // `piece` is this read's view of the frame's payload starting at `payloadOff`.
  // The deliverable slice is emitted now, never kept for the next read.
  _feedFragPayload(piece, payloadOff) {
    const sid = this._fragSid;
    const type = this._fragType;
    const len = this._fragTarget - HEADER_LEN;
    if (type === DATA) {
      if (this._fragNeedPad) {
        // The first payload octet is the pad length; the padding is the last
        // `pad` octets, so the data is [1, len - pad) of the payload.
        const pad = piece[0];
        this._fragNeedPad = false;
        if (pad >= len) {
          return this._fatal(PROTOCOL_ERROR, 'pad larger than the DATA payload');
        }
        this._fragTo = len - pad;
        const stream = this._accountData(sid, len - 1 - pad, this._fragFlags);
        if (stream === undefined) {
          return false;
        }
        this._fragStream = stream;
      }
      const from = payloadOff > this._fragFrom ? payloadOff : this._fragFrom;
      const to = payloadOff + piece.length < this._fragTo
        ? payloadOff + piece.length : this._fragTo;
      if (to > from && this._fragStream !== null) {
        // Credit was taken for the whole frame; release it as the application
        // takes each slice, exactly as the whole-frame path does. A stream that
        // was reset or destroyed between reads is gone from _streams, so
        // _accountData returned undefined and _fragStream stayed null: discard
        // the rest of this frame's payload instead of dereferencing it. The
        // whole-frame path (_onDataFrame) makes the same discard.
        this._fragStream._onData(piece.subarray(from - payloadOff, to - payloadOff));
      }
      return true;
    }
    if (type === HEADERS) {
      const pre = len < 6 ? len : 6;
      if (this._fragPrefixSeen < pre) {
        const want = pre - this._fragPrefixSeen;
        const take = want < piece.length ? want : piece.length;
        f.copyInto(this._hdrPrefix, this._fragPrefixSeen, piece, 0, take);
        this._fragPrefixSeen += take;
        if (this._fragPrefixSeen === pre && !this._beginHeadersPieces()) {
          return false;
        }
      }
      if (this._fragPrefixSeen === pre) {
        const from = payloadOff > this._fragFrom ? payloadOff : this._fragFrom;
        const to = payloadOff + piece.length < this._fragTo
          ? payloadOff + piece.length : this._fragTo;
        if (to > from) {
          // The first split frame turns a whole-buffer block into its first view.
          this._appendHdrPieces([piece], from - payloadOff, to - payloadOff);
        }
      }
      return true;
    }
    if (type === CONTINUATION) {
      // the whole payload of a CONTINUATION is a header-block fragment
      this._appendHdrPieces([piece], 0, piece.length);
      return true;
    }
    // Control frames are copied into a bounded scratch that grows only with
    // the bytes that actually arrive, then parsed by the same _handle path.
    const need = payloadOff + piece.length;
    let scratch = this._fragCtrl;
    if (scratch === null || scratch.length < need) {
      let cap = scratch === null ? (len < 64 ? len : 64) : scratch.length * 2;
      if (cap < need) {
        cap = need;
      }
      if (cap > len) {
        cap = len;
      }
      const grown = Buffer.allocUnsafe(cap);
      if (scratch !== null) {
        scratch.copy(grown, 0, 0, payloadOff);
      }
      scratch = grown;
      this._fragCtrl = scratch;
    }
    f.copyInto(scratch, payloadOff, piece, 0, piece.length);
    return true;
  }

  // Called when the last payload octet of a straddling frame has arrived. Every
  // DATA slice has already been delivered; END_STREAM follows them all here.
  _finishFragFrame() {
    const type = this._fragType;
    const flags = this._fragFlags;
    const sid = this._fragSid;
    const len = this._fragTarget - HEADER_LEN;
    if (type === DATA) {
      if (this._fragStream !== null && (flags & F_END_STREAM)) {
        this._fragStream._endRead(); this._dropStream(sid, true);
      }
    } else if (type === HEADERS) {
      // A zero-payload frame never reaches _feedFragPayload, but its header
      // still has to be validated and its stream opened -- an empty HEADERS is
      // the stream error node answers with RST_STREAM(PROTOCOL_ERROR), and a
      // padded or priority one is refused by _beginHeadersPieces.
      if (len === 0 && !this._beginHeadersPieces()) {
        return false;
      }
      if (flags & F_END_HEADERS) {
        this._appendHdrPieces([], 0, 0);
        this._finishHeaders();
      }
    } else if (type === CONTINUATION) {
      if (flags & F_END_HEADERS) {
        this._appendHdrPieces([], 0, 0);
        this._finishHeaders();
      }
    } else {
      this._handle(type, flags, sid, this._fragCtrl, 0, len);
    }
    this._fragCtrl = null;
    this._fragStream = null;
    return this._open;
  }

  // The checks and the accounting a DATA frame gets before its payload is handed
  // over. Split out of _onDataFrame because a payload that straddles two reads is
  // delivered in as many pieces as it has reads, and it is still ONE frame: the
  // window and the invalid-frame budget are decided once, for the whole payload,
  // before the first piece reaches the application. Answers the stream to deliver
  // to, or undefined when the payload is not delivered at all.
  _accountData(sid, l, flags) {
    const stream = this._streams.get(sid);
    if (stream === undefined) {
      return undefined;
    }
    // A zero-length DATA without END_STREAM is one of the two frame classes nghttp2
    // counts against maxSessionInvalidFrames (node_http2.cc HandleDataFrame). On the
    // trip the stream and the session both report node's custom error code and the
    // session answers GOAWAY(INTERNAL_ERROR) with no debug data.
    if (l === 0 && (flags & F_END_STREAM) === 0 && this._recordInvalidFrame()) {
      const err = httpErr('ERR_HTTP2_TOO_MANY_INVALID_FRAMES', TOO_MANY_INVALID_FRAMES);
      stream.destroy(err);
      this._fatal(INTERNAL_ERROR, '', 'ERR_HTTP2_TOO_MANY_INVALID_FRAMES',
        TOO_MANY_INVALID_FRAMES);
      return undefined;
    }
    // Book the consumed bytes as credit owed to BOTH windows ahead of the hand-over:
    // a synchronous consumer inside the 'data' event must see the window already
    // shrunken, node's shape. Marking the stream in _debt is what tells the end-of-
    // batch pass which streams to visit.
    if (l > 0) {
      this._connRecvUsed += l;
      stream._recvUsed += l;
      if (!stream._debtMarked) {
        stream._debtMarked = true; this._debt.push(stream);
      }
    }
    return stream;
  }

  // What may arrive at all. RFC 9113 6.5.2 lets the peer send up to OUR advertised
  // SETTINGS_MAX_FRAME_SIZE and nothing more; a longer payload has no bounded home
  // in the session, so it is a connection error of type FRAME_SIZE_ERROR -- the same
  // rule the server applies to us. SETTINGS and PING are exempt because their
  // payloads are not frame-size governed (and SETTINGS is bounded by entry count in
  // _applySettings).
  // Unlike the server, no first-frame-is-SETTINGS rule is enforced here: that is a
  // protocol-strictness change, not a fast path, and it needs its own node comparison.
  _allowFrame(type, len, _flags) {
    if (type !== PING && type !== SETTINGS && len > this.localSettings.maxFrameSize) {
      this._fatal(FRAME_SIZE_ERROR, 'frame larger than our advertised max frame size');
      return false;
    }
    return true;
  }

  _endBatch() {
    this._inBatch = false;
    // One read batch is one accounting period: the frames that crossed their
    // thresholds during it leave together, the rest of the bytes stay owed until
    // the next batch pays them (the server's _endBatch does the same). The release
    // visits only the streams in _debt -- the ones that actually took DATA.
    this._creditRecv();
    this._flush();
  }

  // Return the flow-control credit (RFC 9113 6.9) for every stream that has
  // consumed past half its window, then for the connection's share, each as one
  // coalesced WINDOW_UPDATE. Not every consumed octet is worth a frame: node's
  // nghttp2 releases credit in half-window steps (measured on the server side,
  // session.js _creditConnection, tools/probe-conn-credit.js), and the eager
  // one-frame-per-DATA alternative measured far slower (OPTIMIZATION.md item 32).
  //
  // The two levels answer "what window is the peer running with" differently, so the
  // two steps come from different places.
  //
  // A stream is sized by our advertised initialWindowSize: our SETTINGS precede any
  // request on the wire, so the peer has read that value before it can write to the
  // stream. The stream step is half of the advertised value -- connectionWindowSize
  // grows only the CONNECTION window, never a stream's. At the default that is the same
  // 32767 as before; at 1 MiB it is 524288, so a 256 KiB download needs no stream
  // WINDOW_UPDATE at all (measured on v26.14.0: 0 stream updates per 256 KiB download,
  // matching node's cadence at that window).
  //
  // The connection cannot use our advertised value: a server writes its SETTINGS before
  // it has read ours, and it sizes the connection it starts answering on by whatever it
  // knows at that moment -- the 65535 default if our SETTINGS have not landed yet. The
  // client cannot tell which happened, and bench/micro/probe-win.js measured both shapes
  // on nghttpd: with 262144 advertised the server sent 65535 octets on its connection
  // window and then stopped, because the release for sid 0 was planned against half of
  // 262144 and never came due. The connection step is therefore half of the INITIAL
  // connection window that _effectiveLocalWindowSize is seeded from -- 65535 by default,
  // connectionWindowSize with the option. Right after any release the peer's available
  // connection budget is exactly that initial value (every consumed octet has been
  // granted back), so a step at half of it can never starve the peer. A step derived from
  // the growing _connRecvWin deadlocks: measured with the peer's connection window at 0
  // while the remaining-window figure still read 114687.
  //
  // The connection window's SIZE is tracked separately from the unannounced share
  // (`_connRecvWin` vs `_connRecvUsed`), so the window the peer may fill without
  // hearing from us is their difference: the release is due when EITHER the
  // half-window step says so or that difference drops under the step. The size
  // itself only moves through connectionWindowSize and setLocalWindowSize -- a
  // release restores the availability, it does not grow the window (measured on
  // v26.14.0: state.localWindowSize is the availability, it returns to the window's
  // size after each release and never exceeds it).
  _creditRecv() {
    const streamStep = this.localSettings.initialWindowSize >> 1;
    const step = this._effectiveLocalWindowSize >> 1;
    const debt = this._debt;
    // Compacted in place: a stream whose bytes have not yet crossed the half-window
    // step STAYS in the list (and stays marked), because the credit it owes is only
    // paid by a later pass. Clearing the mark without releasing would drop the debt on
    // the floor and leave the peer waiting for a WINDOW_UPDATE that never comes.
    let k = 0;
    for (let i = 0; i < debt.length; i++) {
      const stream = debt[i];
      if (stream._recvUsed >= streamStep) {
        const inc = stream._recvUsed;
        stream._recvUsed = 0;
        stream._debtMarked = false;
        this._windowUpdate(stream.id, inc);
      } else {
        debt[k++] = stream;
      }
    }
    debt.length = k;
    if (this._connRecvUsed >= step
      || this._connRecvWin - this._connRecvUsed < step) {
      const inc = this._connRecvUsed;
      this._connRecvUsed = 0;
      this._windowUpdate(0, inc);
    }
    // Everything the pass produced leaves as one unit. Two exits, chosen by whether
    // anything of ours is still unflushed: with the queue and the staging buffer empty
    // and a batch in flight, the credit goes straight to the socket -- through _outQ it
    // would wait for _onWritten, a whole poll cycle, and the peer sits out that delay
    // (bench/client measured the 256 kB download spending it on every half-window step).
    // Otherwise the bytes are copied into the staging buffer, behind whatever is already
    // in it, so that a HEADERS produced in this same batch cannot be overtaken by the
    // WINDOW_UPDATE for its own stream.
    //
    // The direct write hands over a COPY, not a view of _wuBuf: that buffer is rewritten
    // by the next pass, and a chunk the socket still owns (a partial write, or a TLS
    // socket that encrypts at flush time) must not read bytes we changed -- the issued-
    // buffer rule of AGENTS.md 5. One allocation per credit batch replaces the old one
    // per update.
    if (this._wuLen !== 0) {
      if (this._writing && this._open && this._started && this._outLen === 0
        && this._socket.writable) {
        // a copy, not a view -- the reason is the comment above -- taken through
        // allocUnsafe rather than Buffer.from(subarray): the pooled allocation is the
        // cheaper way to get a fresh buffer (OPTIMIZATION.md item 18)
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

  // Returns false when the session has been torn down mid-read (so the parse loop
  // stops), true to keep going. _fatal and stream teardown set _open false.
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
          // node's settingsCallback (core.js): the ACK answers the oldest outstanding
          // submit, the callback gets (null, localSettings, duration) and 'localSettings'
          // is emitted on EVERY ack -- including the one for the connection's own first
          // SETTINGS frame, which has no callback. Measured on a live node 26 client
          // against a raw peer: two ACKs produced two 'localSettings' events and one
          // callback, in the order event, callback, event.
          const entry = this._settingsAcks.shift();
          if (entry !== undefined) {
            for (let i = 0; i < entry.values.length; i += 2) {
              this.localSettings[entry.values[i]] = entry.values[i + 1];
            }
            this.localSettings.maxHeaderSize = this.localSettings.maxHeaderListSize;
            if (typeof entry.cb === 'function') {
              // duration is not an elapsed time: node reports its monotonic clock reading
              // in milliseconds. Measured -- a submit 120 ms earlier answered with
              // 524545981.423 where Number(process.hrtime.bigint())/1e6 read
              // 524545981.445, and a second call 200 ms later tracked the clock again
              // rather than the interval. Matching the reading, not inventing a delta.
              entry.cb(null, this.localSettings, Number(process.hrtime.bigint()) / 1e6);
            }
          }
          this.emit('localSettings', this.localSettings);
          return this._open;
        }
        this._applySettings(buf, start, len);
        this.emit('remoteSettings', this.remoteSettings);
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
            // node's measured callback shape is (err, duration, pong): duration is a
            // millisecond number and pong is the echoed 8-octet buffer.
            const duration = Number(process.hrtime.bigint() - entry.at) / 1e6;
            // The pong goes to the application, which may keep it: a PING ACK that
            // arrived in pieces was put in a buffer of its own for the parse -- a
            // fresh one, not a reused one -- so the view does not move under the
            // application (AGENTS.md 5: issued buffers stay valid). Node's copy
            // comes out of the C++ layer as a fresh buffer, so it does not move
            // under the application there.
            // a fresh 8-octet buffer for the callback; allocUnsafe rather than
            // Buffer.from(subarray) for the pooled allocation (OPTIMIZATION.md item 18),
            // and f.copyInto rather than buf.copy because at eight octets the native
            // call's JS validation floor is the whole cost (26.0 ns against 12.1,
            // OPTIMIZATION.md item 56). The length check above is load-bearing for the
            // call -- copy clamps a range past the source, the stores do not.
            const pong = Buffer.allocUnsafe(8);
            f.copyInto(pong, 0, buf, start, start + 8);
            entry.cb(null, duration, pong);
          }
        } else {
          // A PING the peer originated is answered and then handed to the application: node's
          // onPing runs on both halves of a connection and emits ('ping', payload). The payload
          // is a buffer of its own rather than a view of the socket buffer, because the
          // application may keep it (AGENTS.md 5: issued buffers stay valid), and the same
          // octets go into the ACK, which _frame copies into the staging buffer.
          const payload = Buffer.allocUnsafe(8);
          f.copyInto(payload, 0, buf, start, start + 8);
          this._frame(PING, F_ACK, 0, payload, true);
          this.emit('ping', payload);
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
        return this._open; // contents deprecated (RFC 9218)
      case PUSH_PROMISE:
        return this._beginPushPromise(sid, flags, buf, start, len);
      case ALTSVC: {
        // RFC 7807: an informational frame. Malformed content is discarded, never
        // fatal, so the existing "unknown type 10 is ignored" test stays green. The
        // event carries the decoded field value, the origin (a URL origin string, ''
        // for a frame on a specific stream) and the stream id.
        const a = parseAltSvc(buf, start, len);
        if (a !== null) {
          this.emit('altsvc', a.alt, a.origin, sid);
        }
        return this._open;
      }
      case ORIGIN: {
        // RFC 8336: the server asserts an origin is authoritative for this
        // connection. Only meaningful over TLS; malformed content is discarded,
        // never fatal. core.js's onOrigin adds every origin, applies the
        // maxOriginSetSize cap and destroys the session with
        // ERR_HTTP2_TOO_MANY_ORIGINS on overflow, then emits 'origin' once with
        // the whole array of origin strings.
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
        this.emit('origin', os);
        return this._open;
      }
      default:
        return this._open; // RFC 9113 5.5: discard unknown
    }
  }

  _applySettings(buf, start, len) {
    if (len % 6 !== 0) {
      this._fatal(FRAME_SIZE_ERROR, 'SETTINGS payload size'); return;
    }
    if (len / 6 > MAX_SETTINGS_ENTRIES) {
      this._fatal(PROTOCOL_ERROR, 'SETTINGS: too many entries'); return;
    }
    const seen = this.remoteSettings;
    for (let i = 0; i + 6 <= len; i += 6) {
      const id = buf.readUInt16BE(start + i);
      const value = buf.readUInt32BE(start + i + 2);
      // A custom id the session DECLARED via remoteCustomSettings is remembered with its
      // value and reported back through remoteSettings.customSettings -- node's
      // HandleSettingsFrame stores received entries whose id is in the list
      // remoteCustomSettingsToBuffer imported at setupHandle. Id 8 double-reports: the
      // named enableConnectProtocol AND customSettings {"8": value} (measured on a live
      // node client declared [7, 8, 1001]). An undeclared id surfaces nowhere.
      if (id >= 7 && this._remoteCustomIds.has(id)) {
        this._remoteCustomValues.set(id, value);
      }
      const name = SETTINGS_BY_ID[id];
      if (name === undefined) {
        continue;
      }
      // RFC 9113 6.5.2: a server MUST NOT send SETTINGS_ENABLE_PUSH=1 -- only a
      // client may enable push -- and receiving 1 is a PROTOCOL_ERROR (measured on
      // node: GOAWAY(PROTOCOL_ERROR)). A server sending 0 is legal: node reads it
      // as `enablePush: false` and keeps the session up. The value is what decides,
      // not the setting's presence; test/inbound-limits.test.js pins 1, and the
      // upstream too-many-settings port drives a server settings({enablePush:false}).
      if (id === 0x2 && value === 1) {
        this._fatal(PROTOCOL_ERROR, 'SETTINGS_ENABLE_PUSH from server'); return;
      }
      // Extended CONNECT cannot be turned off once the peer advertised it. node's
      // client ends the session with ERR_HTTP2_ERROR "Protocol error" when a server
      // sends SETTINGS_ENABLE_CONNECT_PROTOCOL=0 after having sent 1 (measured,
      // test/upstream/connect-method-extended-cant-turn-off.test.js). The fatal is
      // deferred to an immediate: the SETTINGS frame must finish -- 'remoteSettings'
      // still reports the value it had when the request was submitted -- and a tick
      // would run before the request's promise microtasks and report
      // ERR_HTTP2_INVALID_SESSION instead of node's error. _fatal() supplies the
      // GOAWAY, the session error and the request error with rstCode 2.
      if (id === 0x8 && value === 0 && seen.enableConnectProtocol === true) {
        setImmediate(() => this._fatal(PROTOCOL_ERROR,
          'SETTINGS: server attempted to disable SETTINGS_ENABLE_CONNECT_PROTOCOL'));
      }
      // The two boolean settings land in remoteSettings as booleans, the way node's
      // getSettings turns them (`enablePush: !!slot`, `enableConnectProtocol: !!slot`,
      // internal/http2/util.js): the wire is a uint32, and handing the raw 0/1 to the
      // application diverged from node.
      if (id === 0x2 || id === 0x8) {
        seen[name] = value !== 0;
      } else {
        seen[name] = value;
      }
    }
    // getSettings' mirror: maxHeaderSize always reports maxHeaderListSize, whether or
    // not the frame carried id 6.
    seen.maxHeaderSize = seen.maxHeaderListSize;
    if (this._remoteCustomValues.size !== 0) {
      this.remoteSettings.customSettings = customView(this._remoteCustomValues);
    }
    // A new INITIAL_WINDOW_SIZE shifts every open stream window by the delta (RFC 9113
    // 6.9.2), and may drive it negative -- the same rule the server applies inbound.
    const delta = seen.initialWindowSize - this._prevInitialWin;
    if (delta !== 0) {
      this._prevInitialWin = seen.initialWindowSize;
      for (const s of this._streams.values()) {
        s._sendWin += delta; this._pump(s);
      }
    }
    // The peer's table size bounds the encoder that builds blocks for ITS decoder.
    this._encoder.setPeerTableSize(seen.headerTableSize);
    // A SETTINGS_MAX_CONCURRENT_STREAMS just learned may open a slot for a parked
    // request (or a raised limit frees several at once).
    this._drainQueue();
    // SETTINGS can end our pending-ack wait and unblock queued sends.
    for (const s of this._streams.values()) {
      this._pump(s);
    }
  }

  _beginHeaders(sid, flags, buf, start, len) {
    let p = start;
    let l = len;
    // A payload with no pad length octet has no block at all: the octet the
    // pad length would be read from is not this frame's, so it is not read.
    // The split path reads the same (no octet, no pad), so the two agree.
    if (flags & F_PADDED) {
      // RFC 9113 6.2: "If the length of the padding is the length of the frame
      // payload or greater, the recipient MUST treat this as a connection error
      // of type PROTOCOL_ERROR." A padded payload with no octet at all has no
      // pad length to read, which is the same connection error -- node ends the
      // session with ERR_HTTP2_ERROR for both (measured,
      // tools/probe-client-hdr-pad.js); the server refuses them identically
      // (lib/server/Http2ServerSession.js _headersPrefix).
      if (len < 1) {
        return this._fatal(PROTOCOL_ERROR, 'padded HEADERS frame with an empty payload');
      }
      const pad = buf[p];
      p += 1;
      l -= 1 + pad;
      if (l < 0) {
        return this._fatal(PROTOCOL_ERROR, 'pad larger than the HEADERS payload');
      }
    }
    if (flags & F_PRIORITY) {
      // RFC 9113 6.2: a frame too small to contain mandatory frame data and
      // carrying a field block is a connection error of type FRAME_SIZE_ERROR.
      // The server checks the same 5 octets in _headersPrefix; node v26.14.0
      // answers payload 0/1/3/4 with GOAWAY(6), while exactly 5 leaves an empty
      // block, which is a stream-level error instead.
      if (l < 5) {
        return this._fatal(FRAME_SIZE_ERROR, 'HEADERS priority block must be 5 octets');
      }
      p += 5; l -= 5;
    }
    this._hdrCont = 0;
    if (flags & F_END_HEADERS) {
      this._processHeaders(sid, (flags & F_END_STREAM) !== 0, buf.subarray(p, p + l), flags);
      return;
    }
    this._hdrSid = sid;
    this._hdrEnd = (flags & F_END_STREAM) !== 0;
    this._hdrFlags = flags;
    this._hdrLen = 0;
    this._appendHdr(buf, p, l);
  }

  // A HEADERS frame whose payload straddled two reads. The pad length and the
  // priority block are at its front and are at most six octets, so they were
  // copied into _hdrPrefix as the reads arrived. Parse them here and remember
  // where the fragment starts, so each read can append its own slice of the
  // block to _hdrPieces.
  _beginHeadersPieces() {
    const sid = this._fragSid;
    const flags = this._fragFlags;
    const len = this._fragTarget - HEADER_LEN;
    const pre = len < 6 ? len : 6;
    let p = 0;
    let l = len;
    if (flags & F_PADDED) {
      // The split path enforces the same rule as the whole-buffer one above:
      // no pad-length octet, or padding that claims more than the payload
      // holds, is the connection error of RFC 9113 6.2.
      if (len < 1) {
        return this._fatal(PROTOCOL_ERROR, 'padded HEADERS frame with an empty payload');
      }
      const pad = this._hdrPrefix[0];
      p += 1;
      l -= 1 + pad;
      if (l < 0) {
        return this._fatal(PROTOCOL_ERROR, 'pad larger than the HEADERS payload');
      }
    }
    if (flags & F_PRIORITY) {
      // The split path refuses a short section exactly as _beginHeaders does;
      // without the check the block cursor would start past the last view.
      if (l < 5) {
        return this._fatal(FRAME_SIZE_ERROR, 'HEADERS priority block must be 5 octets');
      }
      p += 5; l -= 5;
    }
    this._hdrCont = 0;
    // The first `pre` octets were copied into the scratch; the part of them
    // past the prefix is already block fragment and must be fed from there.
    const end = p + l;
    const fedTo = end < pre ? end : pre;
    this._hdrSid = sid;
    this._hdrEnd = (flags & F_END_STREAM) !== 0;
    this._hdrFlags = flags;
    this._hdrLen = 0;
    if (fedTo > p) {
      this._appendHdrPieces([this._hdrPrefix], p, fedTo);
    }
    this._fragFrom = pre;
    this._fragTo = end;
    return true;
  }

  _appendHdr(buf, start, len) {
    if (this._hdrPieces !== null) {
      // The block is already kept as the views it arrived in, and this frame's
      // payload is a view of the chunk it came in -- so it joins them.
      this._hdrPieces.push(buf.subarray(start, start + len));
      this._hdrLen += len;
      return;
    }
    // Size the first buffer for the frame in hand: a 16 KiB HEADERS would
    // otherwise allocate the 8 KiB default and immediately discard it for a
    // doubled one. Buffers at or below STAGE_MIN stay with the session;
    // anything above the floor goes back to the pool one turn after the block
    // finishes (_finishHeaders, the release-when-idle rule of item 92) and is
    // taken from there first.
    if (this._hdr === null) {
      let cap = STAGE_MIN;
      while (cap < len) {
        cap *= 2;
      }
      this._hdr = this._takeHdr(cap);
    } else if (this._hdrLen + len > this._hdr.length) {
      let cap = this._hdr.length * 2;
      while (cap < this._hdrLen + len) {
        cap *= 2;
      }
      const bigger = Buffer.allocUnsafe(cap);
      f.copyInto(bigger, 0, this._hdr, 0, this._hdrLen);
      const old = this._hdr;
      this._hdr = bigger;
      // The displaced buffer is clean: the whole path holds no views into
      // _hdr while a block is open (the pieces path never grows it), and its
      // octets were copied out above.
      if (this._pool !== null && this._pool.length < MAX_STAGE_POOL) {
        this._pool.push(old);
      }
    }
    f.copyInto(this._hdr, this._hdrLen, buf, start, start + len);
    this._hdrLen += len;
  }

  // The pool serves the input side too; see the server session's _takeHdr
  // for the largest-fit policy and the ownership argument.
  _takeHdr(cap) {
    const pool = this._pool;
    if (pool !== null) {
      let best = -1;
      for (let i = pool.length - 1; i >= 0; i--) {
        const b = pool[i];
        if (b.length >= cap && (best === -1 || b.length > pool[best].length)) {
          best = i;
        }
      }
      if (best !== -1) {
        return pool.splice(best, 1)[0];
      }
    }
    return Buffer.allocUnsafe(cap);
  }

  // The block is kept as the views it arrived in as soon as one frame of it
  // straddled a read. A block whose frames all arrived whole is kept in one
  // buffer, and the first split frame turns that buffer into the first view of
  // the list: the buffer is not written to again while the block is open, and
  // the block is decoded before the next one starts.
  _appendHdrPieces(pieces, from, to) {
    if (this._hdrPieces === null) {
      this._hdrPieces = this._hdrLen === 0 ? [] : [this._hdr.subarray(0, this._hdrLen)];
    }
    const parts = pieceSlice(pieces, from, to);
    if (this._ephemeralBuffers !== null) {
      // A split block outlives the read that produced its pieces: the next read
      // on this session overwrites the slab. Copy into owned buffers before the
      // block is decoded. allocUnsafeSlow, not allocUnsafe -- a pooled backing
      // store could be recycled while the header object still points into it.
      for (let i = 0; i < parts.length; i++) {
        const part = parts[i];
        const owned = Buffer.allocUnsafeSlow(part.length);
        part.copy(owned);
        this._hdrPieces.push(owned);
      }
    } else {
      for (let i = 0; i < parts.length; i++) {
        this._hdrPieces.push(parts[i]);
      }
    }
    this._hdrLen += to - from;
  }

  _finishHeaders() {
    const sid = this._hdrSid, end = this._hdrEnd, flags = this._hdrFlags;
    const push = this._hdrPush;
    this._hdrPush = 0;
    // Release-when-idle (the rule of item 92), mirrored from the server: an
    // assembly buffer above the STAGE_MIN floor goes back to the pool one
    // setImmediate after the block finishes, unless the next block is already
    // open at that moment. Every finish re-arms, so the release lands on the
    // first idle turn; the callback allocates nothing, so firing on a
    // destroyed session is harmless. Nothing pins the backing store across
    // the turn: the shape cache stores copies of the block octets, never
    // views into _hdr, and a decode is synchronous.
    if (this._hdr !== null && this._hdr.length > STAGE_MIN && !this._hdrShrinkQueued) {
      this._hdrShrinkQueued = true;
      setImmediate(() => {
        this._hdrShrinkQueued = false;
        if (this._hdrSid === -1 && this._hdrPieces === null && this._hdr !== null) {
          if (this._pool !== null && this._pool.length < MAX_STAGE_POOL) {
            this._pool.push(this._hdr);
          }
          this._hdr = null;
        }
      });
    }
    if (this._hdrPieces !== null) {
      const pieces = this._hdrPieces;
      const len = this._hdrLen;
      this._hdrSid = -1;
      this._hdrLen = 0;
      this._hdrPieces = null;
      if (push !== 0) {
        this._processPushPromise(sid, push, pieceConcat(pieces, 0, len));
      } else {
        this._processBlockPieces(sid, end, pieces, 0, len, flags);
      }
      return;
    }
    const block = this._hdr.subarray(0, this._hdrLen);
    this._hdrSid = -1;
    this._hdrLen = 0;
    if (push !== 0) {
      this._processPushPromise(sid, push, block);
    } else {
      this._processHeaders(sid, end, block, flags);
    }
  }

  // ---- PUSH_PROMISE (RFC 9113 6.6) --------------------------------------------
  // A server promising a resource on a client-owned (odd) stream. The payload is
  // a 4-octet promised even stream id followed by an HPACK request-header block.
  // The block obeys the same CONTINUATION rules as HEADERS, so the assembly
  // machinery (_hdrSid/_hdrLen/_appendHdr/_finishHeaders) is reused with _hdrPush
  // holding the promised id to route the finish to _processPushPromise.
  _beginPushPromise(sid, flags, buf, start, len) {
    // RFC 9113 6.6: PUSH_PROMISE MUST be sent on a client-initiated (odd) stream
    // that is open or half-closed(remote). Stream 0 or an even id is a connection
    // error. Measured on node v26.12.1: GOAWAY(PROTOCOL_ERROR).
    if (sid === 0 || (sid & 1) === 0) {
      return this._fatal(PROTOCOL_ERROR, 'PUSH_PROMISE on a non-client stream');
    }
    // RFC 9113 6.6: a client that has set SETTINGS_ENABLE_PUSH to 0 MUST treat
    // receipt as a connection error of type PROTOCOL_ERROR (measured on node).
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

  // Decode the promise block and create the pushed stream. The HPACK block MUST
  // be decoded even if the application will refuse the push, because the dynamic
  // table state advances for every block on the connection.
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
    // maxReservedRemoteStreams: a pushed stream stays reserved until its
    // response HEADERS arrive (measured: the count releases on the HEADERS,
    // not on 'end'). Over the cap the promise is refused with RST_STREAM(CANCEL)
    // and no stream is created -- the late HEADERS/DATA for the id are then the
    // silent discards below (_maxPushSid covers them). node's nghttp2 does the
    // same refusal; the block was decoded above either way, HPACK state advances.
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
    // Create the pushed stream. Its writable half is pre-ended: the client never
    // sends a request body for a push (node: writableEnded=true, writableFinished=true
    // at the 'stream' event, measured v26.12.1).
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
    // End the writable without putting anything on the wire: _pump sees
    // _endSent=true and does nothing; _writableDone fires the Duplex final callback.
    stream.end();
    stream._writableDone();
    // The Duplex defers writableFinished to nextTick, but the application must see
    // it true at the 'stream' event (node: measured v26.12.1). Settle it now.
    stream._writableState.finished = true;
    // node emits session 'stream' with (pushedStream, requestHeaders, flags=4).
    // flags 4 = NGHTTP2_FLAG_END_HEADERS, the only flag PUSH_PROMISE carries that
    // the JS layer surfaces (measured v26.12.1). Synchronous so the application's
    // 'push' subscription is in place before the response HEADERS arrive in the
    // same read batch. The promise headers object exists only for that argument,
    // so with no listener the build above skips -- unobservable either way.
    this.emit('stream', stream, pushHeaders, 4);
  }

  // The shape cache: the server's design, ported. A block whose bytes have been
  // seen before under the same dynamic-table state is decoded from a cached field
  // list rather than through the HPACK decoder again. The cache is dropped if the
  // decoder's epoch moves (a table-size change from the peer invalidates every
  // stored index), and gives up when the miss ratio proves the workload does not
  // repeat (same heuristic as session.js _processHeaders).
  _shapeSlot(block) {
    if (this._shapeEpoch !== this._decoder.epoch) {
      this._shapes.clear();
      this._shapeEpoch = this._decoder.epoch;
    }
    return hashBlock(block) >>> 0;
  }

  // The same bucket for a block that arrived in pieces: the hash is over the
  // same octets, so a block that arrives whole and one that arrives split are
  // the same cache entry.
  _shapeSlotPieces(pieces, from, to) {
    if (this._shapeEpoch !== this._decoder.epoch) {
      this._shapes.clear();
      this._shapeEpoch = this._decoder.epoch;
    }
    return hashPieces(pieces, from, to) >>> 0;
  }

  // A header block that arrived whole and one that arrived in pieces are the
  // same block: the octets are the same, so the hash, the cache entry and the
  // fields are the same. `block` is null for the split one, and the range
  // [from, to) of `pieces` is where the block sits in the views.
  _processHeaders(sid, end, block, flags) {
    this._processBlock(sid, end, block, null, 0, 0, flags);
  }

  _processBlockPieces(sid, end, pieces, from, to, flags) {
    this._processBlock(sid, end, null, pieces, from, to, flags);
  }

  _processBlock(sid, end, block, pieces, from, to, flags) {
    const stream = this._streams.get(sid);
    const flat = FLAT;
    // The cache is disabled (null) when stream === undefined (we must decode for
    // HPACK state but there is nothing to cache it for) and when the application
    // opted out via shapeCache: false.
    const shapes = stream === undefined ? null : this._shapes;
    const slot = shapes === null ? 0
      : (block !== null ? this._shapeSlot(block) : this._shapeSlotPieces(pieces, from, to));
    const hit = shapes === null ? undefined : shapes.get(slot);
    // where this response's field list comes from: the scratch's backing array
    // on a decode, a cached copy on a shape hit -- both read by index, so the
    // valid length travels next to the list (same as the server session).
    // blockFlags is the never-indexed marker of the same lines: the decoder's
    // list on a decode, the cached snapshot on a hit, null when there was none
    // -- neverNames() reads it where _toObject hangs the `sensitiveHeaders`
    // symbol node puts on every inbound header object.
    let fields;
    let fcount;
    let blockFlags;
    try {
      if (hit !== undefined && (block !== null
        ? hit.block.equals(block)
        : pieceEquals(hit.block, pieces, from, to))) {
        this._shapeHits++;
        // The cached flat array is shared by every response of this shape. The
        // stream hands it out as the third 'response' argument (rawHeaders), which
        // the application may mutate, so each response gets its own copy. On a
        // decode the field list is already a per-response slice and needs none.
        fields = hit.flat.slice();
        fcount = fields.length;
        blockFlags = hit.flags;
      } else {
        if (block !== null) {
          this._decoder.decode(block, 0, block.length, flat);
        } else {
          this._decoder.decodePieces(pieces, from, to, flat);
        }
        fields = flat.items;
        fcount = flat.count;
        blockFlags = this._decoder.neverCount > 0 ? this._decoder.neverFlags : null;
        // The field list the stream holds must outlive this decode: the
        // scratch's backing array is cleared in place by the next one. The copy
        // that caches the shape is a separate snapshot -- handing the same array
        // to the stream would let a 'response'/'push' listener mutate the cache
        // entry and poison every later response of that shape. Without a cache
        // entry the copy is the stream's own.
        let copy = null;
        if (shapes !== null) {
          if (++this._shapeMisses > 64 && this._shapeHits * 4 < this._shapeMisses) {
            this._shapes = null;
          } else {
            if (shapes.size >= MAX_SHAPES) {
              shapes.clear();
            }
            copy = fields.slice(0, fcount);
            shapes.set(slot, {
              block: block !== null ? Buffer.from(block) : pieceConcat(pieces, from, to),
              flat: copy,
              // a snapshot copy, not the decoder's live array: the next decode
              // clears the array in place, and this entry must survive it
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
    // nghttp2's receive filter runs before the application sees the block:
    // control-bearing values always drop the field, edge SP/HTAB only while
    // strict validation is on. Fields are compacted in place; the flags array
    // is copied only when a drop makes that necessary.
    const filtered = filterFieldValues(fields, fcount, blockFlags, this._strictWhitespace);
    fcount = filtered.count;
    blockFlags = filtered.flags;
    if (stream === undefined) {
      // HPACK is in sync (the block decoded above). nghttp2 owns the verdict for
      // a block naming no live stream (session_process_headers_frame falls
      // through to nghttp2_session_on_request_headers_received,
      // nghttp2_session.c): for a client an idle stream -- any id the client has
      // not sent, odd or even -- is a connection error (NGHTTP2_ERR_PROTO, hence
      // GOAWAY(PROTOCOL_ERROR) on the wire and ERR_HTTP2_ERROR on the stream and
      // the session), while a closed stream at or below last_sent_stream_id is
      // silently ignored (NGHTTP2_ERR_IGN_HEADER_BLOCK). Both measured on node
      // v26.12.1 (tools/probe-client-unopened-headers.js). The client allocates
      // odd ids sequentially, so the odd ids below _nextSid are exactly the
      // opened-and-closed ones.
      if ((sid & 1) === 1 && sid < this._nextSid) {
        return;
      }
      // A pushed stream the application destroyed: late frames are silently
      // ignored, the session lives (measured on node v26.12.1).
      if ((sid & 1) === 0 && sid <= this._maxPushSid) {
        return;
      }
      return this._fatal(PROTOCOL_ERROR, 'response HEADERS on an unopened stream id');
    }
    // nghttp2 silently drops a block for a stream both of whose wire halves are
    // done (client-fatal.test.js: a second HEADERS/ES on a completed id). The id
    // stays in _streams until the Duplex closes, so the old "no stream" branch no
    // longer catches this shape; without this guard it would read as trailers.
    if (stream._rEof && stream._endSent) {
      return;
    }
    if (this._refuseHeaders(sid, stream, fields, fcount)) {
      return;
    }
    const sensitive = neverNames(fields, fcount, blockFlags);
    // The response object is not built here: the stream builds it at the first
    // read (lib/client/Http2ClientStream.js _onHeaders), so a client that only consumes
    // the body pays no per-response object at all -- the paired marginal is in
    // OPTIMIZATION.md item 48. This block still needs :status, read off the
    // same field list _refuseHeaders has just vouched for: exactly one on a
    // response, none on a trailer.
    let status;
    for (let i = 0; i < fcount; i += 2) {
      if (fields[i] === ':status') {
        status = fields[i + 1] | 0;
        break;
      }
    }
    // RFC 8336 3.2 + core.js emitStreamEvent: a 421 (Misdirected Request) answer
    // deletes the origin the request carried from originSet, and it does so here --
    // before 'response' is scheduled, so a handler that reads `session.originSet`
    // from inside 'response' already sees the entry gone. The helper is called for
    // its lazy-seed side effect exactly as node's `session[kState].originSet =
    // initOriginSet(session)` assignment does: on the first 421 of a session the set
    // is created from the socket before the delete, and over h2c both stacks leave
    // the set unobservable (the getter is encrypted-gated).
    if (status === 421) {
      this._initOriginSet().delete(stream._origin);
    }
    stream._onHeaders(status, fields, fcount, sensitive, end, flags);
    if (end) {
      this._dropStream(sid, true);
    }
  }

  // The response pseudo-header rules node enforces in nghttp2's C layer
  // (nghttp2_http.c nghttp2_http_on_response_headers); node's JS carries no
  // such check, so the verdicts are measured (tools/probe-client-status.js):
  // a response block without exactly one :status, or carrying a request-only
  // pseudo-header, and a trailer block with any pseudo-header at all (RFC 9113
  // 8.1) are all the same per-stream verdict -- ERR_HTTP2_STREAM_ERROR on the
  // stream, RST_STREAM(PROTOCOL_ERROR) on the wire, the session stays up.
  // Both shapes used to reach the application unvalidated. Returns true when
  // the block was refused, so the caller does not build or hand over the
  // header object.
  _refuseHeaders(sid, stream, fields, count) {
    // maxHeaderListPairs counts every field in this block, :status among them.
    // Each block is checked on its own -- a 1xx block and the later response do
    // not accumulate -- and a refusal is per stream: RST_STREAM(ENHANCE_YOUR_CALM),
    // ERR_HTTP2_STREAM_ERROR on the stream, session still up (measured v26.12.1).
    if (count / 2 > this._maxHeaderListPairs) {
      this.rstStream(sid, ENHANCE_YOUR_CALM);
      stream._onRst(ENHANCE_YOUR_CALM);
      return true;
    }
    let status = 0;
    let bad = null;
    for (let i = 0; i < count; i += 2) {
      const name = fields[i];
      if (name.charCodeAt(0) !== 58) {
        continue;
      }
      // The first block is the response and must carry exactly one :status;
      // every block after it is trailers, where any pseudo-header at all is
      // malformed (RFC 9113 8.1).
      if (!stream.responseEmitted && name === ':status') {
        status++;
      } else {
        bad = name;
        break;
      }
    }
    if (stream.responseEmitted) {
      // Trailers: legal whenever no pseudo-header appears at all -- in
      // particular they carry no :status (the node:http2 server's own
      // addTrailers blocks are the differential case,
      // test/client/client-stream.test.js).
      if (bad === null) {
        return false;
      }
    } else if (bad === null && status === 1) {
      // The response: exactly one :status and no other pseudo-header.
      return false;
    }
    // The per-stream verdict: RST_STREAM on the wire, ERR_HTTP2_STREAM_ERROR
    // on the stream, no 'response'/'trailers' event, the connection lives on.
    this.rstStream(sid, PROTOCOL_ERROR);
    stream._onRst(PROTOCOL_ERROR);
    return true;
  }

  // node's toHeaderObject semantics for a response (or a trailer block or a
  // push promise): null prototype, :status coerced to a number, set-cookie
  // always an array, repeats joined -- and the never-indexed names under the
  // `sensitiveHeaders` symbol, assigned first so the shape tree of these
  // objects shares one symbol transition (the server side explains why in
  // session.js _toObject).
  _toObject(fields, count, sensitive) {
    const o = nullProto();
    o[KSensitiveHeaders] = sensitive;
    for (let i = 0; i < count; i += 2) {
      const name = fields[i];
      let value = fields[i + 1];
      if (name === ':status') {
        value = value | 0;
      }
      const have = o[name];
      if (have === undefined) {
        o[name] = name === 'set-cookie' ? [value] : value;
      } else if (name === 'cookie') {
        o[name] = `${have}; ${value}`;
      } else if (name === 'set-cookie') {
        have.push(value);
      } else if (SINGLE_VALUE_FIELDS.has(name)) {
        // node keeps the first copy and ignores the rest (toHeaderObject,
        // SINGLE_VALUE_FIELDS in lib/server/Http2ServerSession.js) -- the response path must read a
        // repeated field the same way the server side does.
      } else {
        o[name] = `${have}, ${value}`;
      }
    }
    return o;
  }

  _onDataFrame(sid, flags, buf, start, len) {
    let p = start;
    let l = len;
    if (flags & F_PADDED) {
      // RFC 9113 6.1: the payload is the pad length, the data, and the padding.
      // A padded frame with no payload has no pad length to read, and node
      // answers that with GOAWAY(PROTOCOL_ERROR) (measured, tools/probe-pad-bad.js).
      if (len === 0) {
        this._fatal(PROTOCOL_ERROR, 'padded DATA frame with an empty payload'); return;
      }
      const pad = buf[p];
      p += 1;
      l -= 1 + pad;
      if (l < 0) {
        this._fatal(PROTOCOL_ERROR, 'pad larger than the DATA payload'); return;
      }
    }
    const stream = this._accountData(sid, l, flags);
    if (stream === undefined) {
      return;
    }
    // Handed over as a view, the way the server hands DATA to its application: it is
    // a slice of the chunk node gave us, which node never rewrites after delivery.
    // A padded frame's payload is a view too -- the pad length and the padding are
    // taken off the views before this point (frames.js trimPadding). The old
    // copy-out existed only because the client used to accumulate every read into a
    // shared buffer it reused -- that buffer is gone.
    stream._onData(buf.subarray(p, p + l));
    if (flags & F_END_STREAM) {
      stream._endRead(); this._dropStream(sid, true);
    }
  }

  _onWindowUpdate(sid, inc) {
    if (inc === 0) {
      this._fatal(PROTOCOL_ERROR, 'WINDOW_UPDATE increment of 0'); return;
    }
    // RFC 9113 6.9.1: a WINDOW_UPDATE that would push a send window past 2^31-1 is a
    // connection error, not a stream error -- nghttp2 ends the whole session for both
    // the per-stream and the per-connection window (measured on a live node v26.12.1
    // client: GOAWAY(FLOW_CONTROL_ERROR) outbound, ERR_HTTP2_ERROR on the stream and
    // the session, the stream closed with rstCode NGHTTP2_INTERNAL_ERROR). Without the
    // cap the client's window simply absorbs every increment, an unbounded number a
    // peer controls.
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
    this._pump(stream);
  }

  _onRst(sid, code) {
    const stream = this._streams.get(sid);
    // node's onStreamClose guard (core.js:609): a stream already destroyed -- including
    // one whose END_STREAM and finished writable just auto-destroyed it on a tick that
    // has not reached its 'close' yet -- is gone at the C layer; its reset is ignored.
    // So is one whose two wire halves are both done: nghttp2 has closed that stream and
    // hands no further close callback to JS, which is why the reset after a completed
    // request keeps rstCode 0 (test/client/client-rst.test.js).
    if (stream === undefined || stream._destroyFlag ||
        (stream._rEof && stream._endSent)) {
      return;
    }
    stream._flushWireEnd();
    this._dropStream(sid);
    stream._onRst(code);
  }

  // Outbound reset: a stream the application abandons mid-flight (destroy/close)
  // owes the peer an RST_STREAM so its resources are freed. No-ops once the stream
  // is gone -- including the inbound-RST path, where _onRst has already dropped it,
  // so we never answer a reset with a reset of our own.
  rstStream(sid, code) {
    const stream = this._streams.get(sid);
    // A stream whose two wire halves are done is closed in nghttp2 even while its
    // Duplex is finishing: an application destroy then finds no handle to submit a
    // reset through (client-destroy-code.test.js, the closed-stream cases).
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
      // allocUnsafe + copy rather than Buffer.from(subarray) for the pooled
      // allocation (OPTIMIZATION.md item 18)
      debug = Buffer.allocUnsafe(len - 8);
      f.copyInto(debug, 0, buf, start + 8, start + len);
    }
    this._goawayCode = code;
    this._goawayLastStreamID = lastStreamID;
    // node hands the third goaway argument as undefined when the peer sent no debug
    // data (not an empty buffer), so the measured event shape matches only if we do.
    this.emit('goaway', code, lastStreamID, debug === null || debug.length === 0
      ? undefined : debug);
    // onGoawayData (core.js:770-782) branches on the code, and the branch is the whole
    // teardown rule. NO_ERROR begins the graceful shutdown regardless of the live
    // streams -- "No new streams permitted, but existing streams may close naturally on
    // their own"; closing only when the stream map was already empty left the session
    // open forever when the last stream ended after the GOAWAY arrived (measured on
    // live node: it closes, h2lean hung). A non-zero code destroys at once, carrying
    // ERR_HTTP2_SESSION_ERROR(code) but NO_ERROR on the wire -- node's comment gives the
    // reason: "there was no error condition on this side of the session that caused the
    // shutdown". Measured on a live node client for codes 1, 2, 7 and 8 and lastStreamID
    // 0, 1, 3 and 5: the session and every open stream error and close in that order,
    // destroyed true and closed false, GOAWAY(0,0) alone on the wire with no RST_STREAM.
    // Pinned by test/client/client-goaway-inbound.test.js.
    //
    // nghttp2 refuses the streams the GOAWAY retires itself: every locally-initiated
    // stream above lastStreamID closes with NGHTTP2_REFUSED_STREAM, each with
    // ERR_HTTP2_STREAM_ERROR naming it, close rstCode 7, destroyed true and aborted false
    // because the request had ended its writable, then the session 'close' with no session
    // 'error'. The order was measured on a live client with two unanswered requests and
    // lastStreamID 0, 5/5 byte-identical rounds per binary: node 26.12.1 and 26.13.1
    // refused NEWEST id first (req on id 3 before the one on id 1, the old pin), while
    // 24.24.0, 26.14.0 and 26.15.0 refuse ASCENDING -- the same order as the non-zero
    // destroy. 26.15.0 is the reference (AGENTS.md 1), so h2lean walks the map forward.
    // lastStreamID above the open ids refuses nothing and matches h2lean's old behaviour,
    // which stays pinned. Without the refusal the streams lived on at rstCode 0 and the
    // graceful close waited for work the peer has already disowned.
    if (code === NO_ERROR) {
      if (lastStreamID < this._nextSid - 2) {
        const refused = [];
        for (const [sid, stream] of this._streams) {
          if ((sid & 1) !== 0 && sid > lastStreamID) {
            refused.push([sid, stream]);
          }
        }
        // The streams the GOAWAY refuses are dead to the peer, so nothing staged
        // or queued for them may reach the wire any more: the mixed batch they
        // sit in is carved up (their frames out, the live streams' frames in
        // place) before the next flush takes it out, instead of letting uncork()
        // fly the whole batch and paying for bytes the peer has disowned.
        if (refused.length !== 0) {
          const dead = new Set();
          for (let i = 0; i < refused.length; i++) {
            dead.add(refused[i][0]);
          }
          this._purgeQueued(dead);
        }
        // Client-initiated ids are opened ascending, so the map's insertion order is
        // ascending and walking the list forward is node's refusal on 26.15.0.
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

  // Credit release. Every update due from one read batch is serialised into the
  // session's own `_wuBuf` and leaves there as ONE write at the end of the pass (see
  // _creditRecv); this method only appends. Two properties make it safe.
  //
  // The buffer is owned by this session and never handed to the application, so it may
  // be kept and rewritten the way the per-frame allocation used to be: one 13-octet
  // memcpy replaces one Buffer.allocUnsafe plus one copy per update, and an eight-step
  // download closes with one small write instead of eight.
  //
  // Callers must be inside a credit pass: the bytes only reach the socket when
  // _creditRecv() empties _wuBuf at the end of the sweep.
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
  // node cancels the pings whose pong can no longer arrive with ERR_HTTP2_PING_CANCEL, off the
  // synchronous teardown: measured unfired both inside destroy() and on process.nextTick, fired
  // by setImmediate. Without it an application's ping callback simply never runs when the
  // connection dies with a ping outstanding, and the entry stays in the map.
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

  // The validation is the server's checkPing, shared so the two halves of this library answer
  // the same call the same way -- which is also how node does it, since ping() lives on
  // Http2Session and both classes inherit it.
  ping(payload, cb) {
    if (this.destroyed) {
      throw httpErr('ERR_HTTP2_INVALID_SESSION', 'The session has been destroyed');
    }
    [payload, cb] = checkPing(payload, cb);
    // A falsy payload sends eight zero octets: node skips the checks there and lets nghttp2
    // choose them, and nothing depends on the choice, since the pong is matched by position in
    // the queue rather than by value.
    const body = payload ? Buffer.allocUnsafe(8) : Buffer.alloc(8);
    if (payload) {
      // The length is exactly 8, checked by checkPing. A caller's Buffer is indexed straight;
      // any other view is re-based onto one first, because a DataView has no numeric indexing
      // and reading through a TypedArray's backing store would copy the wrong octets.
      const src = Buffer.isBuffer(payload)
        ? payload
        : Buffer.from(payload.buffer, payload.byteOffset, 8);
      f.copyInto(body, 0, src, 0, 8);
    }
    // maxOutstandingPings: a full queue refuses the submit. node invokes the callback
    // SYNCHRONOUSLY with ERR_HTTP2_PING_CANCEL before ping() returns false, and the
    // callback is never registered in the queue (measured on v26.12.1, both halves).
    if (this._pingQ.length >= this._maxPingQ) {
      cb(pingCancelled());
      return false;
    }
    this._pingQ.push({ cb, at: process.hrtime.bigint() });
    this._frame(PING, 0, 0, body, true);
    // node hands back what nghttp2's submit returned (measured: a live node session answers
    // true), not the octets it put on the wire.
    return true;
  }

  // node's settings() takes a settings OBJECT, not a SETTINGS payload (core.js
  // settings() -> submitSettings()). Only the entries the caller named go on the wire,
  // in ascending setting-id order rather than the object's key order: measured on a live
  // node 26 client against a raw peer, {headerTableSize, maxConcurrentStreams, enablePush}
  // arrived as headerTableSize=8192, enablePush=0, maxConcurrentStreams=7. The server
  // side's settings() (lib/server/Http2ServerSession.js) submits only the current call's entries too --
  // node's shape, measured on a live node server (two calls produced 5=32768 then 3=5).
  settings(settings, cb) {
    if (this.destroyed) {
      throw httpErr('ERR_HTTP2_INVALID_SESSION', 'The session has been destroyed');
    }
    checkSettings(settings);
    // node validates the callback only when it is truthy, so settings({}, null) is legal.
    if (cb && typeof cb !== 'function') {
      throw extError('ERR_INVALID_ARG_TYPE',
        `The "callback" argument must be of type function. Received ${received(cb)}`);
    }
    // node copies the object at the call (submitSettings.bind(this, { ...settings }),
    // core.js settings()), so a caller mutation between the call and a deferred submit
    // changes nothing for the named values; the customSettings bag is read at pack time
    // through the same reference either way.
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
      // The custom view accumulates at SUBMIT, not at the ACK: measured on a live node
      // client, 'connect' already reports the submitted customs while the named values
      // still read nghttp2's defaults.
      this._addCustomEntries(built.rest);
      // The values are applied when THIS submit's ACK arrives, not now: measured on a
      // live node 26 client for all seven settings, the first 'localSettings' event (the
      // ACK for the connection's own initial frame) still reports the old value and the
      // second reports the new one -- headerTableSize 8192 arrived as [4096, 8192],
      // maxHeaderListSize 1234 as [4294967295, 1234]. A setting takes effect when it is
      // acknowledged, so the queue entry carries what it will change; a fold lands
      // converted the way getSettings reports it (buildSubmission's ackValues).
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
      // node's goaway() defaults lastStreamID to 0 and the C layer substitutes
      // nghttp2_session_get_last_proc_stream_id (src/node_http2.cc Http2Session::Goaway:
      // `if (lastStreamID <= 0) lastStreamID = ...get_last_proc_stream_id`). For a
      // CLIENT the processed streams are the server-initiated pushes (even ids), so
      // that number is the highest promised id seen -- _maxPushSid, 0 with no pushes.
      // Deriving it from _nextSid (the next odd request id) named a client-initiated
      // stream the server itself opened, which nghttp2 reads as PROTOCOL_ERROR: a
      // graceful close() echo after the peer's GOAWAY then killed the peer's open
      // stream (measured on live node: its client sends last=0,
      // h2lean sent last=1 and the node server answered ERR_HTTP2_ERROR).
      // The C++ substitution also applies to an explicitly non-positive id
      // (node_http2.cc Http2Session::Goaway), so -1 is not sent as 0xffffffff.
      lastStreamID = this._maxPushSid;
    }
    // node accepts Buffer and any TypedArray/DataView as opaqueData; keep the
    // older string form accepted here too (see the server's sendGoaway).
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
    // No closed marking here: node's goaway() (core.js:1602-1618) validates and submits
    // and never touches SESSION_FLAGS_CLOSED. Measured on a live node client: after a
    // bare goaway() closed is false and the next request() still reaches the wire, where
    // h2lean marked it closed and refused the request with ERR_HTTP2_GOAWAY_SESSION.
  }

  _initOriginSet() {
    // The client half of core.js's shared base: same lazy helper, same seed rule.
    // Reads `this.socket` (the proxySocket getter, the raw socket underneath) for
    // servername/remoteAddress/remotePort/remoteFamily.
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

  get originSet() {
    // core.js's getter returns ArrayFrom(initOriginSet()) only for an encrypted,
    // live session; an h2c client gets undefined.
    if (!this.encrypted || this.destroyed) {
      return undefined;
    }
    return [...this._initOriginSet()];
  }

  close(code, cb) {
    if (typeof code === 'function') {
      cb = code; code = undefined;
    }
    // close() owns the closed flag, goaway() does not (core.js:1653-1657), and a second
    // close() is a no-op there -- the guard is what keeps the goodbye from going twice.
    if (this.closed || this.destroyed) {
      return;
    }
    this.closed = true;
    this._closeRequested = true;
    this.goaway(code === undefined ? NO_ERROR : code);
    this._maybeClose();
    if (typeof cb === 'function') {
      // node's close() always subscribes with once('close', cb) (core.js:1652):
      // the callback follows the session's 'close' event, even when no stream
      // was ever opened (test/upstream/client-shutdown-before-connect.test.js).
      this.once('close', cb);
    }
  }

  // node's routing for an async listener's rejection when EventEmitter
  // captureRejections is on (internal/http2/core.js:1668, the shared
  // Http2Session base): a 'stream' listener's rejection destroys that stream
  // -- for a push, the pushed stream the listener was handed -- every other
  // event's destroys the session.
  [EventEmitter.captureRejectionSymbol](err, event, ...args) {
    if (event === 'stream') {
      const stream = args[0];
      // node's streams run with autoDestroy:false (measured on live node:
      // _readableState.autoDestroy false on a pushed stream), so the rejection's
      // destroy(err) always reaches a live Duplex and emits 'error'. h2lean's
      // Http2ClientStream auto-destroys when both halves complete, and streams.destroy()
      // silently drops an error handed to an already-destroyed stream -- a rejection
      // that lands after a small push body has been fully read would then close the
      // stream with no 'error' at all (the upstream capture-rejection block-4 shape,
      // measured on live node: it routes 'kaboom', h2lean went silent). A destroy(err)
      // that lands while the completion-driven autoDestroy is still queued loses the
      // error the same way, so the emission is caught by a flag: a stream that does
      // not report the error synchronously is finished by a direct 'error' emit --
      // reproducing node's observable behaviour for that race, while a still-live
      // stream keeps the normal destroy(err) path and its RST.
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
    // (core.js:1622-1637): a number IS the code and builds ERR_HTTP2_SESSION_ERROR for
    // any non-zero value, and an error with no code implies INTERNAL_ERROR. Measured on
    // a live node client: destroy(8) reports 'Session closed with error code 8' on the
    // session and on the open stream, whose rstCode is 8; destroy(new Error('boom'), 1)
    // keeps the caller's error and gives the stream rstCode 1. The code is recorded for
    // the streams' _destroy derivation, which reads it as sessionCode.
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
    // The goodbye is staged before the teardown, while goaway() still accepts a call.
    // node's closeSession terminates the nghttp2 session with this code
    // (core.js:1265 handle.destroy(code, socket.destroyed)), which puts
    // GOAWAY(lastStreamID, code) on the wire ahead of the socket going: measured on a
    // live node client for destroy(), destroy(err), destroy(8) and destroy(err, 1) --
    // codes 0, 2, 8 and 1, last=0 with no pushes -- and again after a graceful close()
    // had already sent one, so the goodbye is not conditional on the session being open.
    // Nothing goes out before the handshake (_started): a destroy while connecting was
    // measured to leave the peer with a bare socket close.
    //
    // The open streams are reset all but the last of them. Measured for one, two, three
    // and four open streams: N-1 RST_STREAM frames in ascending id order, then the
    // GOAWAY; one open stream produces no reset at all, and a stream the application had
    // already destroyed is not counted. Why the last one is exempt is in the C++ layer
    // (node_http2.cc / nghttp2), which was not read -- the rule here is the wire
    // measurement, not a derivation from it.
    if (this._started) {
      // A non-zero inbound GOAWAY has already closed the streams inside nghttp2, so the
      // stream.destroy closeSession runs finds no handle and submits no reset
      // (core.js:2526, `hasHandle ? kForceRstStream : kNoRstStream`). Measured: zero
      // RST_STREAM for one, two and three open streams and any lastStreamID. The nghttp2
      // half was not read; an inbound NO_ERROR GOAWAY leaves the processed streams'
      // handles alive, and a destroy(err) after one does reset them (RST(1,2) measured).
      if (this._goawayCode === null || this._goawayCode === NO_ERROR) {
        // The reset code is the stream's own derivation, not the goodbye's.
        // Http2Stream._destroy (core.js:2504-2521) reads sessionCode =
        // goawayCode || destroyCode and only falls back to the error when that is zero:
        // AbortError to CANCEL, anything else to INTERNAL_ERROR. Measured on a live node
        // client: destroy(new Error('boom'), 0) puts RST_STREAM(2) on the wire beside
        // GOAWAY(0), so an explicit zero code does not zero the resets.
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
      // A fatal inbound frame already sent its own terminal GOAWAY in _fatal:
      // node does not answer a refused frame with a second goodbye. A graceful
      // close()/goaway() is different -- there destroy() still sends one.
      if (!this._goawayTerminal) {
        this.goaway(this._destroyCode);
      }
    }
    this.destroyed = true;
    // closed stays false. node's destroy() never sets SESSION_FLAGS_CLOSED -- only
    // close() does (core.js:1657) -- and a live node client reports closed false both
    // synchronously and after the teardown, for destroy() and for an inbound GOAWAY.
    this._open = false;
    this._closeError = err || null;
    this._destroyScheduled = true;
    for (const s of this._streams.values()) {
      if (!s.destroyed) {
        s.destroy(err);
      }
    }
    this._streams.clear();
    this._cancelPings();
    // Requests whose HEADERS never went on the wire are cancelled, not handed the
    // session's error: node distinguishes the two (internal/http2/core.js:1254-1260,
    // state.pendingStreams.forEach((stream) => stream.destroy(cancel))) so an
    // application can tell "my request was never sent" from "the connection broke
    // under it". Measured on a TLS handshake failure: node answers a queued request
    // with stream error ERR_HTTP2_STREAM_CANCEL before the session error, h2lean used
    // to leave it silent.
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
    // reassigned, not length-cleared (OPTIMIZATION.md item 38)
    this._outboundQueue = [];
    const socket = this._socket;
    // The goodbye has to reach the socket before it goes. destroy() used to drop the
    // staged batch outright (_discardOut), which is why the peer saw a bare close; the
    // batch is handed over here the way _fatal hands over its GOAWAY, and end() below
    // flushes it ahead of the FIN.
    this._commit();
    const batch = this._outQ;
    this._outQ = [];
    this._outLen = 0;
    // These buffers are handed to the socket with NO callback and a terminal close
    // follows, so the socket may still be reading them after this returns. Never put
    // them back in the pool: drop both lists so the dying session retains nothing.
    this._pending = [];
    this._returning = null;
    // _commit drops the staging buffer only when it held bytes; _discardOut dropped it
    // either way, and so does this.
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
      // Bytes already handed to the socket -- the GOAWAY a fatal inbound frame
      // leaves with (_fatal) -- are flushed by end() before the FIN; an outright
      // destroy() drops them whenever a write is still in flight. With nothing
      // queued the destroy is the immediate kill it always was.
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

  ref() {
    if (typeof this._socket.ref === 'function') {
      this._socket.ref();
    }
  }
  unref() {
    if (typeof this._socket.unref === 'function') {
      this._socket.unref();
    }
  }

  // node's session.socket: the safe Proxy, built once and cached; dropped on close.
  get socket() {
    if (this._proxySocket === null) {
      this._proxySocket = new Proxy(this, proxySocketHandler);
    }
    return this._proxySocket;
  }

  setTimeout(msecs, callback) {
    // node's setStreamTimeout: destroyed guard first, raw delay written before
    // validation, then one unref'd timer and the callback as a once('timeout')
    // listener. Only the SERVER auto-destroys when nobody listened (core.js
    // sessionOnTimeout); a client session just emits the event.
    if (this.destroyed) {
      return this;
    }
    this.timeout = msecs;
    msecs = validateTimeout(msecs, callback);
    if (this._idleTimer) {
      clearTimeout(this._idleTimer);
      this._idleTimer = null;
    }
    if (msecs === 0) {
      if (callback !== undefined) {
        this.removeListener('timeout', callback);
      }
      return this;
    }
    this._idleTimer = setTimeout(() => {
      this._idleTimer = null;
      this.emit('timeout');
    }, msecs);
    this._idleTimer.unref();
    if (callback !== undefined) {
      this.once('timeout', callback);
    }
    return this;
  }

  setNextStreamID(id) {
    if (this.destroyed) {
      throw httpErr('ERR_HTTP2_INVALID_SESSION', 'The session has been destroyed');
    }
    // node's Http2Session.setNextStreamID (core.js:1444) runs validateNumber and
    // then ERR_OUT_OF_RANGE before touching the binding. The destroyed guard is
    // first there too, so a destroyed session still reports INVALID_SESSION.
    if (typeof id !== 'number') {
      throw extError('ERR_INVALID_ARG_TYPE',
        `The "id" argument must be of type number. Received ${received(id)}`);
    }
    if (id <= 0 || id > 0xffffffff) {
      const err = new RangeError('The value of "id" is out of range. '
        + `It must be > 0 and <= 4294967295. Received ${outOfRangeValue(id)}`);
      err.code = 'ERR_OUT_OF_RANGE';
      throw err;
    }
    this._nextSid = id;
  }
  setLocalWindowSize(size) {
    if (this.destroyed) {
      throw httpErr('ERR_HTTP2_INVALID_SESSION', 'The session has been destroyed');
    }
    // validateInt32(windowSize, 'windowSize', 0) in node's core.js:1457.
    if (typeof size !== 'number') {
      throw extError('ERR_INVALID_ARG_TYPE',
        `The "windowSize" argument must be of type number. Received ${received(size)}`);
    }
    if (!Number.isInteger(size)) {
      const err = new RangeError('The value of "windowSize" is out of range. '
        + `It must be an integer. Received ${outOfRangeValue(size)}`);
      err.code = 'ERR_OUT_OF_RANGE';
      throw err;
    }
    if (size < 0 || size > 0x7fffffff) {
      const err = new RangeError('The value of "windowSize" is out of range. '
        + `It must be >= 0 && <= 2147483647. Received ${outOfRangeValue(size)}`);
      err.code = 'ERR_OUT_OF_RANGE';
      throw err;
    }
    // core.js:1462 -> nghttp2_session_set_local_window_size on stream 0: a raise is
    // granted to the peer with one WINDOW_UPDATE(0, size - available) and the live
    // window becomes size; a decrease moves only the advertised stream window,
    // because nghttp2 never reclaims connection credit. Measured on v26.14.0: 2^20
    // on 'connect' sends WU(0,983041) and reports eff/live 1048576/1048576; 20
    // leaves live at 65535. Without the grant the release step becomes size>>1
    // (524288), unreachable against the peer's 65535 budget: the download stalls
    // at 65535 octets.
    this._effectiveLocalWindowSize = size;
    const available = this._connRecvWin - this._connRecvUsed;
    if (size > available) {
      const wu = Buffer.allocUnsafe(4);
      wu.writeUInt32BE(size - available, 0);
      this._frame(WINDOW_UPDATE, 0, 0, wu, true);
      // Keep availability = _connRecvWin - _connRecvUsed: the grant raises the
      // availability to size, so the size becomes size + used. The getter and the
      // release guard then read the new size exactly.
      this._connRecvWin = size + this._connRecvUsed;
    }
  }

  // ---- teardown ---------------------------------------------------------------
  // A client connection is keep-alive: finishing the last stream must NOT tear the
  // session down, or the next request() on the same session would find it destroyed.
  // Only an explicit close() (which sets _closeRequested), a peer GOAWAY that left
  // nothing live, or destroy() ends it -- then it ends once the outbound queue and the
  // open streams have both drained. The pre-connect request queue counts as live:
  // node's kMaybeDestroy refuses while state.pendingStreams is non-empty
  // (core.js:1689-1691), and a request still waiting for 'connect' is that set here.
  // Without it a close() before the socket connects destroys the session at the first
  // write callback and cancels the request, where node lets the drain refuse it with
  // ERR_HTTP2_GOAWAY_SESSION (test/upstream/client-destroy.test.js).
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

  // Called by the stream's close delivery, immediately before the application's
  // listeners see 'close' -- the position the old subscription had. No listener
  // or closure is kept per stream. The marks it clears are what let a graceful
  // close outlive an unread response body (see _wireDone) and what finally retire
  // a half-closed stream from the id map (see _dropStream's `keep`).
  _trackClose(stream) {
    this._wireDone.delete(stream);
    if (this._streams.get(stream.id) === stream) {
      this._streams.delete(stream.id);
      // A queued request was waiting for this stream's concurrency slot. The old
      // _dropStream did the draining at END_STREAM; now the id is retired here.
      this._drainQueue();
    }
    if (this.destroyed && !this._closeEmitted && !this._destroyScheduled
      && this._wireDone.size === 0) {
      // The socket is already gone (_onSocketClose deferred to this moment):
      // the last wire-done stream has closed, so the session 'close' is owed
      // now -- after the stream's, the order node emits them in. When
      // destroy() owns the emission (_destroyScheduled) it runs its own
      // error-carrying nextTick after the streams close; this must not race it.
      this._emitClose();
    } else {
      this._maybeClose();
    }
  }

  // _debt is drained at every point that ends a stream's life -- _dropStream (inbound
  // END_STREAM, RST, outbound reset, and the destroy path, which goes through
  // rstStream) -- so the list never grows across a long-lived connection and never
  // visits a closed stream. The mark is the guard: a stream that took no unsent credit
  // costs one property read here, and the scan only runs for the few that did.
  //
  // Dropping a stream that still owes stream-level credit is deliberate, not a leak: the
  // connection's share of those octets was booked into _connRecvUsed when they arrived
  // (as on the server, where _abandon() moves them), and the stream itself is closed, so
  // nobody can send another DATA on it that the missing WINDOW_UPDATE could unblock.
  _removeDebt(stream) {
    const debt = this._debt;
    for (let i = 0; i < debt.length; i++) {
      if (debt[i] === stream) {
        debt[i] = debt[debt.length - 1];
        debt.pop();
        stream._debtMarked = false;
        return;
      }
    }
  }

  // `keep` is the inbound END_STREAM shape: the remote half is done but the Duplex may
  // still owe its own 'finish'/'close', and a RST_STREAM can arrive in that window. node
  // keeps the id in state.streams until the stream's destroy (core.js:2531), so the id
  // stays here too; _trackClose retires it. Every other caller has finished the stream's
  // wire life for good and drops the id at once.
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
        // Counted once: a second _dropStream for the same half-closed stream must
        // not free the concurrency slot twice.
        this._liveWire--;
        // The wire life is over; the Duplex may still owe 'end'/'close' (an unread
        // body). The session's graceful close waits for that 'close' (_wireDone).
        this._wireDone.add(stream);
      }
    }
    this._drainQueue();
    this._maybeClose();
  }

  _recordInvalidFrame() {
    return this._invalidFrames++ > this._maxInvalidFrames;
  }

  _fatal(code, reason, errCode, errMessage) {
    if (!this._open) {
      return false;
    }
    this._open = false;
    // node's client answers a fatal inbound frame with GOAWAY on the wire and
    // ERR_HTTP2_ERROR on the stream and on the session (measured,
    // tools/probe-client-pad-bad.js and tools/probe-client-hdr-pad.js).
    // destroy() drops the staged batch and resets the socket, so the batch --
    // the GOAWAY and anything staged behind it -- is handed to the socket here,
    // and destroy() leaves a queued batch alive (it ends the socket instead of
    // resetting it while bytes are still queued, so a write already in flight
    // drains first).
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
    // node's C layer names the two fatal classes, not the frame that triggered
    // them: measured off v26.12.1, every fatal code reports 'Protocol error'
    // except FLOW_CONTROL_ERROR's 'Flow control error' (the GOAWAY debug string
    // still carries this frame's own reason).
    const message = errMessage !== undefined ? errMessage
      : (code === FLOW_CONTROL_ERROR ? 'Flow control error' : 'Protocol error');
    // The fatal class comes from nghttp2's integer error, not from the frame:
    // v26.12.1 reports -524 for flow control and -505 for every other fatal.
    const err = errCode === undefined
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
    // Restore the handle's original onread before the socket goes away. The slab
    // stays installed on the dying handle: useUserBuffer(null) crashes native.
    if (this._detachRead !== undefined) {
      this._detachRead();
      this._detachRead = undefined;
    }
    // node cleanupSession unbinds the socket from the proxy on close, so a Proxy the
    // application saved refuses every use afterwards. The real socket stays for the
    // teardown that follows; only the proxy gets the unbound verdict.
    this._socketUnbound = true;
    this._socket[kBoundSession] = undefined;
    this._proxySocket = undefined;
    if (this._closeEmitted) {
      return;
    }
    this.destroyed = true;
    // node's socketOnClose (internal/http2/core.js:3653) closes every live stream
    // and every pending one with NGHTTP2_CANCEL before it closes the session, and
    // CANCEL is not an error (core.js:2543), so the application sees 'close' with
    // rstCode 8 and no 'error'. Without this sweep a request whose HEADERS went out
    // but whose answer never came stayed in _streams forever: the session emitted
    // 'close' with the stream still live and never destroyed (measured on a server
    // that destroys its session from the 'stream' handler -- node reports req-close
    // 8, h2lean left req.destroyed false indefinitely).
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
    // reassigned, not length-cleared (OPTIMIZATION.md item 38)
    this._outboundQueue = [];
    // destroy() owns the emission when it was called (fatal or graceful): its
    // nextTick carries the error and runs after the streams' 'close'. Only the
    // pure peer-FIN shape -- destroyed here, no destroy() pending -- defers to
    // _trackClose below.
    if (this._destroyScheduled) {
      return;
    }
    // A wire-done stream whose Duplex has not closed yet (an empty response body
    // ends on the next tick) still owes its 'close'. node emits the session
    // 'close' after the streams', not ahead of them (kMaybeDestroy waits for
    // state.streams to empty), so the emission waits for _wireDone to clear --
    // _trackClose finishes it. Without this the peer's FIN raced the stream's
    // 'close' and the application never saw the stream event at all (measured on
    // live node, the upstream capture-rejection shape).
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
    // node's cleanupSession unbinds the socket from the proxy when the session
    // closes, which can precede the socket's own 'close' event. A proxy the
    // application saved must refuse use from this point on.
    this._socketUnbound = true;
    this._proxySocket = undefined;
    // A deferred emission (the graceful peer-FIN path) still carries whatever
    // error destroy() was handed, so a fatal teardown never loses its 'error'.
    if (!err) {
      err = this._closeError;
    }
    if (err) {
      this.emit('error', err);
    }
    this.emit('close');
  }

  // ---- read-only surface (node-compatible) ------------------------------------
  // The last GOAWAY this side received. Before any GOAWAY node reports the code 0
  // (NO_ERROR) and lastStreamID 0; we mirror that default rather than leaking null.
  get goawayCode() {
    return this._goawayCode === null ? 0 : this._goawayCode;
  }
  get goawayLastStreamID() {
    return this._goawayLastStreamID === null ? 0 : this._goawayLastStreamID;
  }

  // node's `state` is an nghttp2-internal snapshot. The fields an application can
  // legitimately read are the window sizes and the stream id bookkeeping, so those
  // are provided; the dynamic-table figures are reported live off the codecs.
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

// Freezing a headers object fixes its slots, not the objects held in them. A value
// with a mutable toString (or an array whose elements can change) stringifies to
// something else on the next request, so a memo built from it would go stale. Keys
// in the array-of-pairs form are raw values too and can carry their own toLowerCase.
function isReference(value) {
  return value !== null && (typeof value === 'object' || typeof value === 'function');
}

// Pseudo-headers must precede regular fields (RFC 9113 8.1), and node's
// buildNgHeaderString (internal/http2/util.js) moves every pseudo line to the
// front *in the order it encountered them* while leaving regular fields in
// place. The application may have interleaved the two, so the first pass below
// stable-partitions them; the second drops later duplicate pseudo names, which
// is what this encoder has always done. There is no canonical re-sort: node
// keeps the caller's order, and the completion in request() supplies the
// missing ones in node's method/authority/scheme/path order. The flat list is
// this request's own (built by _addField), so both passes work in place.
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
  // The old form's out.indexOf() dropped every later pseudo line whose name had
  // already been emitted, duplicates included; keep that exact behaviour here.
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

// node's ClientHttp2Session.request() validates the four request options before
// it reserves a stream (internal/http2/core.js setAndValidatePriorityOptions and
// validateBoolean(options.endStream, 'options.endStream')). h2lean ignores the
// priority VALUES -- RFC 9113 removed priority signalling -- but the type checks
// are public surface: a wrong type must throw node's error, not be accepted. The
// checks are kept out of request() itself so the common no-options path pays for
// one call with an immediate return.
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

// node's internal/errors.js gives these two codes fixed classes; the default stays
// Error for the many other callers.
function httpErr(code, msg, Ctor = Error) {
  const err = new Ctor(msg);
  err.code = code;
  return err;
}

// The shape of node's ERR_HTTP2_STREAM_CANCEL (internal/errors.js:1335): the cause
// rides along as .cause, and the message names it the way util did when node built
// the string there. With no cause (a plain destroy()) the bare message is what node
// emits too.
function cancelErr(cause) {
  const err = httpErr('ERR_HTTP2_STREAM_CANCEL', 'The pending stream has been canceled'
    + (cause ? ` (caused by: ${cause.message})` : ''));
  if (cause) {
    err.cause = cause;
  }
  return err;
}

// Top-level emit helper for the deferred END_STREAM path: matches the module-level
// `emit()` pattern used elsewhere so the process.nextTick call in _pump does not
// capture a closure over the stream.
function emitWantTrailers(stream) {
  // node's onStreamTrailers sets state.trailersReady first and only then looks at
  // whether the stream is still alive, and it closes the deferred END_STREAM itself
  // when the application never asked for the event: an empty trailer block. Without
  // that fallback a request written with waitForTrailers and no listener leaves the
  // message unfinished for good.
  stream._trailersReady = true;
  if (stream.destroyed) {
    return;
  }
  if (!stream.emit('wantTrailers')) {
    stream.sendTrailers({});
  }
}

module.exports = { Http2ClientSession };

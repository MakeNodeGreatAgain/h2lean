# Security policy — h2lean

## Reporting a problem

Please report a suspected vulnerability through GitHub's **private security advisory**
for this repository ("Report a vulnerability" on the project's Security page) rather than
in a public issue. A fix, together with a CHANGELOG entry naming the affected versions,
is published with the next release once the report is confirmed.

Do not open a public issue for an unfixed vulnerability, and do not run a vulnerability
scanner against a third-party deployment of this library as "research".

## What h2lean is, and what that means for the threat model

h2lean is a pure-JavaScript **HTTP/2 server library** whose public surface is
`node:http2`. It terminates **untrusted bytes from the network** and turns them into
objects an application trusts: request headers, a readable body stream, flow-control
state, and HPACK table entries. Everything behind it — routing, authorisation, the
HTTP/1.1 translation done by a downstream proxy — inherits whatever h2lean hands over.

There are exactly two classes of bug that matter here:

**A. Translation desync (request smuggling).** Whatever sits behind this server
translates fields into HTTP/1.1 one line at a time. If a recipient can read a field
differently than we do, that is smuggling: two "same" requests that a proxy and an
origin parse apart. The named family in this stack is CVE-2020-8287, where node took the
first of two copies of a field and ignored the second.

**B. Unbounded work per frame (denial of service).** One frame must not cost an
unpredictable amount of memory, CPU or event-loop time. Every limit below exists because
a peer can otherwise choose the cost.

Because the library is JavaScript, the memory-safety class (overruns, use-after-free)
does not apply; the equivalents are unbounded growth, caches that survive a change in
peer state, and work done per frame that a peer controls.

## The rule behind every number

No limit here was invented. Each one was **read out of the nghttp2 that node ships or
measured against a live `node:http2` server**, so that a peer's budget against node is
its budget against h2lean. Changing a value means changing it to node's, and a value that
was measured is pinned by a test that fails when the guard is removed. Three deliberate
exceptions are documented instead of hidden. `maxSessionMemory`: h2lean charges the JS
bytes it actually holds, because it has no nghttp2 C++ objects whose `sizeof()` could be
modelled (DIVERGENCES.md §23). The outbound wake step below: node itself has no floor on
the size of a DATA frame, so there is no node value to copy; h2lean adds one against
CVE-2019-9511 and records the difference in DIVERGENCES.md §42. The client reset budget
below: node's client has none at all, so h2lean adds the nghttp2 server-style budget on
the client too and records the difference in DIVERGENCES.md §43.

| limit | value | what it bounds |
|---|---|---|
| `SETTINGS_MAX_FRAME_SIZE` | 16384 by default, enforced inclusively | a DATA, HEADERS or CONTINUATION payload larger than we advertised → `GOAWAY(FRAME_SIZE_ERROR)`. PING and SETTINGS carry their own fixed sizes and are never bounded by it |
| outbound `ALTSVC` / `ORIGIN` cap (CVE-2026-123828) | the peer's `remoteSettings.maxFrameSize`, on every frame | an application call whose answer cannot fit the frame size the peer advertised (RFC 7540 §4.1, MUST NOT). `origin()` splits its list at `Origin-Entry` boundaries (RFC 8336 §2.2 makes successive ORIGIN frames additive); a single entry that cannot fit is refused with `ERR_HTTP2_ORIGIN_LENGTH` before any frame goes out. One `altsvc()` record is one frame (RFC 7838 §4) and is refused with `ERR_HTTP2_ALTSVC_LENGTH` when it cannot fit — node aborts its process in both cases (`CHECK_EQ(nghttp2_submit_*() == 0)`), which h2lean deliberately does not copy (DIVERGENCES.md §44). A peer cannot advertise less than 16384 without drawing `GOAWAY(PROTOCOL_ERROR)` on both stacks, so the ALTSVC guard is normally unreachable and is pinned white-box |
| `SETTINGS_MAX_HEADER_LIST_SIZE` | compared in **HPACK entry octets**: Σ(name + value) + 32 per field | a header list we would otherwise decode and hand to the application. Answered per stream with `RST_STREAM(ENHANCE_YOUR_CALM)`; the connection stays up and the next request is served |
| `maxHeaderListPairs` | 128 fields by default (node `kDefaultMaxHeaderListPairs`) | the number of fields in one decoded header block, pseudo-headers counted; informational 1xx blocks do not accumulate into the final block and trailers are checked as their own block. Over the cap the stream is refused with `RST_STREAM(ENHANCE_YOUR_CALM)` and the application sees `ERR_HTTP2_STREAM_ERROR` ("Stream closed with error code NGHTTP2_ENHANCE_YOUR_CALM"); no GOAWAY, the connection stays up. Measured on v26.12.1 on both the server and the client session |
| `MAX_CONTINUATIONS` | 8 | one field block spread over unbounded CONTINUATION frames (CVE-2024-28182) → `GOAWAY(INTERNAL_ERROR)` |
| `MAX_SETTINGS_ENTRIES` / `maxSettings` | 32 entries by default; the option clamps a finite number to at least 1 and every other value keeps the default (node reads it without creation-time validation) | a SETTINGS frame with an unbounded number of entries, the one frame the size limit does not cover (CVE-2020-11080) → `GOAWAY(ENHANCE_YOUR_CALM)`. A refused block produces no `remoteSettings` event and no ACK (measured on v26.12.1) |
| `RST_BURST` / `RST_RATE` (server and client) | 1000 burst, 33 per elapsed second | rapid-reset (CVE-2023-44487): a peer opening and resetting streams to make us allocate per stream → `GOAWAY(INTERNAL_ERROR)`. One bucket per connection, charged for each **inbound** RST_STREAM before the stream is looked up; resets this side sends (cancelling our own requests, rejecting a push) are not charged. On the server the numbers are node's, measured at the 1000/1001 boundary. On the **client** node v26.15.0 has no limit at all: 3000 resets in 16 ms drew no GOAWAY, error or close. h2lean applies the same bucket there and closes with the same fatal — a deliberate divergence, not a copied node limit (DIVERGENCES.md §43); RFC 7540 §6.4 prescribes no reset rate |
| glitch bucket (discarded frames) | 10000 burst, 330 tokens per elapsed integer second, on both roles | one token per validly ignored frame: a deprecated PRIORITY (RFC 9113 §5.5/§6.3) or an unknown extension type. RFC 9113 §5.5 requires the discard; nghttp2 1.71 adds the role-independent rate limiter (`session_update_glitch_ratelim()` in `lib/nghttp2_session.c`, `NGHTTP2_DEFAULT_GLITCH_BURST`/`_RATE` in `lib/nghttp2_session.h:106-107`). The empty drain ends the session with `GOAWAY(ENHANCE_YOUR_CALM)` and `ERR_HTTP2_ERROR "Protocol error"` (errno -505): measured on live node v26.15.0 with `tools/probe-glitch.js`, the 10001st discarded frame inside one clock second, same transcript on the server and the client session, empty GOAWAY debug. Not a divergence: node applies the same bucket to both roles (DIVERGENCES.md §45). The separate `maxSessionInvalidFrames` cap counts refused frames, not ignored ones. |
| `MAX_LITERAL` | 1 MiB per name or value | one HPACK literal the decoder has to buffer → `GOAWAY(COMPRESSION_ERROR)` |
| `MAX_OUT_BATCH` / `maxOutBatch` | 256 KiB per session by default; the option clamps a finite number to at least 16384 (one RFC 9113 max frame) and every other value keeps the default | outbound staging that grows without bound while a peer stops reading; the bound is the operator's chosen ceiling — a larger value trades more worst-case held bytes for fewer wakeup/flush cycles on very large bodies |
| `STREAM_HOLD_CHARGE` (parked-body ceiling = `maxSessionMemory`) | 1 KiB per parked stream; the ceiling is the session's `maxSessionMemory` (10 decimal MB by default) | unbounded live streams when a peer floods HEADERS and never returns flow-control credit; answered per stream with `RST_STREAM(REFUSED_STREAM)`, the connection stays up. nghttp2 charges queued outbound bytes against the same budget (`node_http2.cc` `DoWrite` / `CanAddStream`), so the ceiling tracks `maxSessionMemory` rather than a fixed size; measured against a live v26.12.1 server |
| `MAX_REFUSED_HISTORY` / `MAX_DROPPED_HISTORY` | 32 / 256 ids | the id histories checked per DATA frame, grown by a peer that keeps opening, finishing and refusing streams: the refused ids (32), the ids a reset ended (256) and the ids whose message ended inside the read being processed (256) |
| `VALID_NAMES_MAX` / `MAX_SHAPES` | 1024 / 128 | the header-name cache and the inbound shape cache, both reachable from peer input |
| `VALID_VALUE_MAX` / `VALID_VALUE_MAX_LEN` | 1024 entries of at most 512 octets, in each of the four inbound validator sets | the peer-supplied strings remembered once they have passed validation (`TOKEN_RE`, `SCHEME_RE`, `AUTHORITY_RE`, the inbound name pair). The length cap is what stops a legal ~100 KiB authority from being retained for the life of the process; a longer string still validates, it is simply not remembered |
| connection-window credit step | a fraction of each live receive window, `creditUpdateThreshold` (default 0.5 = node's half-window cadence: release at half the effective connection window, capped at that fraction per update — node's alternating pairs; 1 = the full window in one update, the documented low-RTT choice) | how much unannounced credit accrues before a `WINDOW_UPDATE` on stream 0 goes out, on both roles. Default matches node's nghttp2 (`nghttp2_should_send_window_update`, measured on a 640 KiB upload with `tools/probe-conn-credit.js`); values above the default credit later and stall the peer earlier across a slow round trip, so they are documented for same-network paths (README, Advanced Tuning). Validated on all four front doors: non-number → `ERR_INVALID_ARG_TYPE`, outside (0, 1] → `ERR_OUT_OF_RANGE` (DIVERGENCES.md 48) |
| outbound wake step (CVE-2019-9511) | half of the peer's `SETTINGS_MAX_FRAME_SIZE` — 8192 octets with RFC 9113 §5.2.1's 2^14 default; sub-threshold credit wakes on the next ~1 s expiry of the shared clock in `lib/fast-timer.js`, except when at most one half-frame of the answer is left (small, honest windows then finish at once) | window tickling: a stream-level `WINDOW_UPDATE(+1)` must not cost a DATA frame and a flush each. `nghttp2_session_next_data_read` is `min(window, maxFrameSize)` with no lower floor, and RFC 9113 §5.2.1/§6.9 require neither a floor nor a rate limit, so this is a deliberate divergence from node, not a copied limit: measured on v26.15.0, 100 `+1` credits produced 101 one-octet DATA frames on both node and h2lean, with no GOAWAY or RST. Only the wake is paced — the octets stay credited in `_sendWin` and are sent in full. Source: GHSA-89fc-749h-w2fj (1-byte-chunk CPU/memory exhaustion). Pinned in `test/window-tickle.test.js`; DIVERGENCES.md §42 |
| `maxSessionInvalidFrames` | 1000 (nghttp2 `kSessionMaxInvalidFrames`) | the HTTP-messaging refusals (a bad request field list, a trailer block without END_STREAM) are counted instead of being free: the first limit+1 are refused per stream, the next closes the connection with GOAWAY(INTERNAL_ERROR) and no debug data (node's `OnInvalidFrame`, measured on a live node 26 server). Immediate protocol violations (a frame on stream 0 that names none, padding rules, idle-stream frames) are not counted — they are fatal on the first one, as on node |
| `maxSessionRejectedStreams` | 100 (nghttp2 `kSessionMaxRejectedStreams`) | streams refused due to concurrency/hold/header-size limits; GOAWAY(PROTOCOL_ERROR) when the peer has been refused this many times |
| `maxOutstandingPings` | 10 (node `initializeOptions`) | **outbound queue** of unanswered PING frames in `_pingQ`; when the queue is full `ping()` calls the callback synchronously with `ERR_HTTP2_PING_CANCEL` and returns `false`, and the refused ping is not sent (measured on v26.12.1) |
| `MAX_OUTSTANDING_ACKS` | 1000 (nghttp2 `NGHTTP2_DEFAULT_MAX_OBQ_FLOOD_ITEM`) | **outbound ACK queue** of PING/SETTINGS ACKs queued but not yet handed to the socket, counted on both the server and the client sessions. A PING or SETTINGS that arrives with the queue full is fatal (PING flood CVE-2019-9512, SETTINGS flood CVE-2019-9514): all queued ACKs are dropped, `GOAWAY(INTERNAL_ERROR)` with empty debug data goes out and the session error is `ERR_HTTP2_ERROR` "Flooding was detected in this HTTP/2 session, and it must be closed" with errno -904 (`NGHTTP2_ERR_FLOODED`). Parity with node's nghttp2 `max_outbound_ack` guard (`lib/nghttp2_session.c`, `nghttp2_session_add_ping` / `_add_settings` / the early inbound check in `session_on_frame_received`), measured at the 999/1000 boundary on v26.15.0 in both roles; ACKs handed to the socket in earlier read batches still count, so paced traffic is answered in full |
| `connectionWindowSize` | 1 to 2 147 483 647, default 65 535 (node `validateSessionOptions`, `validateInt32`) | connection-level **receive** window, separate from per-stream `initialWindowSize`: seeds `state.effectiveLocalWindowSize` and `state.localWindowSize`, and raises the live window with one `WINDOW_UPDATE(stream 0, option - 65535)` at session start when the option exceeds the default. Measured on v26.12.1: 1 048 576 gives eff/local 1 048 576 and a 983 041-octet increment; 1 gives eff=1, local=65 535 and no frame, because a live window cannot shrink. Values outside the range throw `ERR_OUT_OF_RANGE` and non-numbers `ERR_INVALID_ARG_TYPE` (including null); `_connSendWin` stays the peer's 65 535 |
| `creditUpdateThreshold` | 0 < value ≤ 1, default 0.5 (h2lean-only; node has no equivalent and ignores unknown options) | multiplier of each live receive window that sets when inbound credit is returned, on both roles: the default reproduces node's half-window cadence (alternating `WINDOW_UPDATE` pairs), `1` releases the full window in one update — fewer frames on low-RTT paths (reverse proxy, gRPC, microservices), documented in README Advanced Tuning. Thresholds and caps are cached per window and recomputed only where a window changes, so no cost rides the emission path. A non-number throws `ERR_INVALID_ARG_TYPE`; 0, negative, > 1, NaN and ±Infinity throw `ERR_OUT_OF_RANGE` (DIVERGENCES.md 48; `test/credit-update-threshold.test.js`) |
| `maxSessionMemory` | 10 decimal MB (node's `kDefaultMaxSessionMemory`, `Math.max(1, …)` in util.js) | the JS bytes this session actually holds: the HPACK decoder's scratch, `_fragHdr`, `_hdrPrefix`, the current `_stage`, the header-assembly `_hdr`, the bodies streams park without credit (`_heldBytes`) and the inbound DATA the applications have not read (`_unreadBytes`, DIVERGENCES.md 49). Each term is read from the buffer's own `byteLength`, so growth needs no counter update except `_unreadBytes`, which is charged in the delivery gate (`_onBytesParked`) when wire octets enter native's buffer and returned at every consumption shape and at stream close; views of a socket read are not counted because the session does not own that memory — the queued unread octets are either stable node buffers or owned copies (`borrowBuffers`), and a stage already queued belongs to the socket queue bounded by the session's out-batch cap (`maxOutBatch`). node instead charges `sizeof(Http2Stream)` (360 octets against the reference v26.12.1 headers), its own nghttp2 allocation, name + value + 32 per header and every queued buffer's full length (`node_http2.cc` `DoWrite` / `IncrementCurrentSessionMemory`), and its documented contract counts "inbound DATA frames retained by undrained streams" too — measured, it delivers neither the counting nor the refusal under pressure (DIVERGENCES.md 49). h2lean has none of those C++ objects and deliberately does not invent equivalents: a flood of tiny header-only streams is accepted in full where node refuses it, so the trip point is h2lean's real memory, not node's (DIVERGENCES.md §23). Parked bodies are separately bounded by `_heldCost()` against the same ceiling (`STREAM_HOLD_CHARGE` per blocked stream), so withholding credit cannot grow the held bytes without limit. When the byte total does cross the cap the stream is refused with `RST_STREAM(ENHANCE_YOUR_CALM)`, and after `maxSessionRejectedStreams` refusals the session dies with `ERR_HTTP2_ERROR` / "The user callback function failed" and GOAWAY(INTERNAL_ERROR) when one is sent. On the **client** the same option bounds unread response DATA (DIVERGENCES.md 54): the delivery gate charges the wire octets parked in native's readable (`session._unreadBytes` via the client stream's `_onBytesParked`), crossing the ceiling resets the flooded stream with `RST_STREAM(ENHANCE_YOUR_CALM)` and drops its charge, and the connection and every other stream continue — a deliberate divergence: node's client has no such trip, and both roles now return stream credit only on consumption, so at default windows the client stalls the peer at its advertised window like node and this backstop binds only when the operator raises the windows above the budget (DIVERGENCES.md 48, 54); pinned on both arms in `test/client/client-unread-budget.test.js` and `test/client/client-credit-backpressure.test.js` |
| `paddingStrategy` | 0 (none), 1 (8-octet aligned) or 2 (max, 255-octet pad); every other number is a no-op, as in node's C++ switch | not a limit on inbound work: outbound HEADERS and DATA frames are padded on request, which bounds nothing but is part of the accepted node option surface. An empty padded DATA is emitted on the compat end() path, matching node's wire |

Inbound flow control is deliberately strict about who pays for an unread body: credit is
returned when the **application** consumes the bytes, not when frames arrive. A body
nobody reads therefore applies backpressure to the sender instead of buffering here.

## Input validation

* Field names must be tokens and lower case (RFC 9113 8.2.1, and RFC 9113 10.3 names
  HTTP/2→HTTP/1.1 translation as the reason the rules are strict). Refusal happens at
  encode time, before a single octet is produced.
* A field value may not carry a control character (every CTL but HTAB) or DEL. On the way
  out the value is refused at encode time, like the name above. h2lean is stricter here
  than node, which does not look at an outbound value at all and puts a CR on the wire
  (measured against a live node server): a CR in a value
  is what turns one field into two lines for a translator that splits on it. On the way
  in a regular field whose value carries such a character is **dropped** and the stream
  lives, the way nghttp2 drops it (`NGHTTP2_ERR_IGN_HTTP_HEADER`, measured character by
  character on a live node server, `tools/probe-value-matrix.js`).
* The connection-specific fields (`connection`, `keep-alive`, `proxy-connection`,
  `transfer-encoding`, `upgrade`) are refused in both directions; the only exception is
  `te`, which may carry nothing but `trailers` (RFC 9113 8.2.2).
* Pseudo-headers are checked for presence, order, repetition, case and syntax, and a bad
  one is `RST_STREAM(PROTOCOL_ERROR)` — the request never reaches the application
  (RFC 9113 8.3.1, 8.3.2).
* `content-length` must be a digit string and may appear only once, and the arithmetic is
  checked against the DATA that follows (RFC 9113 8.1.1, RFC 9110 8.6): a body that runs past
  the promise ends the connection, one that falls short of it ends the stream, and a promise
  carried by a HEADERS frame that already ends the message is refused before the application
  sees the stream. On the client receive path the status is checked too (RFC 9110 6.4.1):
  `expect_response_body()` in nghttp2_http.c excludes 1xx, 204 and 304, so any DATA on such a
  response is a session fatal with `GOAWAY(INTERNAL_ERROR)` and `ERR_HTTP2_ERROR` on node
  v26.15.0, while a nonzero promise on 204 is refused at HEADERS with
  `RST_STREAM(PROTOCOL_ERROR)`. Pinned in `test/client/client-bodyless-body.test.js`.
* A trailer block must arrive with `END_STREAM` (RFC 9113 8.1) — otherwise the stream is reset
  and the connection lives.
* Frame-state rules are enforced, not assumed (RFC 9113 5.1, 6.4, 6.5, 6.7, 6.9): a connection
  control frame may not name a stream, `RST_STREAM` may not name stream 0, `WINDOW_UPDATE` and
  `RST_STREAM` for a stream in the 'idle' state end the connection, a fixed-size frame is
  required to be that size even when this side ignores its payload (`PRIORITY`, RFC 9218), and
  `SETTINGS_ENABLE_PUSH` is a boolean.
* A `DATA` or `HEADERS` that names a stream whose message the **peer** already ended with
  `END_STREAM` is a connection error of type `STREAM_CLOSED` (RFC 9113 5.1, 8.2), and `DATA` for a
  stream in the 'idle' state — stream 0, an even id, an id above the highest one opened — is
  `GOAWAY(PROTOCOL_ERROR)`. What is *not* an error is a frame naming an id this side refused, an id
  a reset ended, or an id the peer skipped: those are discarded, which is why the session remembers
  the two ways a stream leaves the table apart rather than as one "unknown id". A peer can therefore
  neither invent a body for a finished request nor turn its own late frame into an error for the
  other clients on the connection.
* A HPACK dynamic-table size update is only accepted at the start of a header block
  (RFC 7541 6.3); one after a field line is `GOAWAY(COMPRESSION_ERROR)`, because a second
  decoder reading the block in order would rebuild a different context from ours.
* Malformed **regular** fields with an illegal but not upper-case character are dropped
  rather than killed (nghttp2's ignore rule): illegal fields are common on the public
  internet, and dropping the stream over one breaks sites. Both halves are tested. The
  same rule covers the value: a regular field whose value carries a character that may
  not appear in one disappears as well, and the request is still served.
* Unknown frame types are discarded (RFC 9113 5.5); what is *not* discarded is a frame
  that interrupts a field block, which is a connection error.
* The first frame after the connection preface must be SETTINGS without ACK
  (RFC 9113 3.4), so nothing is answered before the parameters are known.

## TLS

`createSecureServer()` delegates all certificate and protocol decisions to `node:tls` —
there is no certificate validation logic in this repository, by design, so TLS issues are
node's to fix. ALPN is pinned to `h2` (plus `http/1.1` when `allowHTTP1` is set); a
connection negotiating anything else is destroyed without becoming a session. With no ALPN
at all the verdict follows node's `connectionListener`: under `allowHTTP1` the socket goes
to the HTTP/1 fallback, otherwise it receives node's 403 text and is closed after
`unknownProtocolTimeout` — measured on a live node server; a no-ALPN TLS connection is
never an HTTP/2 session on either stack.

The certificate pair `test/fixtures-tls.js` generates is a **self-signed localhost fixture**
for the test suite: one per process, named after that process, written into the gitignored
`out/` and unlinked once the bytes are in memory. It is not a credential, is not shipped, and
is never to be reused or trusted.

## Operational notes for a deployment

* **The defaults advertise no SETTINGS values** (matching node: an empty first SETTINGS frame),
  which means no concurrency cap is placed on the peer by default. A server on the public
  internet should set `maxConcurrentStreams` explicitly, along with an `initialWindowSize` that
  matches the memory it is willing to commit per connection. The parked-body ceiling follows
  `maxSessionMemory`, so that option bounds the worst case as well.
* **Never log a full header block.** Requests carry `cookie` and `authorization`. The
  library does not log headers; keep it that way in your handlers too.
* **Network-layer denial of service is out of scope.** Rate limiting, connection
  acceptance policy and per-IP budgets belong in front of the server. These limits bound
  what one accepted connection can ask for; they do not bound how many connections arrive.
* **A shared HPACK table makes header caching per-connection state.** Anything that
  changes insertion, table size or the block caches has to keep the encoder's and the
  decoder's views in step — a desynchronisation there produces wrong HPACK on the wire.
* **Completed staging buffers are pooled per server, not per connection.** A buffer goes
  back into the pool only from the socket write callback, so no queued view can be
  rewritten and only the exact staged length is ever sent; bytes from one connection are
  not visible to another through the pool. `reuseBuffers: false` restores
  allocate-per-batch for deployments that prefer no cross-connection reuse.

## Known gaps in the hardening

Stated plainly so that nobody assumes coverage that does not exist:

* **No fuzzing harness.** The raw-socket drivers under `tools/` (notably
  `probe-wire.js`, `probe-inbound-limits.js` and `probe-stream-teardown.js`) are the seed
  a fuzzer would start from; the frame-level tests are hand-written cases, not exhaustive
  input generation.
* **Server push is bounded by the same limits as any other stream.** A pushed stream
  counts against the session's live-stream set, its DATA obeys flow control, and its
  header block is decoded through the same HPACK decoder with the same `MAX_LITERAL` and
  `maxHeaderListSize` bounds. A client that disables push (`enablePush: false`) answers
  an unsolicited PUSH_PROMISE with `GOAWAY(PROTOCOL_ERROR)`, as node does.
* **The client does not look at the value of a request header.** Node's client does not
  either, and both put a value carrying a CR on the wire (measured against a raw server),
  so such a value can split a field for a server behind the
  client. The server side of this library refuses to *send* such a value and drops one
  that arrives; the client keeps node's behaviour, which is a stated gap rather than a
  divergence (the encode-time strictness is recorded in `DIVERGENCES.md`, entry 19).
* **The inbound validator caches are never-evict, so an early peer can spend them.**
  `lib/server/Http2ServerSession.js` remembers up to 1024 strings per predicate that passed validation and
  replaces nothing once the bound is reached. A client that sends 1024 distinct legal
  authorities — one per request, all of them valid — therefore fills the set before real
  traffic arrives, and every later request then pays a Set miss on top of the regex it
  would have paid anyway: a bounded slowdown of the validation walk, not of the request,
  with no change to any verdict (the outcome pins in
  `test/request-validation.test.js` hold it past the bound and past the length cap). The
  memory side is bounded by `VALID_VALUE_MAX_LEN`. `VALID_NAMES_MAX` already carries the
  same trade for the outbound name cache.
* **The session memory budget does not charge views of socket reads or the inbound
  caches.** `_memUsed` counts the buffers h2lean owns: the HPACK decoder scratch,
  `_fragHdr`, `_hdrPrefix`, `_fragCtrl`, the current `_stage`, the header assembly
  `_hdr` and the bodies parked without credit (`_heldBytes`). The inbound DATA the
  applications have not read used to be a third neighbour — it is charged now
  (`session._unreadBytes`, DIVERGENCES.md 49), and the two caches remain outside
  it, each bounded by something other than `maxSessionMemory`:
  * **Unread request bytes in native's buffer** (`stream._parkedBytes`): wire octets
    the application has not read are charged as `session._unreadBytes` and counted
    by `_memUsed` — the octets leave the charge at every consumption shape and on
    stream close, and a new stream is refused with `ENHANCE_YOUR_CALM` while the
    total is over the budget, which is node's documented contract for the option,
    measured to be undelivered by node itself under pressure (below). The windows
    keep the same bound they always had here: measured against a live v26.15.0
    server and a raw peer that uploads 1.5 MiB on one stream to a `maxSessionMemory: 1`
    (the option's floor) server whose application never reads
    (`tools/probe-mem-boundary.js`), the advertised windows stay closed — the peer
    cannot put more in flight than the connection window, and h2lean returns
    credit only as the application consumes, so the unread bytes are
    additionally bounded by the windows the operator advertises (see the
    operational note on `initialWindowSize`). node does not refuse the same
    upload either, and it does something worse than not bounding the queue: when
    the unread bytes exceed the budget, node keeps reading the socket and
    **accepts DATA beyond the flow-control windows it itself advertised** — with
    both windows at 1 MiB and a 4 MiB unread upload at `maxSessionMemory: 1` it
    took the whole 4 MiB (3 MiB over the window) with no stream error, no GOAWAY
    and no credit release; at a 12 MiB upload it took 11 MiB over the window
    without a visible ceiling. The same violating peer with no pressure (budget
    10 MiB, 4 MiB upload) is killed with a `Protocol error` GOAWAY, so node
    enforces the window normally and drops the enforcement exactly under budget
    pressure — measured at budgets 1, 2 and 10 (the trigger is unread bytes >
    maxSessionMemory, not the value 1; `tools/probe-mem-matrix.js`, live
    v26.15.0). RFC 9113 §5.2.1 requires a receiver to either account an inbound
    flow-controlled frame against its window or treat it as a connection error;
    node does neither. This contradicts node's own documented contract for the
    option ("inbound DATA frames retained by undrained streams … are all counted
    towards the current limit. When the limit is exceeded the session stops
    reading from the socket (applying backpressure)"): no backpressure was
    observable, and the option's enforcement disappears precisely when it should
    bind. h2lean answers the same violation with GOAWAY(FLOW_CONTROL_ERROR) and,
    since the `_unreadBytes` charge, refuses new streams while the budget is
    crossed (`tools/probe-unread-new-stream.js`: node silently neither serves nor
    refuses them, h2lean answers `RST_STREAM(ENHANCE_YOUR_CALM)`).
  * **The response block cache (`_blocks`)** is a `WeakMap` keyed by the identity
    of the application's frozen headers objects: only an object the application
    creates, freezes and reuses produces an entry, so a peer cannot grow it, and
    entries are freed with the objects.
  * **The inbound shape cache (`_shapes`)** is a `Map` bounded by `MAX_SHAPES = 128`
    entries per session; each entry holds an owned copy of a request's header block
    (bounded by the `MAX_CONTINUATIONS` cap: 8 × our advertised `maxFrameSize`
    octets) plus the decoded field strings, which are themselves bounded by the same
    header-list limits the receive path applies. A peer can fill it, but distinct
    blocks alone cannot keep it: 128 distinct blocks trip the miss-ratio guard
    (`_shapeMisses > 64` with fewer than a quarter of the lookups hitting) that
    disables the cache and frees every entry. Measured
    (`tools/probe-shape-fill.js`, `maxSessionMemory: 1`, no refusal): 64 retained
    entries of ~30 KiB blocks held 3.67 MiB of block copies plus decoded strings
    before the guard disabled the cache; a peer that sustains the quarter-hit ratio
    by repeating blocks keeps the cache alive at up to the 128-entry cap, 128 ×
    (block copy + decoded strings) above `maxSessionMemory`.
* **Guard coverage is measured, not assumed.** `tools/mutate-guards.js` rewrites each
  guard in place and runs the suite; four of its 87 anchors are reported as having no
  observable test, each with the reason written next to it — all four are live guards whose shape
  the peer or the scheduler will not pin (`DIVERGENCES.md`'s FIN-vs-`destroy()` race, an event
  that always re-runs a check, a rule node itself reports two ways, a frame payload the mutation makes
  the reader skip before the test can observe it). A
  guard that no test can reach is a candidate for deletion, not for confidence.

## Supported versions

Security fixes are made against the current release line (0.1.0 at the time of writing),
verified against the same reference node version the parity claims use (node v26.15.0),
and recorded in `CHANGELOG.md` with the affected behaviour named.

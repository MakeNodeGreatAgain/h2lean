# Changelog — h2lean

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com); entries are reverse chronological.

## [0.27.30] - 2026-12-31

### Changed
- Shared the `MEMO_MISS_LIMIT = 4` content-memo bound between `lib/headers.js`
  and the client session instead of declaring it twice. No observable change.

## [0.27.29] - 2026-12-31

### Changed
- Consolidated six identical error-factory definitions into one `errorOf()` in
  `lib/utils.js`, with `extError()` as its TypeError form; error codes, classes
  and messages are unchanged.

## [0.27.28] - 2026-12-31

### Changed
- Switched the remaining `Buffer.from(subarray)` cache and split-frame copies to
  the pooled `allocUnsafe` + `copyInto` idiom (OPTIMIZATION.md item 18), and
  corrected the `lib/socket-read.js` header comment. No measured speed claim.

## [0.27.27] - 2026-12-31

### Changed
- Placed `_immediate` on server sessions, `parseAltSvc`/`parseOrigins` on the
  client module, and `_initOriginSet`/`_attachOrSubscribe` on the shared session
  base where both roles call them. No observable change.

## [0.27.26] - 2026-12-31

### Changed
- Moved the server-only close/finish emitters, file-response helpers and
  `kCompatSocket` from `Http2Stream` into `Http2ServerStream`, so the
  server-only `_trailersSentInTurn` field is managed entirely on the server
  side. Mutation-guard anchors preserved verbatim; no observable change.

## [0.27.25] - 2026-12-31

### Changed
- Hoisted identical `pipe()`, `compose()` and `readableBuffer` implementations from
  both stream subclasses into `Http2Stream`; `compose()` now uses the existing
  `_abortError()` hook. No observable change.

## [0.27.24] - 2026-12-31

### Changed
- Removed three dead stream close helpers (`emitEndCloseNT`, `autoCloseNT`,
  `emitEndNT`) and corrected the comment on `_fatalError`; no observable change.

## [0.27.23] - 2026-12-31

### Measured
- Unified the forbidden header-value byte class into a single `hasBadValueByte()`
  predicate with the item-129 length gate, applied on both outbound validation and
  inbound field filtering / `:protocol` while keeping each direction's own error
  and drop semantics. ABBA on realistic inbound values: −17.7…−42.0% at ≤ 12
  units, +0.2…+1.4% (inside noise) above the gate; native parity unchanged.

## [0.27.22] - 2026-12-31

### Measured
- Flattened the short-value forbidden-byte branch in outbound header validation
  (OPTIMIZATION.md item 129, gate unchanged at 12 units). ABBA micro: HTAB cases
  −6.3%, other shapes within ±0.8% noise; no wire or error behaviour change.

## [0.27.21] - 2026-12-30

### Fixed
- Client sessions now refresh their native one-shot idle timeout when a stream
  dispatches a body chunk, so a slow upload no longer trips `setTimeout` while
  actively writing, matching node v26.15.0. The shared 499 ms clock on the
  server side is unchanged.

## [0.27.20] - 2026-12-30

### Fixed
- A client session terminated by a fatal inbound GOAWAY now sends no
  `RST_STREAM` frames, matching node v26.15.0: `closeSession` clears stream
  handles so `Http2Stream._destroy` passes `kNoRstStream` on fatal termination.
  Graceful `close()`, `goaway()` and `destroy()` still send the N-1 resets.

## [0.27.19] - 2026-12-30

### Fixed
- Server sessions now ignore HEADERS that open a new stream after GOAWAY,
  matching nghttp2's `session_allow_incoming_new_stream()` on node v26.15.0:
  HEADERS 3/5/7 after `GOAWAY(0, NO_ERROR)` no longer open streams. The cutoff
  sits after HPACK decode so the connection's dynamic table stays in sync.

## [0.27.18] - 2026-12-30

### Fixed
- Server sessions now discard inbound ALTSVC (type 10) and ORIGIN (type 12)
  frames without emitting `'altsvc'`/`'origin'` or mutating `originSet`, matching
  node v26.15.0: nghttp2's `nghttp2_session_on_altsvc_received` excludes the
  server case and `connect()` alone sets `kMaxOriginSetSize` and wires `onOrigin`.
  Client-side receive is unchanged.

## [0.27.17] - 2026-12-30

### Fixed
- `stream.sendTrailers()` now rejects a second call in the same turn with
  `ERR_HTTP2_TRAILERS_ALREADY_SENT`, matching node v26.15.0: node sets its
  trailers-sent flag synchronously before deferring the local close, so the
  same-turn guard runs before the destroyed/closed check. The flag is cleared
  in the existing close-delivery tick, adding no tick to a response.

## [0.27.16] - 2026-12-30

### Fixed
- Frozen header objects carrying `[sensitiveHeaders]` are excluded from the
  identity block caches on both client `request()` and server `respond()`. The
  array is re-read for every block, so mutating it after the first send now
  changes which fields carry the never-indexed `0x10` flag on the wire, as on
  node v26.15.0; previously cached bytes replayed stale flags.
- Non-array `[sensitiveHeaders]` now produces node's exact error:
  `ERR_INVALID_ARG_VALUE` ("The property 'headers[http2.neverIndex]' is
  invalid. Received ...") in `respond()` for both object and pairs-array
  headers, and `TypeError: sensitiveHeaders.map is not a function` in client
  `request()`, `sendTrailers()` and `pushStream()` (falsy values act as no
  list on those paths).

### Changed
- Tests pin the inbound `sensitiveHeaders` list contents on client 1xx
  `headers`, `trailers` and pushed `push` events differentially against node;
  the existing implementation already matched.

## [0.27.15] - 2026-12-30

### Changed
- Comment close-out: committed comments in `lib/`, `DIVERGENCES.md` and the
  0.26.0 / 0.25.0 CHANGELOG entries drop every reference to the repository's
  uncommitted planning scratch and the stage codes that resolve only against
  it. Comment-only change in `lib/`; no code, wire or API change.

## [0.27.14] - 2026-12-29

### Changed
- The outbound header value validator (`checked()`, one regex test per value
  on every unfrozen / unique-value response or request field) is a
  length-gated hybrid: values of ≤ 12 code units take the equivalent
  `charCodeAt` scan, longer ones keep the regex test. Accepted and refused
  values are identical (verified against the shipped `VALUE_BAD_RE` on the
  value corpus, 40000 fuzz cases, all 256 code units and every bad-unit
  position across the gate boundary).

### Measured
- Microbench (CPU-pinned, 6 ABBA rounds, fresh forked children,
  control-bracketed, calibration −0.0%): `:status` 11.55 → 6.71 ns/op
  (−41.9%), numeric content-length 12.56 → 8.00 (−36.3%), 4-unit values
  −37.9%, 8-unit −26.1%, 12-unit −18.0%; every case above the gate inside
  noise at −1.1…−0.3% (bench/micro/value-gate-abba.js,
  OPTIMIZATION.md item 129). The un-gated scan was rejected: on honestly
  measured dynamic values it loses above the ~17-unit crossover (+32.3% at
  64 units), and the shape the compiler can constant-fold (a module-level
  literal receiver) measures ~3× faster than any dynamic call site can
  reach — the bench builds values flat, runtime-built and rotating across
  variants so it never sits in that regime.
- Gates: paired ABBA over the same tree with `lib/headers.js` swapped, 3
  rounds per case, native arms as the drift sensor — h2lean stream 1.27 →
  1.22 µs/req and compat 4.30 → 4.42 µs/req, both inside the native drift
  band (native compat +1.5%), no regression visible at this scale, as
  expected for a ~10 ns/request micro win. Client paired ABBA, same harness
  process, only the tree swapped, 3 rounds per body: 0 B 2.9320 → 2.8928
  µs/req (−1.3%), 16 kB upload 10.1213 → 10.1104 (−0.1%) — both inside
  their 11-15% spreads.

## [0.27.13] - 2026-12-29

### Changed
- The HPACK Huffman encoder's split path and padding tail load their masks
  from small precomputed `Uint32Array`s (`MASK30`, `PAD8`) instead of
  evaluating `2 ** k` with a variable exponent (V8 does not fold it), and
  both Huffman decoders' FAST flush is an `if` instead of a `while` —
  `shift < 8` before the flush and FAST entries are ≤ 8 bits, so at most one
  octet completes. Byte output is identical in both directions (verified
  against the shipped codec on the corpus, 20000 fuzz cases and all 256
  octets per side).

### Measured
- Microbenches (CPU-pinned, 6 ABBA rounds, fresh forked children,
  control-bracketed): encode 66.63 → 56.97 ns/op hex32 (−14.5%), ascii
  −14.7%, short −54.4%, digits7 −8.1%, rare −35.1%, long −16.1%;
  calibration +0.0% (bench/micro/huff-encode-pad-abba.js). Decode
  96.69 → 93.44 ns/op hex32 (−3.4%), ascii −3.5%, short −1.2% inside
  noise, rare −24.7%, long −3.9%; calibration −0.0%
  (bench/micro/huff-decode-flush-abba.js, OPTIMIZATION.md items
  127/128).
- Paired ABBA over the same tree with `lib/hpack.js` swapped, one session,
  3 rounds per case, showcase flags, native arms as the drift sensor
  (µs/req cpuPerReq): stream 1.160 → 1.160 (+0.00%), compat 3.990 → 3.990
  (+0.00%) — inside intra-arm spread (1.3–4.3%). Client gate
  (bench/client/pool-abba.sh, same process, tree swapped): 0 B 2.6995 →
  2.6986 (−0.03%), 16 kB 9.4573 → 9.2992 (−1.7%, in favour of the change) —
  inside spread; the microbenches carry the effect.

## [0.27.12] - 2026-12-29

### Changed
- The compat response's `writeHead` emptiness check is an early-exit
  `for..in` over the null-prototype `_headers` map (guarded by
  `Object.hasOwn` for exactness if the private map is ever replaced)
  instead of building a `Object.keys()` array per call, and the trailers
  walk in `end()` is replaced by a `_trailersRecorded` boolean maintained
  by `setTrailer()`, the only writer to `_trailers`; no public path
  removes a recorded trailer. Wire bytes, event order and the
  `sendTrailers`/`wantTrailers` machinery are unchanged.

### Measured
- Microbenches (CPU-pinned, 6 ABBA rounds, fresh forked children,
  control-bracketed): writeHead emptiness 7.12 → 4.18 ns/op on the empty
  map (−41.4%, bytes/op 33.8 → 1.8) and 7.12 → 3.29 with four fields
  (−53.7%); trailer walk 5.31 → 2.84 ns/op empty (−46.5%) and 49.07 →
  2.85 with two trailers (−94.2%); calibrations −0.1%/+0.1%
  (bench/micro/writehead-emptiness.js and
  trailers-emptiness.js, OPTIMIZATION.md item 126).
- Paired ABBA over the same tree with the file swapped, one session, 3
  rounds per case, same flags as the showcase matrix, native arms as the
  drift sensor (µs/req cpuPerReq): stream 1.155 → 1.155 (+0.00%), compat
  3.975 → 3.990 (+0.38%) — both inside intra-arm spread (1.3–5.2%), as
  expected for ~7 ns saved against a ~4 µs hand; the microbenches carry
  the effect.

## [0.27.11] - 2026-12-29

### Changed
- The client session precomputes its default origin string once in the
  constructor (`_defaultOrigin`), and a request that supplies no `:scheme`,
  `:authority` or `host` returns it as-is instead of concatenating a fresh
  template per request. Overridden requests build the same string as before
  and stay on the old path. `_scheme` and `_authority` are assigned only in
  the constructor, so no invalidation is needed; RFC 8336 421 pruning from
  `originSet` is unchanged. Wire bytes and observable values are identical
  (test/client/client-authority-host-fill.test.js extended to pin the
  no-override origin).

### Measured
- Microbench (CPU-pinned, 6 ABBA rounds, fresh forked children,
  control-bracketed, calibration +0.0%): no-override origin 13.26 → 3.98
  ns/op (−70.0%), bytes/op 65.7 → 1.8; `:authority` override +1.3% and
  host-only +1.7%, both inside noise (bench/micro/
  client-origin.js, OPTIMIZATION.md item 125).
- Paired ABBA, one session, 3 rounds per body, same harness process, only
  the tree swapped (µs/req cpuPerReq, client arm): 0 B 2.7017 → 2.7031
  (+0.05%), 16 kB upload 9.3949 → 9.4014 (+0.07%) — inside spread, as
  expected for a ~9 ns saving against a ~2.7 µs hand; the microbench
  carries the effect.

## [0.27.10] - 2026-12-29

### Fixed
- The client's content memo keys and commits the request()-time snapshot of
  the headers map instead of the live caller map at send time. node
  v26.15.0 normalises request headers once in request()
  (internal/http2/core.js), so a mutation inside a deferred-send window —
  the pre-connect queue, or parking behind
  SETTINGS_MAX_CONCURRENT_STREAMS — cannot change what goes on the wire;
  h2lean keyed the memo against the caller's live map and could replay
  mutated content. The lookup runs at request() time against the snapshot
  list; the verdict travels to the send on the stream, so the send never
  reads the live map for memo purposes. A hit reuses the cached list and
  skips re-normalisation; frozen maps keep the identity-keyed path;
  MEMO_MISS_LIMIT auto-disable is unchanged. Found by a differential request-mutation probe and
  pinned by differential tests against a live node server for both
  deferred windows (test/client/client-request-memo-snapshot.test.js).
  The send also records the block bound on every memo commit and
  re-encode, not only on a miss: a replayed block carries the refusal
  bound instead of the commit's 0, so an oversized block still refuses at
  maxSendHeaderBlockLength when the committing request was abandoned
  before it ever sent.

## [0.27.9] - 2026-12-28

### Changed
- The compat request's `trailers` object and `rawTrailers` list are built on
  first read or first inbound trailer instead of per request. One plain-object
  identity across reads, case variants merging into it and the flat
  wire-order raw pair list are unchanged and pinned
  (test/compat-lazy-trailers.test.js,
  test/upstream/compat-serverrequest-trailers.test.js).

### Measured
- Microbench (CPU-pinned, paired arms, calibration identical): trailers pair
  25.2 → 11.4 ns per request (bench/micro/micro-p7-compat.js,
  OPTIMIZATION.md item 124).
- Paired ABBA over this and the previous release's changes combined, one
  session, 3 rounds per case (µs/req cpuPerReq, compat arm): 0 B 5.15 → 5.09
  (−1.2%, 3/6 pairs), resp 16 kB 9.68 → 9.71 (+0.35%, 1/6) — both inside
  spread, as expected for a ~100 ns combined saving against a ~5 µs hand;
  the microbenches carry the effect.

## [0.27.8] - 2026-12-28

### Changed
- The compat request's `_read()` no longer attaches the `'data'` listener
  once the stream has seen EOF with an empty buffer — no `'data'` can fire
  there, and the owed end rides the queued dispatch; a stream ended with
  queued chunks keeps the subscription, which is what drains them
  (test/compat-read-eof-nosubscribe.test.js).

### Measured
- Microbench (CPU-pinned, paired arms, calibration identical): dead
  'data' subscription 88 → 1.8 ns per `_read`
  (bench/micro/micro-p7-compat.js, OPTIMIZATION.md item 123). Direct
  `pause()`/`resume()` forwarding was located and not taken (item 123).
- The paired ABBA campaign over the compat arm covers this and the next
  release's change together; its numbers are recorded under 0.27.9.

## [0.27.7] - 2026-12-27

### Changed
- The client `request()` normalization runs one fused walk over the caller's
  field list instead of five linear passes (the method scan, three
  `list.includes` scans, the completed-list origin walk), and the missing
  pseudo-headers are pushed with fixed arguments; the array form prepends its
  completion block with backwards unshifts, without a scratch array. Origin
  semantics are unchanged and equal the fix above's
  (`:authority` ?? `host` ?? session, object form).

### Measured
- Microbench (CPU-pinned, 6 ABBA rounds, calibration +0.1%):
  object method+path 81.0 → 36.4 ns (−55%), object no-pseudos 94.7 → 37.4
  (−60.6%), object path-only 77.3 → 32.2 (−58.3%), array 99.6 → 78.0
  (−21.6%) (bench/micro/micro-p6-normalize.js, OPTIMIZATION.md item 122).
- Paired ABBA, one session, 3 rounds per case (µs/req cpuPerReq, client arm,
  unfrozen headers): 0 B 3.75 → 3.98 (+6.2%, inside spread), 16 kB
  12.24 → 11.71 (−4.3%, 5/6 pairs); freeze arm 0 B 3.55 → 3.25 (−8.5%,
  5/6), 16 kB 11.03 → 11.81 (+7.1%, inside spread) — the four hands
  disagree, so the whole-matrix verdict is inside noise; a second 10-pair
  campaign on the headers-only 0 B hand read 3.75 vs 3.76 (+0.2%). The
  normalize tail is ~50 ns of a ~3.7 µs/req hand (~1%), under the campaign
  resolution; the microbench carries the effect.

## [0.27.6] - 2026-12-27

### Fixed
- The client's object-form `request()` no longer fills `:authority` when the
  application supplied a `host` header: node's object path gates the fill on
  the caller supplying neither `:authority` nor `host`
  (internal/http2/util.js:731, getAuthority at :978), so a request shaped
  `{ ':path': '/', host: 'app.example:1' }` carries only `host` on the wire
  and its recorded origin is `http://app.example:1`. h2lean used to send a
  session-filled `:authority` alongside host — a wire-visible divergence,
  found by probe and pinned by differential tests against a live node server
  (test/client/client-authority-host-fill.test.js). The array form is
  unchanged: node's array path scans only pseudo names, so a host entry does
  not affect the fill there either.

## [0.27.5] - 2026-12-27

### Changed
- A compat response or client request built from the same reusable unfrozen
  headers object re-uses the previous response's parse result and, while the
  HPACK epoch and the date second still match, its encoded block: one memo
  cell per session remembers the last eligible unfrozen map by strict ordered
  key/value equality. Frozen maps keep the identity-keyed cache; four
  consecutive eligible misses disable the comparison for the session's life,
  so unique-per-response traffic keeps the old cost. Validation is unchanged
  and no caller object is cloned, frozen or wrapped
  (test/content-memo-headers.test.js, test/client/client-content-memo.test.js).

### Measured
- Microbench (CPU-pinned, 3 ABBA rounds in one session): memo-hit path
  122 ns/op against the full path's 224 ns/op over the same 3-field unfrozen
  map — a ~100 ns/op ceiling, ~2.3% of the compat 0 B hand, under the
  per-session spread (OPTIMIZATION.md item 121).
- Paired ABBA, one session, 3 rounds × 4 runs (µs/req cpuPerReq): compat
  0 B unfrozen 4.44 → 4.37 (+1.6%), compat 16 kB unfrozen 8.14 → 8.06
  (+1.0%), stream 0 B unfrozen 1.23 → 1.20 (+2.5%) — all inside spread;
  guards held (UNIQ +1.5%, FROZEN +4.5%, session drift). Client headers-only
  3.59 → 3.31 (+8.3%, 5/6 pairs) did not reproduce under a client-file-only
  attribution run (overlapping spreads) — no hand showed a win; the
  microbench carries the effect.

## [0.27.4] - 2026-12-27

### Changed
- A frozen `ServerResponse.writeHead(status, headers)` object now sends the
  response through a frozen view of the normalized header map, so the
  per-connection block cache hits on repeat responses instead of re-parsing
  and re-encoding the same block every time. The public map and every
  observable (`getHeader`, `getHeaders`, `getHeaderNames`, validation
  verdicts, wire bytes) are unchanged and pinned against live node v26.15.0
  (test/compat-frozen-writehead.test.js); unfrozen objects keep the old path.

### Measured
- Paired ABBA, one session, 3 rounds per case (µs/req cpuPerReq, compat arm
  with a frozen `writeHead` object): 0 B 4.67 → 4.49 (−3.9%), 16 kB
  8.525 → 8.17 (−4.2%); both inside the intra-arm spread (12.3% / 10.0% and
  5.0% / 6.4%), the 16 kB case with 6/6 ordered pairs favouring the change
  (OPTIMIZATION.md item 119).

## [0.27.3] - 2026-12-27

### Measured
- Paired ABBA, one session, 3 rounds per case (µs/req cpuPerReq, stream
  arm with unfrozen response headers): 0 B 2.125 → 1.940 (−8.7%), 16 kB
  5.085 → 5.085 (0.0%); both inside the intra-arm spread (12.2% / 10.6%).
  No observable surface change: the views keep the null prototype,
  insertion order and freeze semantics (bench/micro/nullproto-semantics.js,
  OPTIMIZATION.md item 118).

## [0.27.2] - 2026-12-27

### Changed
- A client request's HEAD handling is decided from the method resolved at
  `request()` time and stored on the stream, not from the `sentHeaders`
  view. Mutating an unfrozen headers object after `request()` no longer
  changes HEAD semantics on the wire — node v26.15.0 behaves this way
  (measured), so this removes a divergence rather than adding one
  (test/client/client-head-method-snapshot.test.js). The `sentHeaders`
  getter still builds the request view for applications that read it.

### Measured
- Paired ABBA, one session, 3 rounds per case (µs/req cpuPerReq, client
  arm): 0 B 3.754 → 3.398 (−9.5%), 16 kB 10.584 → 10.055 (−5.0%); both
  inside the intra-arm spread (24.5% / 6.3%) (OPTIMIZATION.md item 117).

## [0.27.1] - 2026-12-27

### Changed
- A compat response's `stream.sentHeaders` no longer pre-builds its view on
  every send: the compat header map cannot change after send (every public
  mutator refuses with `ERR_HTTP2_HEADERS_SENT`), so the view is folded
  lazily on first read from the same source. Observable only by writing the
  private `res._headers` after send; public behaviour, wire bytes and event
  order are unchanged, and stream API snapshots keep node parity
  (test/compat-sent-headers.test.js).

### Measured
- Paired ABBA, one session, 3 rounds per case (µs/req cpuPerReq, compat arm
  with a frozen `writeHead` object): 0 B 5.530 → 4.815 (−12.9%), 16 kB
  9.255 → 8.720 (−5.8%); both inside the intra-arm spread (13.0% / 9.1%),
  the 0 B case borderline with 11/12 ordered pairs favouring the change
  (OPTIMIZATION.md item 116).

## [0.27.0] - 2026-12-26

### Changed
- New session option `creditUpdateThreshold` (server and client, all four front
  doors): a multiplier of each live receive window in the range (0, 1]. The
  default `0.5` makes the inbound `WINDOW_UPDATE` cadence byte-identical to
  node v26.15.0 on both roles — alternating half-window pairs (32768/32767 at
  the default window, 64 updates per MiB), restoring the differential
  transcripts that share shapes with node. `1` opts into the coarser
  full-window cadence (one update per window, 34 per MiB) that was h2lean's
  default through 0.26.10; intermediate values emit at the matching fraction.
  The thresholds and increment caps are cached per window and recomputed only
  where a window changes (options start, settings ACK, `setLocalWindowSize`),
  so the emission path reads plain numbers. Validation: a non-number throws
  `ERR_INVALID_ARG_TYPE`, and 0, negative, > 1, NaN or Infinity throws
  `ERR_OUT_OF_RANGE` — node ignores unknown options, so this is a documented
  divergence (DIVERGENCES.md 48).

### Measured
- Paired ABBA against 0.26.10, one session, 3 rounds per case (µs/req
  cpuPerReq): client downloads at the new default 94–99% of 0.26.10 (inside
  noise — the node cadence costs nothing measurable here); with
  `creditUpdateThreshold: 1`, 91–97% (6–9% less CPU on 256 kB and 1 MB).
  Server matrix at the default: 7 of 8 cases inside noise; `plain-up128k`
  +16.6% outside noise, attributed to the doubled connection-level
  `WINDOW_UPDATE`s that node's cadence itself emits on uploads — node pays the
  same rule; `creditUpdateThreshold: 1` returns that case to the 0.26.10
  level (60.57 µs/req). Operators on low-RTT paths (reverse proxy, gRPC,
  microservices) can take `creditUpdateThreshold: 1` for both the CPU and the
  frame count (README, Advanced Tuning).

## [0.26.10] - 2026-12-25

### Changed
- The inbound flow-control credit machinery is shared between the server and the
  client sessions in `lib/Http2Session.js`: the consumption point
  (`_consume`), the connection-level release and the half-window cadence hook
  (`_creditGrant`) live on the base class, with the role differences kept as
  small hooks. No behavior change: wire, event order and state getters are
  pinned by the existing suite.

### Measured
- Paired ABBA against the pre-refactor commit, one session, 3 rounds per case
  (µs/req cpuPerReq, refactor over parent): client 16 kB −0.9%, 256 kB −4.1%,
  1 MB +1.2% (median paired ratio 0.99); server matrix 8 cases −3.7%…+0.9%.
  All inside noise.

## [0.26.9] - 2026-12-25

### Changed
- The client now returns inbound stream flow-control credit on consumption,
  matching node v26.15.0: unread response DATA no longer earns a stream
  `WINDOW_UPDATE`, so an unread body stalls the peer at the advertised window
  instead of buffering without limit. `maxSessionMemory` stays as the
  raised-window backstop that resets a flooded stream with
  `RST_STREAM(ENHANCE_YOUR_CALM)` (DIVERGENCES.md 48, 54; pinned in
  `test/client/client-credit.test.js`,
  `test/client/client-credit-backpressure.test.js` and
  `test/client/client-unread-budget.test.js`).
- The `WINDOW_UPDATE` increments are coarser than node's: one update with the
  full unannounced amount at a half-window crossing instead of node's
  alternating 32768/32767 pairs (34 vs 64 updates per MiB at the default
  window, connection credit preceding stream credit) — the accepted divergence
  in DIVERGENCES.md 48.

### Measured
- Formal paired ABBA against the HEAD baseline arm, one session, 3 rounds
  (µs/req cpuPerReq, tree over HEAD): 16 kB 10.768 → 10.841 (1.007),
  256 kB 109.359 → 111.322 (1.018), 1 MB 392.003 → 409.712 (1.045);
  spread 1.007–1.045, all inside noise.

## [0.26.8] - 2026-12-24

### Fixed

- Compat `res.writeHead()` now throws `TypeError: Cannot convert undefined or null to
  object` for a `null` headers argument, matching node's
  `} else if (typeof headers === 'object') {` guard with no null exemption
  (internal/http2/compat.js:787-788, measured against live node v26.15.0 with
  `tools/probe-writehead-null.js`). `undefined`, a number and an omitted
  argument still fall through. Pinned on both stacks in
  `test/upstream/compat-serverresponse-writehead-null.test.js`.

## [0.26.7] - 2026-12-24
### Changed
- The server session's three gone-sid memories (refused, dropped, ended) are fixed
  `Uint32Array` rings read through cursor counters instead of `Set`s; insert is slot
  arithmetic, the per-read-batch ended clear is a cursor reset instead of a fresh `Set`
  per batch, and ring overwrite at the cap keeps the same oldest-first retention the
  `Set` trim gave. Cap values (32/256) and all membership verdicts are unchanged
  (OPTIMIZATION.md item 115).

### Measured
- Isolated microbench of the ring representation (`bench/micro/set-vs-u32.js`, ABBA,
  medians over 4 rounds per arm, three runs; cursor-append-and-scan against the
  `new Set()` per-batch reset it replaces): append k=8 36.1 (36.10..36.17) vs 345.0
  (341.71..345.99) ns/op, k=256 960.6 vs 7068 ns/op; full read-turn reset+append+check
  add=8/check=8 92.3 vs 413.5 ns/op, add=32/check=32 307.1 vs 1252, add=256/check=64
  1296..1320 vs 7274..7294 ns/op. The recorded trade is lookup once a ring is full: a
  miss scans its slots — pure lookup k=256 m=16 1255 vs 124.5 ns/op (10x), and the
  adversarial deep-hit batch case 10.2 vs 7.4 µs/op. Recorded without a speed claim:
  ns/op microbench only, no end-to-end paired matrix yet (OPTIMIZATION.md item 115).

## [0.26.6] - 2026-12-24
### Changed
- The server session's per-request `listenerCount('stream')` check is a maintained
  `_streamEmit` boolean now, kept by `newListener`/`removeListener` hooks and re-armed
  by a `removeAllListeners` override; server sessions also seed their emit event names
  in the pre-shaped event map (OPTIMIZATION.md item 114).

### Measured
- Call-site ABBA in fresh children ×5 rounds (`bench/micro/stream-listener-flag.js`):
  `listenerCount('stream') > 0` 2.05 (2.03..2.22) against the boolean read 0.84
  (0.82..0.87) ns/op, ranges disjoint — ~1 ns per request, below end-to-end resolution;
  recorded without a speed claim.

## [0.26.5] - 2026-12-24
### Changed
- Request headers handed to a `'stream'` handler are built eagerly by the same field walk
  every other request path uses, not through the lazy Proxy; the Proxy build is gone and
  the `util.types.isProxy` divergence with it (OPTIMIZATION.md item 113).

### Measured
- Paired end-to-end server cpuPerReq (v26.15.0, ABBA in fresh children ×5 rounds, 6 client
  workers, eager against the shipped lazy build): a handler reading 1 header 7.633 → 6.841
  µs/req (−10.4%, ranges disjoint), reading 3 −10.0% (5/5 paired rounds), reading 8
  −11.8% (7.860 → 6.934, disjoint); the unread control moved +2.3% inside its own overlap.
  Micro background: lazy won unread 25 vs 119 ns and lost ~48 ns per read
  (`bench/micro/lazy-toobject.js`).

## [0.26.4] - 2026-12-23
### Measured
- `Http2ServerResponse.getHeaders()` enumerates its null-prototype map with `for...in`
  instead of `Object.keys()`, dropping the keys array per call (OPTIMIZATION.md item 112).
  Isolated: −34.9% per call (396.6 → 257.5 ns, ranges disjoint over 6 ABBA rounds;
  `bench/micro/keys-forin-nullproto.js`). `getHeaderNames()` keeps `Object.keys` —
  measured 2.7× faster there. Enumeration order and the null prototype of the result are
  unchanged and pinned by the upstream compat-headers tests.

## [0.26.3] - 2026-12-23
### Measured
- The two turn-scoped resets the server response path kept on ticks of their own -- the stream's
  empty-start bit and the compat `_writeBytes` turn window -- now reset at the top of the stream's
  coalesced afterWrite pass, one schedule per burst instead of a closure per empty-start write
  plus a tick per compat burst (OPTIMIZATION.md item 110). Isolated: −9.2% per empty-start
  `write('')`, −14.2% per four-write compat burst (`bench/micro/tick-fold-ab.js`, fresh child per
  arm, ABBA ×4, control-bracketed). Taken by maintainer decision: the paired end-to-end gates in
  one session (server matrix 16 cases ABBA ×4, client matrix) moved no case beyond noise
  adversely, and the drain-interleave wire shape the reordering could have moved is measured
  unchanged against node and pinned (`tools/probe-zero-write.js`, `test/drain-write-purge.test.js`).

## [0.26.2] - 2026-12-22
### Measured
- The inbound client response block no longer walks its fields twice: `_refuseHeaders()` returns
  the `:status` it already vouched for (0 on refusal and on trailer blocks), so the caller drops
  its second scan (OPTIMIZATION.md item 109). Isolated: −4.0 ns per ten-field response,
  −8.7 ns when `:status` is last (`bench/micro/m4-refuse-status-abba.js`, GC=1, ×5). Taken by
  maintainer decision — the paired client gate moved inside the same-arm spread both ways.

## [0.26.1] - 2026-12-22
### Measured
- The outbound response block no longer walks its fields twice: `writePrepared()` passes
  the cap and bound `prepare()` already computed into `encodeAt()`, and the direct encode
  paths use one merged pass (OPTIMIZATION.md item 107). Isolated: −3.0 ns per 5-field
  response block, −20.3 ns per 25-field block (`bench/micro/m7-capbound-abba.js`, GC=1,
  ABBA ×5). Taken by maintainer decision — the paired nofreeze gate read 1.034/1.043
  against a fully-overlapping 1.034 control, inside the harness noise.

## [0.26.0] - 2026-12-20
### Measured
- The plain `'stream'` request headers are built on first use (OPTIMIZATION.md item 49's
  continuation). A `'stream'` handler that never reads a header pays no
  `_toObject` build; a read builds the same object node builds eagerly, behind a forwarding
  Proxy whose visible surface is pinned in `test/lazy-stream-headers.test.js`. Measured
  paired: GET stream −11.4% cpuPerReq, ranges disjoint; compat and uploads unchanged.
  `util.types.isProxy` on the lazy argument is the one observed gap (DIVERGENCES.md 55).

## [0.25.0] - 2026-12-20
### Added
- `maxOutBatch` session option (server and client): the ceiling of the per-session outbound
  staging batch, default `MAX_OUT_BATCH` (256 KiB) so behaviour is unchanged unless the
  operator opts in. The ceiling bounds outbound staging retained while a peer stops reading;
  a larger value trades more worst-case held bytes for fewer wakeup/flush cycles on very
  large bodies. Values clamp to a floor of 16384 (one RFC 9113 max frame) so staging never
  degenerates below a frame; a frame larger than the ceiling still gets its own buffer. Default exported as `MAX_OUT_BATCH`.

## [0.24.47] - 2026-12-20
### Fixed
- The client's unread response body is bounded by `maxSessionMemory`. The client credits
  flow control on arrival (the no-partial-credit shape), so an untrusted server could park
  an unbounded flood in a readable the application never drains — measured, an 8 MiB
  response settled as `readableLength` 8388608 on a paused h2lean client while node's
  client holds the same body at 65535 (it keeps unread DATA in nghttp2's handle buffer and
  credits on consumption, so its window caps the retention). h2lean now charges the parked
  wire octets against the same `maxSessionMemory` budget the server enforces
  (`DEFAULT_MAX_SESSION_MEMORY` moved to `lib/Http2Session.js`, shared by both roles) and
  resets the flooded stream with `RST_STREAM(ENHANCE_YOUR_CALM)`, dropping its charge; the
  session and every other stream continue. The graceful-close shape of DIVERGENCES.md 54
  stays as documented — a consequence of the arrival credit, not a defect. Pinned on both
  arms in `test/client/client-unread-budget.test.js`.

## [0.24.46] - 2026-12-20
### Fixed
- The stream delivery gate added with the native `Readable` adoption fires again. Its guard
  sat on states that are legal delivery states (a fresh stream carries `kSync` from its
  constructor; a primed one keeps `kReading` set), so it never took its fast path in any real
  regime and chunks rode the native push/buffer/flow ladder. Three latent bugs it masked are
  fixed with it: a fresh stream no longer delivers with `kSync` left set (the flow-control
  transcript is clean again), the compat-aborted shape no longer emits its first `'data'`
  chunk twice, and `unshift()` inside the handler no longer loses bytes.
- Server uploads no longer pay that ladder in the resume-without-listener regime: the drain
  fast path drops the chunk and releases credit directly. Paired server matrix, one session,
  ABBA, host noise ±5–10%: 32 KB upload 16–18 us/req against ~21 on the previous tree and
  ~18 on the pre-adoption base; 0 B stream, compat, downloads and uploads sit at parity with
  the base tree. No end-to-end claim on 0 B: the difference is inside the noise.
- `_forceReadableEnd` delivers `'end'` directly (the `peerRstEndCloseNT` contour) instead of a
  full `read(0)` cycle on the hot unread-body teardown — the largest single head-only block on
  the 0 B GET matrix profile (~0.04 us/req).
### Measured
- Per-request dispatch boundaries take arity-shaped isolate helpers
  (`isolateEmit2`/`isolateEmit4`/`isolateCall1`, OPTIMIZATION.md item 103) instead of a
  capturing arrow, which allocated a JSFunction + context every call — 23–24 scavenges per
  200000 ops against 0 for the allocation-free shapes at the microbench granularity; the
  end-to-end server effect sits inside host noise.

## [0.24.45] - 2026-12-20
### Measured
- `Http2Session` and `Http2ServerResponse` now preseed their `_events` maps through
  `lib/utils.js` (OPTIMIZATION.md item 99), keeping the hot event map out of V8's
  dictionary mode. Streams already inherit the preseed from native `Readable`.
  Paired microbench, `MODE=eventshape`, N=200000, ABBA x5, `taskset -c 0-7`:
  extends-plain 0.2155 against extends-preshaped 0.2060 us/op (−0.0095, 5 of 5
  rounds same direction; one contaminated round makes the spread wider than the
  delta). Standalone probe in the same session (`bench/micro/event-shape-probe.js`):
  0.1394 → 0.1269 (−9%). Both sit below matrix resolution: no end-to-end claim.

## [0.24.44] - 2026-12-19
### Fixed
- A mixed `'readable'`+`'data'` consumer now sees the same `'data'` chunk boundaries on
  node v22/24 as on v26. A burst of DATA frames delivered in one session batch used to reach
  the consumer as one concatenated chunk on v22/24: native `read()` with no arguments has no
  buffer fast path there (`howMuchToRead` in `internal/streams/readable.js`, v22/v24 vs v26),
  so it returned every buffered chunk at once. `lib/Readable.js` now pins `n` to the first
  buffered chunk before delegating to native `read()`, matching v26's contour on every version.
  The gate/batching architecture and the accepted `'readable'`-count divergence
  (`DIVERGENCES.md` 51) are unchanged; only the chunk boundaries of `'data'` deliveries, which
  are not a licensed divergence, are corrected. Measured: the mixed matrix in
  `test/upstream/stream-readable-contract.test.js` before v22/v24
  `data:alphabravocharlie, alphabravocharlie` against node's chunk-by-chunk, after identical on
  v22/v24/v26. `test/ephemeral-buffers.test.js`'s paused-stream case now pins the total bytes
  because node's own `read()` boundaries differ by version (v22/24 concatenate, v26 does not);
  it passes on all three.

## [0.24.43] - 2026-12-19
### Fixed
- Application-listener throws at the remaining session emits are now isolated with the same
  `isolateAppCallback` boundary as the `'stream'`/`'request'` dispatch: `'ping'`,
  `'localSettings'`, `'remoteSettings'`, `'goaway'` and stream `'trailers'` on the server, and
  `'ping'`, `'localSettings'`, `'remoteSettings'`, `'altsvc'`, `'origin'`, pushed `'stream'` and
  `'goaway'` on the client. Before, a server listener throw killed the batch with
  `GOAWAY(ERR_HTTP2_SESSION_ERROR)`; a client listener throw surfaced as `uncaughtException` but
  aborted the read batch, losing the response frames that followed in the same write. After,
  both arms match node's measured contour: one `uncaughtException`, session survives, no GOAWAY
  from the throw, and later frames in the batch still deliver. Raw-socket probes, fresh process
  per case, node v26.15.0: server `'ping'` before `uce=0, goaway=1, peerAlive=false` → after
  `uce=1, goaway=0, peerAlive=true` (node `uce=1, goaway=0, peerAlive=true`); client `'ping'`
  before `response=false, data=[]` → after `response=true, data=[payload], end=1` (node identical).
  Server `'remoteSettings'` and client `'remoteSettings'` now emit once per SETTINGS like node
  (`uce=2` for two frames). The `'frameError'` emits are on app-code/deferred paths already
  covered by the `'stream'` wrapper or natural `uncaughtException`, so they are unchanged.
- Recorded `DIVERGENCES.md` entry 52: node's server never emits `'altsvc'` (nghttp2 excludes the
  server case) or `'origin'` from a raw peer; h2lean's server emits both and a listener throw
  there still ends the session. Left unwrapped because node has no contour to match.

## [0.24.42] - 2026-12-19
### Fixed
- Application-handler throws at the `'stream'`/`'request'` dispatch boundary are now isolated
  like the `'data'` delivery gate: the throw becomes one `uncaughtException` on a plain
  `process.nextTick`, the frame batch and session survive, later streams' handlers still run,
  and no GOAWAY is sent. Before, a throw in a `'stream'` handler killed the batch with
  `GOAWAY(ERR_HTTP2_SESSION_ERROR)` and the next stream's handler never ran; after, both arms
  match node's measured contour. Raw-socket probe, one segment with stream 1 throwing and
  stream 3 served, fresh process per case: node `handlerRan=2, uce=["HB"], goaway=null`,
  h2lean before `handlerRan=1, uce=[], goaway=ERR_HTTP2_SESSION_ERROR`, h2lean after
  `handlerRan=2, uce=["HB"], goaway=null`. The compat `(req, res)` handler path matches too
  (`handlerRan=2, uce=["CB"], goaway=null`, identical frame types `4,4,1,0,0` on both arms).
  The `'data'`-throw gate is unchanged: first/last chunk, node and h2lean both
  `uncaught=1, data=[one,two,three], end=2, close=2, goaway=0`. `DIVERGENCES.md` entry 50's
  h2lean section is now true (the app-callback dispatch is wired, not just the gate).
### Changed
- Recorded the mixed-consumer `'readable'`-event count as `DIVERGENCES.md` entry 51: node emits
  four times for three chunks (one per chunk plus EOF), h2lean twice (first park plus EOF),
  stable across 10 fresh processes per arm in both attachment orders at gap 0 and 5 ms. The
  chunks and their order are identical; the test pins the first event and the ordered chunks,
  not the count, so the matrix passes on both arms.

## [0.24.41] - 2026-12-19
### Changed
- Native `Readable` now drives the readable half on both stream roles. The hand-rolled pull
  surface (`read()`/`push()`/`pause()`/`resume()`/`setEncoding()`/`unshift()` and the per-role
  queue, getters and EOF pump) is removed; the inbound queue and all readable getters are the
  native `_readableState`, and the `#74` inspect shim is retired. `lib/Readable.js` keeps the
  session-delivery gate and the per-role credit hooks as a mixin on `Http2Stream.prototype`
  (no intermediate class). Credit returns when the application takes bytes: the server releases
  flow-control credit from the consumption hook and re-arms it on `resume()` so a paused compat
  reader still earns a half-window grant; the client keeps its arrival-based contract
  (`DIVERGENCES.md` 48). An app-handler throw is isolated at the emit boundary and rethrown on a
  plain `process.nextTick`: same event set and per-stream order as node, but the
  `uncaughtException` lands after the batch rather than interleaved between chunks — the timing
  shift is recorded in `DIVERGENCES.md` entry 50.
### Fixed
- A stream torn down with `CANCEL` or `NO_ERROR` and no reader replays the owed EOF before
  `close` on both roles (the read-side ownership contract in `AGENTS.md` §5): a premature socket
  close now reports `end` before `close` instead of dropping the body, and `close(0)` on an open
  POST body delivers the unread EOF. The client flushes a queued wire EOF synchronously before
  `_onRst` emits `aborted`, and marks `state.errored` on an errored destroy so a helper started
  after a short-circuit destroy rejects with the abort error instead of iterating a clean stream.
### Measured
- `bench/micro/readable-layer-cost.js` `MODE=gate`, one session, 5 ABBA rounds: mixin gate
  `_emitData` 0.0433 µs/op vs native `push()` 0.0426 µs/op, delta +0.0007 µs/op (x1.017) against
  a 0.10–0.13 µs/op spread — no measurable layer cost. `MODE=construct` mixin−direct +0.0091 µs
  and `MODE=attach` +0.0151 µs, both inside their own spread.
- Paired matrix `GC=1 sh bench/matrix.sh b-native-readable`, one round (not ABBA ≥3, so no
  performance verdict): h2lean/native `cpuPerReq` ratios 0.17–1.01 over 8 cases; `plain-down256k`
  1.012 (37.58 vs 37.14 µs) sits inside that case's own spread and the native arm's 8–13% drift.
  No regression visible at this resolution; a verdict needs the full paired rounds.
- Suites green: 1002 server + 166 client; lint clean; `node tools/mutate-guards.js --check`
  anchors=91 bad=0 (two server EOF anchors re-recorded for the moved `_forceReadableEnd` lines).

## [0.24.40] - 2026-12-19
### Fixed
- Server streams report `allowHalfOpen` as `true`, the value live node v26.15.0 reports on both
  server and client Http2Stream objects; h2lean's server carried `false` since the hand-rolled
  stream core. Surface-only in the current architecture: nothing in the library branches on the
  stream's `allowHalfOpen` (the wire-side close order was already node's), pinned by getter tests
  on both roles.

## [0.24.39] - 2026-12-19
### Changed
- `Http2Stream` now extends the native `Readable` instead of the legacy `Stream` base, so streams
  are `instanceof Readable` and carry a real `_readableState` (private `readableState.highWaterMark`
  assignment is accepted like node's, previously a recorded TypeError divergence). The pull surface
  stays hand-rolled in this first stage of the native-Readable adoption; `lib/Readable.js` holds the
  readable-side techniques as a mixin copied onto `Http2Stream.prototype` — measured against an
  intermediate-class shape, which cost +0.0228 µs on construction (x1.485) for the extra constructor
  frame; the mixin reads +0.0028 µs (inside the case's own spread) with an identical hidden class.
  The price that remains is the native state itself: construction 0.0205 → ~0.054 µs, attach parity
  with a direct native subclass (x1.001) — `bench/micro/readable-layer-cost.js`, paired in one session.

## [0.24.38] - 2026-12-18
### Fixed
- Inbound DATA the applications have not read is now counted against `maxSessionMemory`, and a session over the budget refuses new streams with `RST_STREAM(ENHANCE_YOUR_CALM)` (escalating to the session error after `maxSessionRejectedStreams` refusals, as before). This is node's documented contract for the option; measured on live node v26.15.0, node delivers neither half of it under pressure: a raw peer uploading unread past the budget gets no refusal for later streams (h2lean answers the refusal on the wire), and node keeps reading the socket and accepts DATA beyond the flow-control windows it itself advertised (4 MiB taken whole past 1 MiB windows at `maxSessionMemory: 1`, 11 MiB over the window at a 12 MiB upload; the same peer without pressure is killed with `GOAWAY(FLOW_CONTROL_ERROR)`), contradicting RFC 9113 §5.2.1 and node's own "stops reading from the socket" text — recorded in `DIVERGENCES.md` entry 49. The charge is the exact wire-octet count of the unread queue (`session._unreadBytes`), returned at every consumption shape and at stream close; application `push()` bytes are not counted. Pinned in `test/session-memory-unread-request.test.js`.
### Measured
- Paired matrix (`GC=1 sh bench/matrix.sh unread-charge`, both arms in one session): h2lean/native `cpuPerReq` ratios 0.138–1.024 over the 8 cases against the recorded 0.135–0.998 band; `plain-down256k` 1.024 against the recorded 0.998 is inside that case's own 5.5% spread and the native arm's 8–13% drift — no regression visible.

## [0.24.37] - 2026-12-17
### Fixed
- DATA on a stream id the client has no stream for now follows node's per-class verdicts instead of crediting the connection window uniformly: sid 0, never-promised even ids and odd ids above the highest opened are connection errors (`GOAWAY(PROTOCOL_ERROR)` with id-specific debug text), a half-closed(remote) stream still in the table answers `GOAWAY(STREAM_CLOSED)` with the stream error before its close, and ids the client used and retired (closed, reset, skipped at or below the highest opened) are discarded with the connection window credited, keeping later requests alive. Measured on live node v26.15.0 (`tools/probe-client-data-idle.js`, a fresh h2c connection per class); pinned differentially in `test/client/client-data-unknown-id.test.js`.

## [0.24.36] - 2026-12-17
### Changed
- Shape-cache block snapshots on both sessions now copy with `Buffer.allocUnsafe(len)` and `copyInto` instead of `Buffer.from(block)`, the item-18 idiom already wired into PING/GOAWAY payload copies. The cached octets stay owned copies and a header block split across reads still takes the `pieceConcat` branch. No wire, event-order or API change.

## [0.24.35] - 2026-12-17
### Changed
- Dead-code cleanup with no observable effect: removed the unused `trimPadding()` helper and its export from `lib/frames.js`. Padded DATA is handled on the receive path; no module under `lib/`, `test/`, `tools/` or `bench/` referenced the helper. No wire, event-order or public API change.

## [0.24.34] - 2026-12-17
### Changed
- Internal deduplication with no observable effect: the two copies of the parked-late-fatal delivery merged into one shared helper in `lib/Http2Stream.js` — the inline block `emitEndCloseNT` ran at its own close delivery and the server session's `emitLateFatalNT` fallback carrier (the plain-close case, where the delivery cannot report the parked error) — with the server session importing the helper for its `_fatalDataAfterEos` tick. The two bodies can no longer drift apart; the shared check skips `undefined` as well as `null`, a state the 0.24.33 slot initializer makes unreachable either way. No wire, event-order or API change.

## [0.24.33] - 2026-12-17
### Changed
- Internal deduplication with no observable effect: the late-fatal error slot `_fatalError` moved from the server stream's constructor into the shared `Http2Stream` base. `emitEndCloseNT` reads the slot for both roles, so its initializer now sits beside its reader and every stream carries one object shape from construction; the client stream previously left the field `undefined` until the first read, which the delivery's null/undefined check already absorbed, and the server session's `emitLateFatalNT` fallback is the slot's only other reader. No wire, event-order or API change.

## [0.24.32] - 2026-12-16
### Fixed
- The two session-level fatals of 0.24.28 now also match node's *event order* (measured on live node v26.15.0 against a raw peer; this was the one gap the 0.24.28 transcripts left, the remaining residue of the bodyless-status probe). A body past its `content-length` and `HEADERS|END_STREAM` followed by `DATA` without a promise now report `stream.error` → `stream.close` → `session.error`, where h2lean reported `session.error` first and delivered the stream error on a later tick. node's order comes from nghttp2 failing the stream before the session (`nghttp2_http.c:537-548` fails on the crossing octet, `nghttp2_session.c:5325` on the half-closed stream) and from node's JS layer reporting the session error only at the end of `SendPendingData` (`node_http2.cc:2174-2184` throws it when the internally sent GOAWAY is detected, after `closeSession` → `stream.destroy(error)` has destroyed the streams). The shared server `_fatal()` now defers its `error` emit to the same tick queue the stream events use — the same shape the public `destroy()` teardown path already used — the body-over-`content-length` site queues the stream error ahead of the fatal, and a fatal reaching a stream whose both halves closed in the same batch rides the queued close delivery between `end` and `close`. Every other fatal branch (frame-level, budget, flood, GOAWAY teardown) keeps its events and codes, only moved after its stream events like node's `closeSession` orders them. Pinned in order in `test/request-body-fatal-shapes.test.js`; codes, messages, `errno`, `rstCode` and wire frames are unchanged.

## [0.24.31] - 2026-12-16
### Fixed
- A 1xx response block that carries END_STREAM is now refused on client reception the way node refuses it: no event reaches the application, the stream errors with `ERR_HTTP2_STREAM_ERROR "Stream closed with error code NGHTTP2_PROTOCOL_ERROR"`, closes with `rstCode` 1, one `RST_STREAM(sid, PROTOCOL_ERROR)` leaves, and the session stays up. node treats every 1xx as still expecting a final response (`nghttp2_http.c`: `nghttp2_http_on_response_headers` sets `EXPECT_FINAL_RESPONSE` for 1xx, and `nghttp2_http_on_remote_end_stream` fails on that flag), so an END_STREAM there is a protocol error; h2lean used to deliver the block and end the stream cleanly. Measured on live node v26.15.0 against a raw peer with a bare `100`+END_STREAM and a `103`+`link`+END_STREAM; pinned in `test/client/client-1xx-refusal.test.js`.

## [0.24.30] - 2026-12-16
### Fixed
- A client response whose header block carries `:status 101` is now refused the way node refuses it: no `headers`/`continue`/`response`/`end` event reaches the application, the stream reports `ERR_HTTP2_STREAM_ERROR "Stream closed with error code NGHTTP2_PROTOCOL_ERROR"` and closes with `rstCode` 1, one `RST_STREAM(sid, PROTOCOL_ERROR)` goes out, and the session stays up. Measured on live node v26.15.0 against a raw HTTP/2 peer; the verdict belongs to nghttp2's `http_response_on_header`, which rejects 101 before any event on an HTTP/2 response (HTTP/2 has no upgrade path). h2lean used to accept the block as informational and answer the following 200 normally. Pinned in `test/client/client-1xx-refusal.test.js`.

## [0.24.29] - 2026-12-16
### Fixed
- A header block that a CONTINUATION frame finishes now reports the OR of every frame's flags, with END_STREAM taken only from the opening HEADERS frame, on the client's `headers`/`response`/`push` events and the server's `stream` event: node v26.15.0 measured against a raw peer reports 4 for `HEADERS(flags 0)+CONTINUATION(END_HEADERS)`, 12 when the HEADERS adds PADDED, 36/44 for the PRIORITY combinations, and masks an END_STREAM that only the CONTINUATION carries (RFC 9113 6.1/8.1). h2lean used to report only the opening HEADERS flags. The aggregate is folded in as each CONTINUATION completes — `_headerContinuationFlags()` in the shared session path plus the whole-frame CONTINUATION handlers of both roles; pinned in `test/client/client-1xx-event-order.test.js` (the code landed in `9dcd016`, the release bookkeeping was deferred to this heading).

## [0.24.28] - 2026-12-16
### Fixed
- Server-side inbound errors now match node's transcripts for three request shapes (measured on live node v26.15.0 against a raw peer, pinned in `test/request-body-fatal-shapes.test.js`). A body short of its `content-length` reports `ERR_HTTP2_STREAM_ERROR "Stream closed with error code NGHTTP2_PROTOCOL_ERROR"` before `close`; a body past the promise sends `GOAWAY(INTERNAL_ERROR)` with no debug data and `ERR_HTTP2_ERROR "Protocol error"` (`errno` -505) on both stream and session; `HEADERS|END_STREAM` followed by `DATA` in one write sends only `GOAWAY(STREAM_CLOSED)` with nghttp2's `"DATA: stream in half-closed(remote)"` debug, discards the staged answer and refusal, and reports the same `ERR_HTTP2_ERROR` on both objects with `rstCode=2`. Sources: `nghttp2_http.c:521-530,537-548`, `nghttp2_session.c:5325,5342-5354`, `node_http2.cc:1050-1077,1227-1279`, `internal/http2/core.js:912-915,2621`, `internal/http2/util.js:873-880`, `internal/errors.js:1346`. The `GOAWAY(INTERNAL_ERROR)` verdict pins in `test/inbound-limits.test.js` are unchanged; the closed-shape verdict now matches node's without the staged answer.

## [0.24.27] - 2026-12-16
### Fixed
- A client response with `:status` 204 now drops `content-length: 0` from the object handed to `'response'`, matching node (measured on live node v26.15.0 against a raw peer: 204 GET/HEAD with CL=0 and 204 without CL expose only `:status`, while 304 and 200 keep `content-length: '0'`). nghttp2_http.c:348-362 returns `NGHTTP2_ERR_REMOVE_HTTP_HEADER` for that one case; node's header callback never sees the field. Pinned in `test/client/client-204-headers.test.js`.

## [0.24.26] - 2026-12-16
### Fixed
- Informational 1xx responses now emit `continue` first and without arguments, and the `headers` event carries the frame flags and the flat field list as its third argument, matching node's `handleHeaderContinue` listener order (measured on live node v26.15.0; pinned in `test/client/client-1xx-event-order.test.js` for 100→200, repeated 100s and 100+DATA). Sending-side 1xx was already at parity.

## [0.24.25] - 2026-12-15
### Fixed
- `createSecureServer({ allowHTTP1: true })` now refuses invalid top-level HTTP/1 options with node's own codes and wording instead of silently accepting them. node's `Http2SecureServer` calls `storeHTTPOptions()` with `{ ...options, ...options.http1Options }` (`internal/http2/core.js`) on 24/26; h2lean's embedded fallback received only the deprecated class names and three timeouts. A 249-case probe against live node v26.15.0 found 3 remaining gaps — top-level `maxHeaderSize` `'abc'`/`-1` and `connectionsCheckingInterval` `'abc'` — and 12 further names `storeHTTPOptions()` reads (`IncomingMessage`, `ServerResponse`, `maxHeaderSize`, `optimizeEmptyRequests`, `insecureHTTPParser`, `httpValidation`, `keepAliveTimeoutBuffer`, `connectionsCheckingInterval`, `requireHostHeader`, `joinDuplicateHeaders`, `rejectNonStandardBodyWrites`, `shouldUpgradeCallback`). All 15 names now reach the embedded `http.Server` constructor, with `http1Options` still winning, so type/range errors and the `httpValidation`/`insecureHTTPParser` conflict come out of node's constructor verbatim — no hand-written validator. node's post-validation replacement of `shouldUpgradeCallback` with its `listenerCount('upgrade')` check is mirrored; the h2c path is untouched (`Http2Server` never calls `storeHTTPOptions()`). Differential pin: `test/allow-http1.test.js`; node 20/22 gated as in the timeout test.

## [0.24.24] - 2026-12-15
### Fixed
- The client now refuses a body on a bodyless response the way node does: `304` with any DATA, and `204` with `content-length: 0` or no promise plus DATA, end the session with `GOAWAY(INTERNAL_ERROR)`, `ERR_HTTP2_ERROR "Protocol error"` and `rstCode` 2, with no `data`/`end` delivered; a nonzero `content-length` on `204` is refused at HEADERS with `RST_STREAM(PROTOCOL_ERROR)` and `rstCode` 1 while the session lives. DATA on a non-final 1xx blocks gets the same session fatal. Measured on node v26.15.0 against a raw HTTP/2 peer: `nghttp2_http.c` `expect_response_body()` (line 100) excludes 1xx/204/304/HEAD, `nghttp2_http_on_response_headers()` (483-507) zeroes the expected length, and `nghttp2_http_on_data_chunk()` fails on the first DATA; node's `Http2Session::OnInvalidFrame` escalates `NGHTTP2_ERR_PROTO` into the session destroy, which sends GOAWAY code 2. h2lean used to deliver the body and close cleanly. The check sits on the client receive path (the sending half is unchecked on node too) and is pinned in `test/client/client-bodyless-body.test.js` on node 22/24/26.

## [0.24.23] - 2026-12-15
### Fixed
- `headersTimeout` and `requestTimeout` now reach the embedded HTTP/1 fallback of `createSecureServer({ allowHTTP1: true })`, whether set at creation, assigned later or supplied through `http1Options`. Measured on live node v26.15.0 with a 1234 ms deadline and a 100 ms checker tick: a stalled header block and a stalled body both drew `HTTP/1.1 408 Request Timeout` at ~1300 ms on node, while h2lean never answered in any configuration — including when the value had already landed on the embedded server through `http1Options`, because its http.Server check-loop never started (the handoff emits only `connection`, never `listening`). node's path is `storeHTTPOptions()` writing the fields onto the h2 server, `checkConnections()` reading them live on every `connectionsCheckingInterval`, and `ConnectionsList::Expired` swapping the two values so a lone `requestTimeout` assignment is governed by the default 60 s `headersTimeout` (measured: 408 at 60084 ms; at 1301 ms once both were lowered). h2lean now forwards the top-level values into the HTTP/1 options, proxies both fields onto the embedded server and arms/checks its connection timer from the h2 server's `listening`/`close`. node 22 ignores both fields on the fallback however they are set; h2lean follows the measured 24/26 behaviour on every major. Differential pin: `test/allow-http1.test.js`.

## [0.24.22] - 2026-12-15
### Fixed
- Validly ignored frames are no longer free: both sessions now charge deprecated PRIORITY frames and unknown extension types to a shared glitch bucket (burst 10000, 330 tokens per elapsed integer second, nghttp2 1.71's `session_update_glitch_ratelim`), ending the session with `GOAWAY(ENHANCE_YOUR_CALM)` and `ERR_HTTP2_ERROR "Protocol error"` (errno -505) when it empties. Measured on live node v26.15.0 with `tools/probe-glitch.js`: the 10001st discarded frame inside one clock second is fatal on both the server and the client session, with empty GOAWAY debug and `error` → `close`, and the earlier 10000 are silently ignored. h2lean stayed open after 12000 before the fix. Parity with node's nghttp2, not a new divergence (DIVERGENCES.md §45); the existing invalid-frame cap counts a different class of frame. Pinned in `test/glitch-limiter.test.js`.

## [0.24.21] - 2026-12-15
### Fixed
- Outbound `origin()`/`altsvc()` frames now respect the peer's `SETTINGS_MAX_FRAME_SIZE` (RFC 7540 §4.1). A list of 1366 ten-octet origins used to leave as one 16392-octet ORIGIN against the default 16384, which node's `nghttp2_submit_origin` rejects with a process abort; it now goes out as 16380 + 12, split at entry boundaries so a node client unions both frames (RFC 8336 §2.2). One ALTSVC record cannot be split (RFC 7838 §4), so one larger than the peer's frame size throws `ERR_HTTP2_ALTSVC_LENGTH` instead of aborting; an ORIGIN entry too large to stand alone throws `ERR_HTTP2_ORIGIN_LENGTH`. Measured before/after against a raw peer at 16380/16384/16392 and at 8000/8001 with the public `remoteSettings` field set white-box (RFC 9113 §6.5.2 forbids a wire value below 16384 on both stacks). CVE-2026-123828; decision and node abort recorded in DIVERGENCES.md §44 and SECURITY.md.

### Measured
- Paired BEFORE/AFTER matrix for the thirteen-fix batch: BEFORE = the tree at the last pre-batch commit, AFTER = the committed tree at this release (the test-only gate commit included), both measured in one session — `GC=1`, clients=64, threads=8, 8 s, `cpuPerReq`, 3 ABBA rounds (6 runs per h2lean tree, node:http2 v26.15.0 as the drift sensor in every round, 8 case pairs, failed=0 in all 192 measurements, READBODY=1 on the upload cases of both arms). All 8 cases parity — every paired AFTER−BEFORE median sits inside its own arm's spread: plain-stream +0.5% (spread 10.4%), plain-compat +2.5% (10.2%), plain-up32k +1.3% (11.0%), plain-up128k +1.5% (11.8%), plain-down32k +0.5% (6.3%), plain-down256k −1.4% (5.5%), tls-stream +3.4% (17.7%), tls-up32k +2.8% (7.0%); the native arm drifted up to 4.5% between the same slots, so the absolute deltas are not interpreted. A weak hint, not a result: the 6 plain-up128k pairs are five-times positive (+0.89 µs median) and tls-up32k +0.26 µs, both inside the spread. Position against node:http2 unchanged: h2lean/native `cpuPerReq` ratios 0.135–0.998 across the 8 cases (0.14–1.00 in the 0.24.7 measurement).

## [0.24.20] - 2026-12-15
### Changed
- The client now caps inbound RST_STREAM floods with the server's existing bucket semantics (burst 1000, rate 33/s; the 1001st reset is fatal with `GOAWAY(INTERNAL_ERROR)`, debug `RST_STREAM: too many resets in a short period`). Measured: node v26.15.0 accepts 3000 resets in 16 ms with no GOAWAY, error or close, so this is a deliberate divergence (DIVERGENCES.md §43) against the CVE-2023-44487 client-side class; the client's own resets do not charge the bucket, and a load-shedding peer under the burst keeps working.

## [0.24.19] - 2026-12-15
### Fixed
- A peer `RST_STREAM` in the same read batch now purges the answer that stream had already staged. node v26.15.0 emits no stream frames for a stream the peer reset before the send loop ran; h2lean let the staged HEADERS and DATA through after the RST (measured: HEADERS(1) + 30×1 KiB DATA echoed in the one write that carried the RST). The carve reuses the existing purge planners over the contiguous staging buffer; frames of other streams in the same batch are pinned to arrive.

## [0.24.18] - 2026-12-15
### Fixed
- A destroyed client session releases its idle timer: `destroy()` now reports `timeout` 0 with no live handle, as node's `closeSession()` does (`internal/http2/core.js` calls `session.setTimeout(0)` before the destroyed flag and removes the `timeout` listeners; the server half already did). Measured over 1000 create/destroy cycles: h2lean used to leave 1101 live 5000 ms timers and 9.05 KiB of heap per session where node v26.15.0 leaves 0 timers and 0.31 KiB — the ~2.5 KiB figure in the upstream issue is from the broken v22/v24 binaries; after the fix 0 timers and 0.66 KiB.

## [0.24.17] - 2026-12-15
### Changed
- Sub-frame `WINDOW_UPDATE` credit no longer wakes one DATA frame per octet (CVE-2019-9511, GHSA-89fc-749h-w2fj). Measured on live node v26.15.0 and h2lean: 100 credits of +1 against a 200000-octet answer produce 101 one-octet DATA frames on both stacks; nghttp2 has no lower floor, so h2lean now deliberately diverges (DIVERGENCES.md §42): credit below half the peer's `SETTINGS_MAX_FRAME_SIZE` accumulates and wakes on the shared clock, with a one-half-frame tail carve-out so small honest windows still finish; a client with a 16K window and 8K increments receives everything without stall. Only the wake moves — `_sendWin` and every octet sent still agree with the credit.

## [0.24.16] - 2026-12-15
### Fixed
- The content-length refusal now exempts the messages that carry no content by definition, each pinned by measurement against node v26.15.0: a HEAD response and a 304 with a promise end cleanly (`response`, `end`, `close rstCode` 0), a `content-length` on a 1xx block is refused before any informational event is emitted, and 204 is NOT exempt — a nonzero promise on a 204 is a stream PROTOCOL_ERROR on node too (the measurement, not the status class, decides the check).

## [0.24.15] - 2026-12-15
### Fixed
- A short response body is refused on the client like node's nghttp2: `RST_STREAM(PROTOCOL_ERROR)`, `ERR_HTTP2_STREAM_ERROR`, `close` with `rstCode` 1 and no `'end'`; `HEADERS` that promise a body and end the message on the spot never emit `'response'` (h2lean used to end the short stream cleanly — the promised length and the END_STREAM boundary disagreed and the receiver accepted it, the request-smuggling class). Measured against node v26.15.0 on both roles: the sending half is unchecked on either stack (a node server sends the same short answer with `rstCode` 0), so no outbound check was invented.

## [0.24.14] - 2026-12-15
### Changed
- Inbound PING/SETTINGS floods are capped on both roles at 1000 queued, not-yet-written ACKs — node's own guard is nghttp2's `NGHTTP2_DEFAULT_MAX_OBQ_FLOOD_ITEM = 1000`, so this is parity, not divergence. Measured on live node v26.15.0: a burst of 999 passes and is fully ACKed, the 1000th closes the session with `GOAWAY(INTERNAL_ERROR)` and `ERR_HTTP2_ERROR "Flooding was detected in this HTTP/2 session, and it must be closed"` (errno −904, empty debug); paced floods keep their full cadence (10000 frames, every one ACKed). h2lean used to ACK 50000 frames without any reaction — CVE-2019-9512/9514 class.

## [0.24.13] - 2026-12-15
### Fixed
- A synchronous `session.destroy()` inside an in-flight write batch no longer loses the final GOAWAY. Measured against node v26.15.0 on a 1 MiB answer destroyed in the same tick: HEADERS + 4 DATA (65535 octets) + `GOAWAY(last=1, code=0)`, no RST; h2lean staged that GOAWAY behind the batch and `_writePending()` purged it once `_open` went false. The destroy path now writes it straight to the socket, as `_fatal` already does; on a real transport the verdicts match. Upstream's synthetic held-write-callback shape keeps node's nghttp2 suppression against h2lean's delivery (DIVERGENCES.md §33 updated).

## [0.24.12] - 2026-12-15
### Changed
- The default `:authority` for an IPv6-literal URL is bracketed: `[::1]:<port>`, per RFC 9113 §8.3.1 (MUST) and RFC 3986 §3.2. Measured against live node v26.15.0, which sends `::1:<port>` unbracketed for the same URL — the divergence is deliberate (DIVERGENCES.md §41); an explicitly bracketed `servername` and IPv4 names are unchanged.

## [0.24.11] - 2026-12-15
### Fixed
- Late DATA on a completed, reset or never-opened stream id now credits the client's connection window (RFC 7540 §6.9: a receiver MUST account every flow-controlled frame). node v26.15.0 answers 70000 late octets on a completed stream with two `WINDOW_UPDATE(0, +32768)`; h2lean answered with none, so a peer could drain the connection window against dead ids and stall every live stream.

## [0.24.10] - 2026-12-15
### Fixed
- `server.keepAliveTimeout` assigned after `createServer`/`createSecureServer` now reaches the embedded HTTP/1 fallback server. Measured with `allowHTTP1`: h2lean carried 5000 / `Keep-Alive: timeout=5` and closed the idle socket at 6000 ms where node v26.15.0 carried 1234 / `timeout=1` / 2234 ms. A top-level creation-time value flows through too, with `http1Options` winning, matching node's `storeHTTPOptions()` merge; the property is proxied to the fallback server once, so a later assignment changes what HTTP/1 uses.

## [0.24.9] - 2026-12-15
### Fixed
- A `socket.destroy()` in the application's own `'secureConnection'` listener no longer attaches a session. h2lean used to serve every frame the peer had already buffered on the destroyed socket (2/2 and 3/3 requests measured) where node v26.15.0 serves none; the guard sits at the single attach point, so both the h2 and the other-ALPN branch are covered. Attaching to a socket the caller already destroyed (CVE-2026-144283).

## [0.24.8] - 2026-12-15
### Fixed
- An `ArrayBufferView` that is not a `Buffer` — an offset `Uint8Array`, a `DataView` — no longer breaks the write path: an unwrapped view ≥ 32 octets used to reach `src.copy()` in the frame writer and throw `TypeError: src.copy is not a function` from `req.write()` and `res.end()`, where node v26.15.0 rebases the view into a Buffer before queueing (`internal/streams/writable.js`, `writeOrBuffer()`; measured on both roles, 48 octets delivered in every node arm). One shared coercion helper on `lib/Http2Stream.js` covers both halves; pinned differentially for offset `Uint8Array`, `DataView` and `Uint16Array` (raw octets, not element values, on both stacks).

## [0.24.7] - 2026-12-13
### Changed
- Documentation close-out of the session refactor: the earlier "deliberately not a base class" decision on `lib/Http2Session.js` is revoked and the file is now the documented base class of both session state machines (`Http2Session extends EventEmitter`). The header comments of `Http2Session.js` and of both session files were rewritten to state the new arrangement — shared fields, the inbound frame-delivery path, the outbound write path and the peer-SETTINGS skeleton on the base; role-specific state and field order kept around `super()`; teardown, GOAWAY, flow-control credit and the divergent purge/window-update paths stay in the subclasses. `AGENTS.md` §4 layout entries and the §5 shape-cache reference were updated to match. Comment-only change in `lib/`; no code, wire or API change.

### Measured
- Paired before/after matrix, both trees in one session (BEFORE = the tree at the last pre-refactor commit, AFTER = the committed base class; `GC=1`, clients=64, threads=8, 8 s, `cpuPerReq`, 6 BEFORE/AFTER pairs with alternating arm order, `node:http2` as the drift sensor in every round; one pair excluded because the host's miner unit restarted mid-round and inflated both arms). All 8 cases parity, no regression beyond noise: median paired diff AFTER−BEFORE plain-stream 0.00%, plain-compat +2.2%, plain-up32k +0.5%, plain-up128k +0.9% (node drift +5.5%, arm spread 21.5%), plain-down32k +0.1%, plain-down256k +0.4%, tls-stream +0.9%, tls-up32k +5.8% — below that arm's own 10.4% spread and unstable in sign across pairs, so noise, not an effect of the refactor. Position against `node:http2` unchanged (h2lean/node `cpuPerReq` ratios 0.14–1.00 across the 8 cases; `plain-down256k` at parity with node).


### Changed
- Internal deduplication with no observable effect: the outbound write path and the peer-SETTINGS surface moved into the `Http2Session` base — `_frame`, `_need`, `_takeFromPool` (the client's inlined best-fit scan was verified bit-for-bit identical to the server helper's `largest:false` arm), `_commit`, `_flush`, `_writeBatch`/`_takeWriteBatch`, `_onWritten`, `_sendSettings`, `_allowFrame`, `_applySettings`, `_takeHdr`, `settings`, `setLocalWindowSize` and the shared `_checkSettingsCount`/`_validatePeerSetting` skeleton. Role differences are hooks with no per-frame allocation: the server's `_stagedEndStream`/`_stagedEndStreamStaged`/`_stagedCommitted` END_STREAM markers, `_firstFrameCheck`/`_frameTooLarge`, `_beforeWriteAgain`/`_afterWriteDrained` (marker release, stream release and the one-shot close gate), `_settingsSentTail`, `_checkSettingsCount`/`_validatePeerSetting`/`_afterSettings` (limits, error codes, value ranges and the state mirror), `_submitSettings` and `_localWindowTail`; the client's `_flushBodies` (deferred request bodies), `_afterWriteDrained`, `_settingsSentTail`, `_checkSettingsCount`/`_validatePeerSetting`/`_afterWindowDelta`/`_afterSettings` (ACK slot, value rules and stream restart), `_submitSettings` and `_localWindowTail`. `_sendSettings`'s two plain field writes were reordered onto the server's order: neither calls out, so no callback or ACK queue can observe it, and each half's tail stays role-specific. `_purgeQueued`, `_onWindowUpdate`, `_endBatch` and `_windowUpdate` stay in the subclasses: four or more interleaved role branches each (END_STREAM marker surgery, requeue purge, idle checks, flush thresholds and two different window strategies), where a hook-per-branch rewrite would have been less readable than the honest duplicate. No wire, event-order or API change; the mutation anchor for the server's boolean-setting guard was re-recorded on its new source and a mutation run confirmed the suite still catches it.

## [0.24.5] - 2026-12-13
### Changed
- Internal deduplication with no observable effect: the inbound frame-delivery path now lives in the `Http2Session` base — the socket-read parse loop (`_onData`), straddling-frame setup/feed/finish (`_startFragFrame`, `_feedFragPayload`, `_finishFragFrame`), whole DATA frames (`_onDataFrame`), HEADERS assembly (`_headersPrefix`, `_beginHeaders`, `_beginHeadersPieces`, `_finishHeaders`) and the two-line block wrappers (`_processHeaders`, `_processBlockPieces`). Role differences are hooks with no per-frame allocation: `_onSocketDataPrologue` (the server consumes the preface and touches its idle timer), `_dispatchFrame` and the two fragment overrides (the server's `_onFrameError` try/catch), `_fatalContinuation` (different CONTINUATION error text/code), `_priorityDependsOnSelf`/`_headerStart`/`_headerFlagsStart`/`_headerAccepted` (even-id check, recorded flags, reached-id marker), `_takeHeaderPush`/`_deliverHeaderBlock` (client PUSH_PROMISE and event flags) and `_dropEndedStream` (the client drops a request stream when its response ends). The stream halves now share the names `_deliverData` (client `_onData`, server `_recvData`) and `_endRead` (server `_remoteEnded`); both are role-specific methods over the same base, because the server's read EOF also runs compatibility auto-close and content-length checking. `_accountData` keeps its role-specific body but takes one signature `(sid, len, flags)` — the server ignores the third argument. The server's `_fatal` now returns false like the client's, which lets the shared guard lines use `return this._fatal(...)` on both halves; every caller of the server form previously discarded that result. `_handle`, `_allowFrame` and `_processBlock` stay in the subclasses: their frame sets, validation order and block verdicts are genuinely different. Mutation anchors for the moved guards were re-recorded on the shared source and checked caught.

## [0.24.4] - 2026-12-13
### Changed
- Internal deduplication with no observable effect: the cold-path session API both halves implemented verbatim moved into the `Http2Session` base — the `goawayCode`/`goawayLastStreamID` getters, `ping`, `setNextStreamID`, `setTimeout` and the shared `invalidSession()` error helper. Three role differences became hooks: `_pingQueued()` (the server flushes its staged batch at once, the client keeps its deferred flush), `_setNextStreamIdTail(id)` (the client moves `_nextSid`; the server also moves `state.nextStreamID` and `_nextPushSid`), and `_armIdleTimer`/`_clearIdleTimer` (a native handle on the client, the shared 499 ms clock on the server, whose `onIdleTimeout` and idle-stream refresh stay server-side). The timeout callback is now registered before arming on both halves: a timer cannot fire inside that synchronous call, so the client's listener order is unchanged while the server keeps node's `sessionOnTimeout` ahead of application listeners. Getter forms were checked over every value the decode paths store (null or a uint32): `0` is `NO_ERROR`, and `=== null ? 0 : v` agrees with `v || 0` there. The two `ERR_HTTP2_INVALID_SESSION` constructors were identical in code and message. `_onSocketError` and `_attachOrSubscribe` stayed in the subclasses: the shared reset guard is two lines, and the client tests the socket's connecting state while the server tests its own setup flag — different verdicts on an already-connected socket. No wire, event-order or API change; the mutation anchors for the moved guards were re-recorded on the base class.

## [0.24.3] - 2026-12-13
### Changed
- Internal deduplication with no observable effect: `Http2Session` is now a real base class (`extends EventEmitter`). The 67 initializer expressions both constructors shared — the socket binding, the tick/immediate routes, the settings and shape-cache state, the staging and pool fields, the `_frag*`/`_hdr*` frame-assembly fields, the ping queue — moved into its constructor, together with the 11 methods whose bodies were identical (`_addCustomEntries`, `_appendHdr`, `_appendHdrPieces`, `_purgeRefund`, `_recordInvalidFrame`, `_schedule`, `_toObject`, `ref`, `unref` and the `originSet`/`socket` getters) and `decodeShape` as a method. Both sessions extend it; role state initializes after `super()`. The HPACK codec pair stays per subclass (its table sizes read the role-adjusted `localSettings`), as do `_initOriginSet` (one line: proxy vs raw socket) and `_handle`. No wire, event-order or API change.

## [0.24.2] - 2026-12-13
### Changed
- Internal deduplication with no observable effect: the module-level limits and helpers both state machines still defined locally — the SETTINGS-entry and CONTINUATION caps (CVE-2020-11080, CVE-2024-28182), the outstanding-ping, staging-pool, invalid-frame and pending-SETTINGS-ACK defaults, the shared inbound decode scratch `FLAT`, the `kOwnedHead` mark and the staged-frame walk and purge planners (`walkStagedFrames`/`purgeableType`/`purgePlan`) — moved to `lib/Http2Session.js`, and the same-value alias constants (`MAX_PENDING_SETTINGS_ACK`, the literal invalid-frame and window defaults) unified onto one shared name each. A pure code move, definitions verified identical before the move; no wire, event-order or allocation change.

## [0.24.1] - 2026-12-13
### Changed
- The sessions' shared role-neutral helpers — the settings tables and defaults, the validators, the shape cache (`decodeShape`/`SHAPE_BLOCK`/`hashBlock`/`hashPieces`), the error/ping helpers and the socket proxy — moved to `lib/Http2Session.js`, imported by both state machines; the client session no longer requires the server session module. A pure code move, definitions verbatim, module-level slots still shared per process.

## [0.24.0] - 2026-12-13
### Added
- Opt-in `batchImmediates` on `createServer`, `createSecureServer` and `connect`. With `true`, the one `setImmediate` h2lean pays on — `Http2ServerStream._maybeAutoClose`'s `deferredAutoCloseNT` on an unread upload — runs through the process-wide batched pump of `lib/fast-immediate.js` (one real immediate per check phase instead of one per request), built with the same double-buffer, cursor-store, exception and release-when-idle mechanics as `lib/fast-tick.js`. It is independent of `batchNextTick`; `H2LEAN_BATCH_IMMEDIATES=1` fills in where the option is undefined and an explicit `false` wins. Every other immediate (error, cancellation, teardown and pool-release paths) stays native. The pump cannot preserve a foreign application `setImmediate`'s position between two of ours (it moves to the end of the coalesced generation), `AsyncLocalStorage` context into a deferred callback, or per-request turn boundaries — node already runs same-turn immediates back-to-back in one check phase, so only foreign interleaving is lost. Pinned under both modes in `test/batch-immediates.test.js`, which checks `finish` → `end` → `close` and exactly-once firing on auto-closing uploads.

### Measured
- Paired ABBA re-measurement on the committed shape (GC=1, clients=64, threads=8, 8 s, both arms re-measured on the same tree in one session, `cpuPerReq`, 4 rounds): plain 32 KiB upload 19.107 → 18.556 µs/req (−2.9%, median of paired diffs −0.780, 6/8 wins) — a small win. TLS 32 KiB upload 34.711 → 35.034 µs/req (+0.9%, 3/8 wins) — **the prototype's −3.3% TLS win did not reproduce**; the arm drifted 44.82–49.74 µs/req (~11%), so this is inside noise, not a regression claim. GET and 128 KiB upload cases are not sites the pump touches and stay at parity (prototype run: 1.048 → 1.035 and 60.605 → 61.293 µs/req, 3/6 each). A live frequency count put the routed site at exactly one immediate per upload request (126,071 calls for 126,071 served 32 KiB uploads) and zero on GET/compat cases; the pump drained generations of ~90 callbacks on that shape. Because the win is small and one transport did not reproduce it, the option stays opt-in.

## [0.23.15] - 2026-12-13
### Changed
- Internal deduplication with no observable effect: the role-neutral front half of both sessions' `_processBlock` — the shape bucket, hit verification and the decode into the shared `FlatList` — moved to `decodeShape` beside the no-allocation `SHAPE_BLOCK` result slots, the shared pool scan of `_need`/`_takeHdr` moved to `_takeFromPool`, and the shared half of `setEncoding` moved to `Http2Stream._setEncoding`. No wire, event-order or allocation change; the role-specific validation and delivery halves stayed in each session, where a shared callback would have cost a frame or closure per block.


## [0.23.14] - 2026-12-12
### Changed
- A repeated `content-encoding` field line on the wire now joins its copies with `", "` in wire order in the decoded headers object, in both directions, instead of delivering only the first copy. node dropped `HTTP2_HEADER_CONTENT_ENCODING` from `kSingleValueFields` in v26.14.0 (PR #67184, fixing #67151: Google Drive sends two `content-encoding` lines and the first-copy delivery left the second coding layer undecoded), and the reference v26.15.0 joins in every `strictSingleValueFields` mode — measured on live 22.24.0, 24.24.0, 26.13.1, 26.14.0 and 26.15.0, three byte-identical rounds per binary per direction (`tools/probe-ce-join.js`; the control field `age` keeps its first copy everywhere, and 26.13.1 keeps the first copy of `content-encoding`). h2lean follows the reference on every major: `content-encoding` left `SINGLE_VALUE_FIELDS` (`lib/headers.js`) and flows through the existing join in both `_toObject` readers. The earlier first-copy behavior was recorded as `DIVERGENCES.md` entry 41 and is now gone — the RFC 9110 §8.4/§5.3 list-field combination defines the joined value, so the CVE-2020-8287 first-copy rationale does not apply to this field; the dedup stays for the true single-value fields. Pinned version-independently in `test/upstream/content-encoding.test.js` and `test/upstream/util-headers-list.test.js`, with the node arms gated at the measured 26.13→26.14 boundary.

## [0.23.13] - 2026-12-12
### Changed
- A client `GOAWAY(NO_ERROR)` below the open ids now refuses the retired streams in ascending id order, uniform with the non-zero destroy's refusal. node's verdict is not monotonic across versions: newest-first on v22.24.0 and v26.13.1, ascending on v24.24.0, v26.14.0 and v26.15.0 (5/5 byte-identical rounds per binary across all 13 order-sensitive cases of the file — a verdict, not the GOAWAY-echo race; `onGoawayData` is byte-identical in the bundled core of 26.13.1 and 26.15.0, so the flip is below the JS layer). The reference v26.15.0 refuses ascending, so h2lean walks the stream map forward; the native pin is gated at the measured binaries only. No wire change — the refusal frames, codes and session state are identical, only the JS event order moves (`test/client/client-goaway-inbound.test.js`).

## [0.23.12] - 2026-12-12
### Changed
- An array-valued `content-encoding` in `request()`/`respond()` options is no longer refused: node v26.15.0 removed `HTTP2_HEADER_CONTENT_ENCODING` from `kSingleValueFields` (`internal/http2/util`), so the array travels as repeated field lines at every `strictSingleValueFields` setting (measured off live v26.15.0 against v22.24.0/v24.24.0, three runs per binary). h2lean's outbound refusal now uses `OUTBOUND_SINGLE_VALUE_FIELDS` (`lib/headers.js`), derived from the inbound set minus `content-encoding`. The inbound dedup is deliberately NOT weakened: a repeated `content-encoding` field line on the wire still delivers only its first copy, where node v26.15 joins the copies — a downstream HTTP/1.1 reader takes the first copy of a single-value field, and handing the application a value it never saw is the CVE-2020-8287 translation-desync class. Recorded as `DIVERGENCES.md` entry 41; the wire bytes are identical on both stacks, only the decoded field differs, and the divergence is pinned explicitly in `test/upstream/content-encoding.test.js` and `test/upstream/util-headers-list.test.js`. (The inbound half was reversed in 0.23.14 after the node change was confirmed deliberate — PR #67184, RFC 9110 §8.4/§5.3 — and entry 41 was removed.)

## [0.23.11] - 2026-12-12
### Changed
- A stream whose RST_STREAM was deferred to `'finish'` (a `close(NO_ERROR)` on a stream whose writable never finishes) now submits the owed reset when `destroy()` wins the race, instead of dropping it: node's `_destroy` has that explicit `STREAM_FLAGS_RST_DEFERRED` branch (`internal/http2/core.js:2594-2603`), and h2lean's `_destroy` now clears the flag and sends the reset with the destroy code. Measured 5/5 rounds on each of v22.24.0, v24.24.0 and v26.15.0 (1 MB body behind a 16384-octet window, `close(); destroy()`: four DATA frames then RST_STREAM(NO_ERROR) — h2lean previously sent no RST on any binary). Pinned in `test/upstream/server-close-destroy-queued-body.test.js`; no version gate needed, all three majors agree.

## [0.23.10] - 2026-12-12
### Changed
- A server session's `timeout` property reads 0 at `'close'` on every node version. node v26.15.0 reordered `closeSession` to clear the timeout before the destroyed flag is set (`internal/http2/core.js:1256-1267`), so the property reads 0 there, while v22.24.0/v24.24.0 still report 30000 (measured 5/5 rounds per binary, graceful and raw-socket arms); h2lean's `destroy()` now calls `setTimeout(0)` ahead of `destroyed = true` and follows the reference on every major. The native pins are gated at the measured 26.15 boundary (`test/upstream/session-timeout-cleared-on-close.test.js` and its raw-socket sibling). No wire change.

## [0.23.9] - 2026-12-12
### Changed
- The decoder's Huffman scratch buffer is one process-level buffer shared by every session instead of one 4096-octet `Buffer.allocUnsafe` per Decoder (per connection): a decode is synchronous, so no two decodes interleave and the sharing is race-free, and the deferred shrink is queued once for the process rather than once per session. Constructing a Decoder now allocates nothing (paired probe `bench/micro/scratch-shared-probe.js`, N fresh Decoders per tree: 0 array-buffer bytes on this tree against a per-Decoder allocation before, 3/3 rounds at N=2 000 and 20 000); the release-when-idle rule still returns an oversized scratch to 4096 one `setImmediate` later (`bench/micro/scratch-probe.js`). Decode cost unchanged (`bench/micro/probe-decode-flat.js` tree-vs-tree, 8 interleaved rounds, medians within each arm's spread). No wire or API change (`OPTIMIZATION.md` item 92).

## [0.23.8] - 2026-12-12
### Changed
- The buffer released from the inbound header block's assembly (`_hdr`, item 96) is now recycled through the session's buffer pool instead of dropped: the release-when-idle callback returns it (`MAX_STAGE_POOL`-bounded), the next block takes the largest buffer that fits (`_takeHdr` — the block's final size is unknown at take time, so the biggest buffer saves the growth copies; probe: zero allocations on the second block), and the staging path (`_need`) takes the smallest buffer that fits by the same scan, which keeps a returned 64 KiB assembly buffer from being consumed as an 8 KiB stage and no longer drops a too-small pop. The pool now serves both sides; its buffers are clean of socket claims by construction. Paired harness: CPU parity in both modes (identical ~64.5 against ~64.4 µs/req, unique ~281.6 against ~305.9, ranges overlap), per-session `hdrSum` stays 0 over 500 sessions. No wire or API change.

## [0.23.7] - 2026-12-12
### Changed
- The inbound header block's assembly buffer (`_hdr`) is released one `setImmediate` after a block finishes when it sits above the `STAGE_MIN` floor, instead of staying grown for the session's lifetime — the release-when-idle rule of `OPTIMIZATION.md` item 92, now applied to the accumulation buffer (item 96). A session that received one ~37.5 KB block held 65 536 octets until it died (measured 32 768 000 over 500 sessions); the release drops that to zero on the first idle turn, and the paired CPU harness shows parity (identical blocks 60.8–65.9 against 60.9–66.5 µs/req, unique 278.6–302.9 against 277.8–320.4). Mirrored on the client session, where PUSH_PROMISE blocks run through the same machinery. No wire or API change.

## [0.23.6] - 2026-12-12
### Changed
- The request/response shape cache's lookup hash is one walk for both block forms: a whole-arriving block is hashed through the same pieces walk as a split one (`hashBlock` over a one-view list) instead of a flat loop over the buffer, and the hashers' unsigned conversion moved into the loop-free `_shapeSlot` callers. A whole block's cache lookup used to cost ~3x a split block's (measured ~79–88 against ~27–31 µs for the same 37.5 KB block in the live server), which priced identical-block requests — the steady state of a keep-alive connection with constant cookies — at 85.8–94.8 against 63.8–68.9 µs/req; after the change, 59.2–67.7 against 64.8–70.9, and the engine's repeating deopt on the hashers' post-loop shift (17 eager deopts per 1500 requests) is gone. Cache keys are byte-identical: the callers convert, so no behavioural change (`OPTIMIZATION.md` item 95).

## [0.23.5] - 2026-12-12
### Changed
- The piece decoder's Huffman walk (`huffDecodePieces`) resolves up to eight bits per step through the same 8-bit-prefix `FAST` table as the contiguous decoder, keeping the trie only for codes longer than eight bits and the padding tail; it previously walked every bit through the trie with one cursor call per octet. A Huffman value inside a header block that a socket read split decodes ~1.7× faster on the wire-heavy shape; paired ABBA over one ~37.8 KB split block per request (N=4000, unique blocks, native drift meter) measures 294.9–316.6 against 364.3–390.3 µs/req, ranges disjoint (−20%), with no change on shape-cache hits (medians ~86 µs/req both arms). Equivalence pinned by the twin tests plus two new ones covering ten-bit codes at every padding width and agreement on a corrupted tail at every split (`OPTIMIZATION.md` item 94). No wire or API change.

## [0.23.4] - 2026-12-12
### Changed
- The client write queue holds chunk and callback as two entries of one array instead of a `[buf, cb]` pair object per `write()`. Queue depth is unchanged — it is a real multi-entry queue under backpressure (the pump stalls on window credit with `_pending` set). At 32 writes per request the pair-array removal cut the client's GC time in 20 of 20 paired runs with no overlap (216–305 → 67–104 ms per 6 s window); `cpuPerReq` stayed inside each arm's spread (`OPTIMIZATION.md` item 93).

## [0.23.3] - 2026-12-12
### Changed
- The client write queue's completion callback travels in a `_writeCbArg` slot served by one shared `_writeCbNT()` method instead of a fresh closure per chunk. Pairing pinned in `test/client/client-backpressure-callbacks.test.js`: an 8-octet stream window granted one DATA frame at a time, six queued writes, every callback fires exactly once in write order and the peer receives the exact body. Paired ABBA measured no CPU or GC win (1 KB `end()`-shaped: 3.736 vs 3.681 µs/req, GC 687.2 vs 685.8 ms per 6 s window; eight `write()` calls: 4.739 vs 4.734, GC 529.6 vs 529.0 ms) — kept on the item-37 precedent, no speed claim.

## [0.23.2] - 2026-12-12
### Changed
- `Decoder.str()` hands its result through module-level `SV`/`SP` slots instead of a `{ value, p }` object per literal, the shape `readInt()` already uses for `RI`/`RP`. The repo's own probe (`bench/micro/probe-decoder-str-slots.js`, base = pre-slots tree, both arms carrying the scratch rule, ABBA ×5) measures 2848.5 → 2556.5 ns/decode (−10.3%), 5 of 5 rounds in the slots' favour, on node v26.15.0 — the null result that reverted the slots (`OPTIMIZATION.md` item 89) does not reproduce on this node, and item 89 now carries both measurements.

## [0.23.1] - 2026-12-12
### Changed
- The decoder's Huffman scratch buffer is rebuilt at its initial 4096 octets one `setImmediate` after a literal grew it, instead of keeping the largest literal's size for the session's lifetime. A single ~1 MiB Huffman field value pinned ~1.05 MB per connection until the session closed; now it pins it only for the turn (`OPTIMIZATION.md` item 92, the release-when-idle rule of `lib/flat-list.js`). No wire or API change.

## [0.23.0] - 2026-12-12
### Added
- Opt-in `ephemeralBuffers` on the client (`connect()`). `true` allocates one 64 KiB slab per session; a positive integer allocates a slab of that size with `allocUnsafeSlow`; a caller-owned `Buffer` is used as-is and may be shared across sessions because parsing is synchronous. Streams receive views into the slab, valid only until the `data` callback returns — the next read on that session overwrites them. `req.borrowBuffers = false`, set synchronously before the first DATA, restores an `allocUnsafeSlow` copy before delivery for that stream. Split HEADERS blocks are copied before decoding, so header objects keep their lifetime. The default stays false and keeps node's buffer-lifetime contract. Invalid values throw `ERR_INVALID_ARG_VALUE` at `connect()`. Pinned in `test/client/client-ephemeral-buffers.test.js`.

### Changed
- A DATA frame whose payload straddles socket reads now delivers each read's slice to the application inside that read's callback on the client too, instead of holding the pieces until the frame completed. The first `data` event can arrive one batch earlier; END_STREAM still follows the last slice. The per-frame piece array (`_fragPieces`) is gone, so a peer sending a large body in tiny chunks no longer grows session-held memory. Chunks remain views of the socket read — no copy was added to the DATA path. Pinned in `test/client/client-split-data-immediate.test.js`.

### Fixed
- A split DATA frame arriving on a stream that was reset or destroyed between reads no longer dereferences a null stream. The frame's remaining payload is discarded, matching the whole-frame path. Pinned in `test/client/client-split-data-immediate.test.js`.

### Measured
- No paired CPU claim: the client change removes retained bytes and an allocation on the split-frame path, which the standard upload matrix (whole frames) does not exercise. Event order, body bytes and flow-control accounting are pinned differentially against node.

## [0.22.0] - 2026-12-11
### Added
- Opt-in `ephemeralBuffers` on the server (`createServer`, `createSecureServer`, `performServerHandshake`). `true` allocates one 64 KiB slab for the whole server; a positive integer allocates a slab of that size with `allocUnsafeSlow`; a caller-owned `Buffer` is used as-is, with no allocation. Every accepted connection reads into that one slab, so the option costs one buffer per server rather than one per connection. Streams receive views into it, valid only until the `data` callback returns — the next read on any connection overwrites them. `stream.borrowBuffers = false`, set synchronously in the `'stream'` handler before the first DATA, restores an `allocUnsafeSlow` copy before delivery for that stream. Split HEADERS blocks are copied before decoding, so header objects keep their lifetime. The default stays false and keeps node's buffer-lifetime contract; the client is unchanged. Invalid values throw `ERR_INVALID_ARG_VALUE` at server creation. Pinned in `test/ephemeral-buffers.test.js`.

### Measured
- Paired h2load A/B on node v26.15.0 (64 clients, 8 threads, 8 s, ABBA 3 rounds, `GC=1`, bodies read by both arms): `plain-up32k` 18.92 → 10.54 µs/req (−44%), `plain-up128k` 62.34 → 30.59 µs/req (−51%), `tls-up32k` 33.78 → 23.67 µs/req (−30%). GC time fell from 3.9% to 2.1%, 3.6% to 0.8% and 2.5% to 0.9%. Native drift stayed within ±8%, per-arm spread 6–30%, so the gains are outside noise. Sharing the slab costs no CPU against the earlier per-session version (default arm 19.29/60.76/34.62 → 18.92/62.34/33.78 µs; slab arm 10.55/30.57/23.93 → 10.54/30.59/23.67 µs) while cutting slab memory from one buffer per connection to one per server. Off by default because the borrowed view breaks node's buffer-lifetime contract.

## [0.21.10] - 2026-12-11
### Changed
- A DATA frame whose payload straddles socket reads now delivers each read's slice to the application inside that read's callback, instead of holding the pieces until the frame completed. The first `data` event can arrive one batch earlier; END_STREAM still follows the last slice. The per-frame piece array is gone, so a peer sending a large body in tiny chunks no longer grows session-held memory. Chunks remain views of the socket read — no copy was added to the DATA path.

### Fixed
- A zero-length HEADERS frame whose nine-byte header straddled two reads skipped the prefix validation the old piece dispatcher performed for an empty piece list, leaving `_hdrSid` at -1. The session answered GOAWAY(ENHANCE_YOUR_CALM) where node and the previous h2lean answered RST_STREAM(PROTOCOL_ERROR). Pinned against node in `test/split-data-immediate.test.js`.

### Measured
- No paired CPU claim: the change removes retained bytes and an allocation on the split-frame path, which the standard upload matrix (whole frames) does not exercise. Event order, body bytes and flow-control accounting are pinned differentially against node.

## [0.21.9] - 2026-12-10
### Fixed
- The server's `setLocalWindowSize` now validates its argument and checks for a
  destroyed session, matching the client and node's shared `Http2Session.prototype`
  (internal/http2/core.js:1442-1449). Non-numbers raise `ERR_INVALID_ARG_TYPE`,
  non-integers and values outside `[0, 0x7fffffff]` raise `ERR_OUT_OF_RANGE`, and a
  destroyed session raises `ERR_HTTP2_INVALID_SESSION`. The method now returns
  `undefined` on success as node does instead of `this`. Pinned in
  `test/upstream/server-setLocalWindowSize-validation.test.js` against the running
  node binary (eight invalid verdicts, the valid return and the destroyed-session
  error).

### Measured
- Raising the client connection window with `setLocalWindowSize(2 ** 20)` on
  `'connect'` cuts h2lean's median CPU per request on v26.15.0 from 123.060 to
  71.959 µs (1.71×, 4.3%/16.2% spread) on a 256 KiB body at 8×64 concurrency
  against nghttpd (4 MiB windows). The same change on `node:http2` was 110.851 →
  105.363 µs (1.05×), inside the 38.1% spread, so no node gain is claimed.
  Recorded as tuning advice in the README's Advanced Tuning section; the
  pre-`'connect'` node `TypeError` is a pre-existing divergence documented in
  DIVERGENCES.md entry 40.

## [0.21.8] - 2026-12-10
### Fixed
- `setLocalWindowSize` now grants the connection window instead of overwriting the
  live counter. On a raise both halves send one `WINDOW_UPDATE(0, size - available)`
  (measured on v26.14.0: 983041 for 2^20 from the 65535 default) and move the live
  window to the new size; h2lean sent nothing, so the release step became `size >> 1`
  (524288) against the peer's 65535 budget and a 256 KiB transfer stalled at 65535
  octets. On a decrease node leaves the live window at 65535 and moves only
  `effectiveLocalWindowSize`; h2lean overwrote it with 20, so the next 16 KiB DATA
  frame killed the session with `FLOW_CONTROL_ERROR`. The client keeps
  `availability = _connRecvWin - _connRecvUsed` by raising the size to `size + used`,
  so the getter and the release guard read the new size exactly. Pinned in
  `test/setlocal-window-grant.test.js` and `test/client/client-credit.test.js`.

### Measured
- Frame-logged live pairs on v26.14.0 (TCP proxy, 256 KiB transfers): after the fix
  both stacks complete all three scenarios (server raise, server decrease, client
  raise) and both send `WINDOW_UPDATE(0, 983041)` on a raise. Before the fix h2lean
  timed out on both raises and reported `ERR_HTTP2_SESSION_ERROR` on the decrease.
  No throughput claim is made: this fixes a stall, it does not move the default
  hot path.

## [0.21.7] - 2026-12-10
### Fixed
- A client connected with `settings.initialWindowSize` above 65535 no longer
  deadlocks the connection window. `_effectiveLocalWindowSize` was seeded from
  the stream window, so the connection-credit release step grew with the
  SETTINGS value while the peer's connection budget stayed at 65535: the third
  back-to-back 256 KiB download stalled at 114683 of 262144 octets, and
  `state.effectiveLocalWindowSize` reported the stream window where node reports
  the connection window (measured on v26.14.0: 65535 with a 1 MiB stream window,
  the `connectionWindowSize` value with that option). The seed is now the
  connection window and the stream release step scales with the advertised
  window — node's cadence, 0 stream WINDOW_UPDATEs per 256 KiB download at a
  1 MiB window where the pinned 32767 step sent ~3.6. The connection window's
  size is tracked apart from the unannounced share, and a release restores the
  availability instead of growing the size: `state.localWindowSize` is the
  availability, as on node (measured on v26.14.0 sample for sample across a
  256 KiB download), where the release used to inflate it monotonically past
  the window's size on every config including the default. The seed also drops
  the `min()` with the advertised stream window: SETTINGS_INITIAL_WINDOW_SIZE
  never touches the connection window (RFC 9113 6.9.2). Pinned in
  `test/client/client-credit.test.js` and `test/client/client-roundtrip.test.js`.

### Measured
- With the fix, one paired session (ABBA, 3 rounds, 8 connections × 64 streams,
  256 KiB downloads, 1 MiB stream window + 16 MiB connection window): h2lean
  56.7 µs/req (~20 400 req/s) against node:http2's 120.6 (~9 000); writes
  0.99 per request against node's 0.94, stream WINDOW_UPDATEs 0 against 0.
  Both arms re-measured in the same session; node's absolute figure drifted
  between sessions (91.0 in the earlier prototype session), so only the
  same-session ratio is quoted.

## [0.21.6] - 2026-12-08
### Fixed
- A large response body no longer trips a spurious server `timeout` while the peer is
  paused. `onIdleTimeout()`'s write-in-progress guard reads `_dataSentBytes`, but bytes sent
  from the queued body by `_release()` on WINDOW_UPDATE credit never advanced that counter:
  it froze at the first 65535-byte window while megabytes were still flowing. `_release()`
  now charges its DATA to the same counter as `sendData()`. Pinned in
  `test/upstream/timeout-large-write.test.js`; differential runs against `node:http2`
  measured one spurious timeout in 6/12 runs on v22 before the fix and none after.

## [0.21.5] - 2026-12-07
### Fixed
- A parent stream that ends with a body at or above the 4 KB owned-pair threshold and calls
  `pushStream()` in the same turn no longer loses its END_STREAM: the deferred frame's
  `{ pair: [head, body] }` form is requeued by reference, not as `undefined`, so the
  socket write no longer throws and the full DATA frame reaches the peer behind the
  PUSH_PROMISE, as on node. Pinned in `test/server-push.test.js`, together with the
  pre-existing order difference (node sends the pushed HEADERS before the parent's
  END_STREAM, h2lean after it).

## [0.21.4] - 2026-12-07
### Fixed
- A refused or destroyed server stream now has its queued outbound frames carved out of
  the staging queue at refuse/destroy time. The peer sees the refusal alone, as node does:
  no HEADERS staged by an open-time handler escapes ahead of `RST_STREAM(PROTOCOL_ERROR)`
  or the connection's `GOAWAY(INTERNAL_ERROR)`, and a response started and destroyed in the
  same turn no longer reaches the peer. The connection send window is refunded for dropped
  DATA. Measured with `tools/probe-inbound-limits.js` (cases M1, M1b, N1, N2, P6, P8, three
  runs each) and `tools/probe-zero-write.js`; the pins in `test/inbound-limits.test.js`
  and `test/response-start.test.js` now compare node's verdict. The divergence is gone
  from `DIVERGENCES.md`.

## [0.21.3] - 2026-12-07
### Changed
- `DIVERGENCES.md` now holds only gaps that are still open. The nine entries whose gaps were fixed (2's second GOAWAY, 4, 10, 11, 18, 26, 27, 30, 31) and the fixed paragraphs inside eight others are gone; the fixes stay recorded in this changelog and in git history. Entry 2 is rewritten around its two remaining gaps (the first GOAWAY's code and debug string, and the N−1 resets), entry 11's remaining caller-array difference moved to entry 34, and the two comments that pointed at entry 10 now point at entry 21. No behaviour change.

## [0.21.2] - 2026-12-07
### Fixed
- An unread request body stays open until the peer's END_STREAM or reset: answering and
  ending the response no longer cuts the read half off at the first flow-control window
  (a 100 MB unread POST and a 262144-byte pipe are delivered in full), a clean peer
  `RST_STREAM(NO_ERROR)` before END_STREAM runs node's both-halves teardown (`aborted`,
  `finish`, `end`, `close`, with `destroyed` false until the last), and the stream's
  `setTimeout()` is its own handle that refreshes while a body is parked on credit. The
  ~2000 `RST_STREAM(NO_ERROR)` the server used to send at socket close for live streams
  whose body never arrives are gone — node sends none.

## [0.21.1] - 2026-12-07
### Fixed
- Bodyless statuses 204, 205 and 304 (including a 304 started from a cancelled
  `statCheck`) end the stream inside `respond()`: their HEADERS carry END_STREAM and the
  stream closes without an application `end()`. A mid-body `close(NO_ERROR)` defers its
  RST_STREAM and a following `destroy()` cancels it, so the peer no longer sees
  `RST_STREAM(0)` beside the body; `close(8)` and a close before `end()` still reset.

## [0.21.0] - 2026-12-07
### Added
- The session option `lazySentHeaders` (default false = node parity; also accepted by
  `createSecureServer` and `performServerHandshake`). With the default, `respond()`
  snapshots an unfrozen object-form header map synchronously, so a later write to the
  caller's map is invisible in `sentHeaders`, as node does; an array and a frozen map keep
  the getter-time fold, and `lazySentHeaders: true` restores the old getter-time view for
  every form. The eager copy is not free: paired h2load A/B (64 clients, 8 threads, ABBA
  6 s rounds, `--uniq`) measured 1.60–1.72 µs/req lazy against 1.87–1.97 µs/req eager
  (+0.30 µs/req, +18%); the frozen path built zero views over 5.05 M responses
  (instrumented counter), so the cost lands only on the mutable shape it exists for.

## [0.20.3] - 2026-12-07
### Fixed
- A fatal client GOAWAY is the only goodbye: a refused preface or any other fatal inbound
  frame produces one GOAWAY and the socket teardown, where h2lean used to add its own
  terminal GOAWAY and a second `GOAWAY(2)` from `destroy()`. Graceful closes and explicit
  `goaway()` keep node's two GOAWAYs. node sends no RST_STREAM for the streams a fatal
  GOAWAY orphans; h2lean still sends N−1 — recorded, not fixed.

## [0.20.2] - 2026-12-06
### Fixed
- A paused compat request stops the peer's stream credit: `req.pause()`/`req.resume()`
  forward to the stream, so a paused request slows the peer instead of buffering to its
  high-water mark. h2lean still releases one whole connection `WINDOW_UPDATE` per read
  batch where node sends half-window steps — recorded in `DIVERGENCES.md`, not fixed.

## [0.20.1] - 2026-12-06
### Fixed
- A bodyless `end()` on a stream that never responded frames nothing — no 200 with an
  empty DATA/ES on the wire; a body of any length, including `''` and an empty Buffer,
  still counts as a write and starts the response.
- Local server-side errors on teardown: `destroy(code)` builds `ERR_HTTP2_SESSION_ERROR`
  for a non-zero numeric code, and stream teardown synthesizes `ERR_HTTP2_STREAM_ERROR`
  for every non-clean reset code except `NO_ERROR` and `CANCEL`.

## [0.20.0] - 2026-12-06
### Added
- The `'ready'` event on streams, emitted when the stream id is assigned: inside the server
  stream constructor, before the nextTick `'stream'` delivery, and on the client when a
  request made while the session is still connecting receives its id — node's order
  (measured: `client:connect(pending=true)` → `stream:ready(id=1, pending=true)` on both
  stacks).

## [0.19.25] - 2026-12-06
### Fixed
- A gracefully closing session whose last answer is still in flight now finishes when the
  write lands, instead of sitting closed-but-alive behind a peer that never answers the
  GOAWAY; `destroy()` on a closed session ends and resumes the socket, keeping the
  session's `'close'` behind the peer's answer.

## [0.19.24] - 2026-12-06
### Fixed
- `server.timeout` is an own enumerable data property initialized to 0 and written raw by
  `setTimeout()`, with no prototype getter — a fresh server no longer reads `undefined`.

## [0.19.23] - 2026-12-05
### Measured
- The `Decoder.str()` module slots from 0.19.21 are reverted. A re-run of the same real-decoder ABBA probe (`node bench/micro/probe-decoder-str-slots.js <slots-hpack.js> <object-hpack.js>`, 4096 fresh unique blocks, 200k decodes x5 interleaved rounds) on a confirmed-quiet CPU measured 819.2 against 819.3 ns/decode (+0.0%) and, in a second pass, 818.8 against 830.2 ns (+1.4% against the slots). The 0.19.21 numbers (~2950 -> ~2650 ns) were taken on a loaded host and do not reproduce: the allocation removal is real, but there is no measured speed win, so the slots are out and `str()` returns `{ value, p }` again. The probe stays committed as the instrument for this record. The client close-delivery changes of 0.19.21 (the `_tick` route and the direct `_trackClose` call) are parity and structure, not speed claims, and stay.
- The cumulative end-to-end position over these nine trees is recorded in OPTIMIZATION.md item 84: paired `GC=1 sh bench/matrix.sh`, 64 clients x 8 threads x 8 s, ABBA x3, baseline f1221fa against the fe4c4ba tree, both arms in one session. `cpuPerReq` ratio medians: `plain-stream` **−15.0%** [−14.7, −15.0, −15.7] (native +0.3%), `tls-stream` **−11.3%** [−17.1, −11.3, −3.4] (native −2.2%); compat, uploads, downloads and TLS upload are inside their spread (median deltas −4.3…+0.1%, native per-pair drift up to ±15%), with no consistent regression. Cumulative delta, not per-commit attribution.

## [0.19.22] - 2026-12-05
### Measured
- `respond()` shares frozen option bags on the cache-hit path instead of allocating them per call. Both `hdr.prepare()` and `sendHeadersAt()`/`_writeBlockAt()` only read `sendDate` from the bag, and nothing stores it, so the three shapes (`no options`, `sendDate: true`, `sendDate: false`) are module constants. Interleaved call-shaped microbench on the real `Http2ServerStream.respond()` with a frozen, already-cached block (50k ops x 8 rounds x 6 interleaved runs per arm): retained heap 32.1 -> 0.1 B/op with compat's three-field options, 5.0-5.6 -> 0.1 B/op with no options. Median 45.7 -> 45.4 ns/op and 48.5 -> 45.6 ns/op, with per-run spread up to 82 ns; the CPU difference is not claimed. The buffer-form `huffEncode` stays exported: `test/hpack.test.js` compares it against the live string encoder and uses it for the RFC vector, and `tools/probe-huff.js` generates well-formed encodings for the decoder differential, so it is the independent oracle rather than dead code. A comment in `lib/hpack.js` now says so.

## [0.19.21] - 2026-12-05
### Measured
- `Decoder.str()` now publishes its result in module-level slots (`STR_VALUE`, `STR_P`) instead of allocating `{ value, p }` for every literal name and value. Every caller reads both slots before the next call: `literal()` consumes the name before it decodes the value, and the piece-wise decoder uses the separate `PieceCursor.str()` result. Real-decoder ABBA microbench over 4096 fresh, unique eight-field-line blocks (literal-only encoding, no session shape cache; `node bench/micro/probe-decoder-str-slots.js`, 200k decodes x5 interleaved rounds): 2948.8 ns/decode before against 2649.1 ns after (-10.2%, 299.7 ns per block, 37.5 ns per field line; rounds 2909.0..2974.3 against 2590.9..2697.7). A second pass measured 2973.6 against 2659.2 ns (-10.6%). Outputs were compared field by field on all 4096 blocks. The paired end-to-end matrix is pending, so no end-to-end speed claim is made.
- The client's stream close delivery now uses the session's tick route (node's `process.nextTick` by default, the batched pump with `batchNextTick`), and the session's close bookkeeping is called from that delivery instead of subscribing one `'close'` listener per stream. The call sits before the application's listeners, which is where the subscription ran, so the observed order is unchanged. Six scenarios were probed on both stacks (`tools/probe-client-close-order.js`); no end-to-end matrix was run, so no speed claim is made.
- Client end+close merging was measured and rejected. On a live `node:http2` client the simple request, the abort and the server-sent reset emit `finish`, then `response`/body, then `end` and `close` in **separate** `process.nextTick` waves; a client `close(8)`, a `destroy()` and a POST reset emit `end` and `close` in the **same** wave (the close fence lands after both). h2lean reproduced all six orders and groupings before the change, so no merge was implemented; an unconditional merge would break the cases where node keeps the events in separate waves.

## [0.19.20] - 2026-12-05
### Measured
- `sendTrailers()` skips the `Object.assign` copy for the compat layer's own empty trailers map and records a fresh empty null-prototype literal instead. Interleaved ABBA microbench on the real method and the compat map shape (`node bench/micro/send-trailers-empty.js`, 300k ops, six rounds): 190.8 ns/op (min 190.0, max 197.7) through the old copy against 119.1 ns/op (118.1..121.9) through the literal; standalone `Object.assign` from the null-prototype source measured 196.1 against 106.0 ns/op for the literal. The earlier ~35 ns probe measured making an empty object, not assigning from a null-prototype map, which is the expensive half. `sentTrailers` stays a distinct, mutable, extensible object on every call as on node: a shared frozen empty would change observable identity and mutability, so it was rejected. The public entry point still uses `Object.assign`, preserving its copy of own enumerable symbol keys. The wire sequence and the recorded object are pinned against node; the paired matrix is pending, so no end-to-end speed claim is made.

## [0.19.19] - 2026-12-05
### Measured
- The server's gone/ended stream memories (`_refused`, `_dropped`, `_ended`) are Sets with a highest-recorded-id short-circuit, so a frame naming a fresh stream id skips membership entirely. Microbench with the histories full (1e6 ops, four ABBA rounds): the `Array.includes` pair measured 264.8 ns/op (2.3% spread) against `Set.has` at 15.1 ns (2.1%), and 14.7 ns (2.5%) with the short-circuit. Bounded oldest-first eviction and each history's reach are unchanged; the bound tests now inspect `.size`.
- A shape-cache hit compares header blocks with a length-gated manual loop (up to 32 octets) and native `Buffer.equals` above it. At the settled 13-octet request block: 11.35 against 54.78 ns/op; 32 octets: 31.07 against 63.15; 64 octets: 54.24 against 63.28; 128 octets: the native compare wins 61.79 against 100.82 (spreads under 0.5%). A four-octet FNV variant was measured and rejected: on this binary the byte-wise hash takes 11.66/29.55/116.54 ns at 13/32/128 octets against a word-at-a-time hash's 32.94/35.78/118.05 (spread up to 14.2%), and a value-preserving four-imul stride is slower still. Hash values are unchanged.
- `hpack.plan()` caches the name half of a literal per encoder, bounded at 1024 names and cleared by `touch()` with the other table-scoped caches. Real-code ABBA (2e6 ops, three reps per process): cold literals with unique non-static names 79.94/86.90 to 74.47/77.06 ns/op, mixed static/non-static 72.99/70.48 to 67.03/66.80, full `write()` with unique names 110.20/112.89 to 106.16/104.79. The plan cache is read-only with respect to the response-block cache, the inbound shape cache and `VALID_NAMES`. The paired matrix is pending, so no end-to-end speed claim is made.

## [0.19.18] - 2026-12-05
### Measured
- Client `request()` now reuses the normalised header list and stream origin when an earlier call passed the same frozen headers object whose fields are all primitives (frozen arrays of primitive pairs included). Per-call options — `endStream`, `waitForTrailers` and `signal` — are still read from each call. A frozen object holding nested values, or a `sensitiveHeaders` array, is re-normalised: freezing the owner does not freeze the nested value that `String()` reads. The wire bytes are unchanged — the request-block cache and its epoch/`onceCount` guard still govern byte replay. The paired matrix measurement is pending, so no speed claim is made.

## [0.19.17] - 2026-12-05
### Fixed
- The client now refuses a HEADERS frame whose PRIORITY section is truncated (fewer than 5 octets, with or without padding) with `GOAWAY(FRAME_SIZE_ERROR)`, matching the server's existing check (`lib/server/Http2ServerSession.js` `_headersPrefix`). Measured against a live node v26.14.0 server: payload 0, 1, 3 and 4 give GOAWAY code 6 with no RST_STREAM, exactly 5 octets leave an empty block that is a stream error, and 6 gives GOAWAY(COMPRESSION_ERROR); RFC 9113 §6.2 requires the connection error for a frame too small to contain mandatory frame data that carries a field block. The whole-frame and split-frame client paths both apply the check; before it the split path could start its block cursor past the last received octet.

## [0.19.16] - 2026-12-05
### Measured
- Frame dispatch now reads the four result fields of `readHeader` from a plain-property mirror instead of calling the `FH_*` getters on `module.exports` once per field, and `readHeader`/`writeHeader` move the stream-id octets with indexed byte stores instead of `Buffer.readUInt32BE`/`writeUInt32BE`. The wire bytes and the `FH_*` getters are unchanged; a random and boundary round-trip over stream ids 0..0xffffffff and lengths 0..0xffffff passed 200,028 checks. The paired matrix measurement is pending, so no speed claim is made.

## [0.19.15] - 2026-12-05
### Fixed
- A reused non-frozen headers object passed to client `request()` replayed its first HPACK encoding forever, so a mutation between two requests sent the old field values to the server. The client now applies the server's block-cache rule (`lib/headers.js`): only a frozen object whose encode leaves both the dynamic-table epoch and `onceCount` unchanged is cached, and a previously cached entry is deleted when the encode is unsettled. Wire probe, same frozen object: 220, 209, 22, 22, 22 octets written per request with the guard versus 220, 211, 211, 211, 211, 211 before (the old cache pinned a 202-octet literal block forever; the settled cached block is 13 octets).

## [0.19.14] - 2026-12-04
### Fixed
- Server `sendTrailers()` pseudo-header refusal, client `maxOutstandingPings`, stream-id exhaustion, `maxHeaderListPairs` and trailer validation, server `maxSettings`, custom compat request/response subclasses, unsolicited PING ACKs, half-window flow-control grants and the pre-ACK receive-window seed now match node v26.12.1. Every verdict was read from node's bundled source or measured on a live binary in the same session.
- `maxSessionMemory` charges the JS bytes the session actually holds — HPACK scratch, split-frame scratch, staging, header assembly and parked bodies — through an O(1) getter instead of calibrating a `sizeof(Http2Stream)` proxy. The deviation from node's C++ accounting is recorded in `DIVERGENCES.md` §23 and `SECURITY.md`.
- Reused and skipped stream ids again follow RFC 9113 §5.1.1 with GOAWAY(PROTOCOL_ERROR) instead of copying node's silence, which may be a bug fixed in a later node version. `AGENTS.md` §2 now requires a maintainer decision before copying an RFC violation or a potential vulnerability (`DIVERGENCES.md` §24).
### Measured
- Paired before/after hot path for the `maxSessionMemory` accounting change (GC=1, 64 clients x 8 threads, 8 s, ABBA x3, `cpuPerReq`, trees differing only in the memory code): stream 1.180 -> 1.195 us/req (spreads 2.5%/12.6%), compat 4.815 -> 4.805 (1.9%/2.1%); native drift 7.14-7.65 and 11.56-11.85. Both differences are inside the arms' spread; no speed claim. `OPTIMIZATION.md` item 74.
## [0.19.13] - 2026-12-03
### Fixed
- **Eleven `node:http2` gaps found while porting upstream tests are closed, and their `DIVERGENCES.md` entries are gone.** Every verdict was read from node v26.12.1's bundled source or measured against a live node server/client in the same session. Two more entries were removed because they no longer reproduce on the live binary, not because code changed for them.
  - `getUnpackedSettings()` indexes typed arrays by element, as node's `readUInt16BE`/`readUInt32BE` on the view does; a `Uint16Array` no longer reads the same bytes as a `Uint8Array`.
  - Encode-time failures use node's error classes, codes and messages (`ERR_HTTP2_INVALID_PSEUDOHEADER`, `ERR_HTTP2_STATUS_101`, `ERR_HTTP2_INVALID_INFO_STATUS`, `ERR_INVALID_HTTP_TOKEN`) on both the server and the client. The client no longer exposes `additionalHeaders`; the server's `'stream'` third argument is the raw HEADERS flags.
  - An inbound GOAWAY with an odd last stream id is refused as node's C layer refuses it (even ids, including ones above the highest received, are accepted). `goaway()` accepts Buffer/TypedArray/DataView opaque data and substitutes the highest received stream id for a non-positive last id, keeping the older string form.
  - The client honours `maxSessionInvalidFrames`: zero-length DATA without END_STREAM counts against the session-lifetime budget (default 1000, trip on the (limit+2)-th counted frame) with node's error code, message and GOAWAY(INTERNAL_ERROR).
  - The client write pump is flat: a trampoline replaces the recursion that overflowed the stack at ~1700 small writes, and `write()` answers node's high-water-mark backpressure signal instead of reporting false for every queued chunk.
  - A burst of requests now puts every HEADERS on the wire before any body DATA, matching node's frame order, so a peer advertising `SETTINGS_MAX_CONCURRENT_STREAMS=1` refuses the second stream instead of dispatching a second handler.
  - The parked-body ceiling follows `maxSessionMemory` (10 decimal MB by default), the same budget nghttp2 charges for queued outbound bytes, instead of a fixed 8 MiB. A 100 x 139837-byte response run now delivers every body on all four client/server pairs; the DoS guard remains and callers can still lower it. `SECURITY.md` records the new bound.
- The affected upstream ports now assert node's transcript on all four library pairs instead of pinning a `KNOWN DIVERGENCE` for h2lean.

### Measured
- Paired ABBA matrices against the frozen `e9ac993` worktree, three samples per tree per case in one session (base/current/current/base/base/current), `cpuPerReq` in µs/req; the native arm is the drift sensor. Within-arm spreads were 0.3–4.4% on the server matrix and 0.8–5.3% on the client matrix.
  - Server showcase, h2lean stream / baseline: 0 B **1.500 → 1.500**, 16 kB **3.880 → 3.880**, 256 kB **36.530 → 38.280**. node:http2 stream moved **7.320 → 7.290**, **12.490 → 12.360**, **36.260 → 38.000** over the same runs; the 256 kB rise is shared drift, not a change attributable to h2lean. Compat: **5.010 → 5.020**, **8.080 → 8.040**, **40.100 → 42.520** against node's **11.070 → 11.160**, **13.910 → 14.020**, **39.700 → 41.630**.
  - Client matrix, h2lean / baseline: 0 B **3.276 → 3.261**, 16 kB **11.041 → 11.042**, 256 kB **164.030 → 166.862**. node client: **9.901 → 9.867**, **17.977 → 17.982**, **106.484 → 105.484**. Every case is inside its spread; no win or regression is claimed for the client pump or HEADERS ordering changes.

## [0.19.12] - 2026-12-03
### Fixed
- **Three `node:http2` surface gaps found while porting the first fifty upstream tests are closed, and their `DIVERGENCES.md` entries are gone.** Every verdict was read from node v26.12.1's bundled `internal/http2/core.js` or measured against a live binary in the same session; no performance claim is made — these are parity fixes, not matrix cases.
  - `createServer()` / `createSecureServer()` now validate the option bag, `options.settings` and `maxSessionInvalidFrames` / `maxSessionRejectedStreams` synchronously the way node's `initializeOptions` does: `TypeError`/`ERR_INVALID_ARG_TYPE` and `RangeError`/`ERR_OUT_OF_RANGE` with node's parameter names and ranges. Node 22 reported bare option names; from 24 on it uses `options.<name>`; h2lean keeps the pinned v26 wording on every major (`test/node-version.js`).
  - `stream.additionalHeaders()` now throws `ERR_HTTP2_HEADERS_AFTER_RESPOND` once a final block has been sent, so no extra HEADERS reaches the peer and the node client still receives the whole final body.
  - `http2.connect()` derives `:authority` from an explicit `options.servername` or the host, as node's `kAuthority` derivation does. TLS SNI defaulting stays on the private options copy, so SNI behaviour is unchanged.
- Four older upstream ports whose node verdict moves on 22/24 (`compat-write-early-hints-invalid-header`, `compat-write-information`, `connection-window-size-option`, `content-encoding`) now pin the measured per-major value instead of pinning v26 on all three. h2lean's expectations are unchanged and no case needed skipping; the full suites are green on 22, 24 and 26.

### Added
- The first fifty entries of the upstream HTTP/2 test list are represented in `test/upstream/`: 35 new differential ports (62 tests); four scenarios were already covered and eleven node-internal-only cases are skipped (`NODE_DEBUG` output, nghttp2 binding errors and C++ memory accounting). The gaps still open are recorded in `DIVERGENCES.md` entries 23–33.

## [0.19.11] - 2026-12-03
### Fixed
- A client `rawHeaders` ownership bug is fixed: on a decode miss the shape-cache snapshot and the stream's field list were the same array, so mutating one response's raw fields poisoned every later response of that shape. They are now separate; a differential test pins node's per-response ownership. A listener-gated (lazy) copy was measured and rejected — `listenerCount` costs more than the small-array slice it would save, and a paired matrix showed no CPU change.

### Measured
- Client matrix (h2lean/native `cpuPerReq`): 0 B **0.306 → 0.332**, 16 kB **0.595 → 0.603**, 256 kB **1.634 → 1.668** in a three-round pass; the 0 B difference was first reported as a regression from copying the shape-cached flat header array per response, but a five-round pass did not reproduce it (**0.316 → 0.323**, spread up to 16.8%), so the attribution is not established and no regression is claimed. The copy is kept because sharing the cached array would let a later response mutate an earlier event's fields, which node never does; a listener-gated variant was measured and rejected. Both are recorded in `OPTIMIZATION.md` item 73.

## [0.19.10] - 2026-12-02
### Fixed
- **Twelve `node:http2` surface gaps found while porting the first forty upstream tests are closed, and their `DIVERGENCES.md` entries are gone.** The remaining entry is the deliberately unimplemented Writable base of the compat response stream, a measured cost trade. Every verdict was read out of node's bundled source or measured against a live v26.12.1 server/client in the same session; the differential ports now assert the same transcript on both stacks instead of pinning two different ones.
  - `connectionWindowSize` now seeds the connection **receive** window and is validated like node's `validateInt32` (1…2147483647): wrong types raise `ERR_INVALID_ARG_TYPE`, non-integers and out-of-range values `ERR_OUT_OF_RANGE`, with node's messages. A session start WINDOW_UPDATE raises the live window by the option minus 65535, and the credit step follows the effective connection window. The send window keeps its default.
  - The compat header path shares one node-shaped `assertValidHeader` across `setHeader`, `appendHeader`, `setTrailer` and `writeEarlyHints`: empty names, pseudo-headers and null/undefined values are refused with node's `TypeError` codes and messages, and a post-`finish` mutation throws `ERR_HTTP2_HEADERS_SENT` with `headersSent` still true. Validation errors now carry node's error classes (`TypeError` for headers/arguments, `RangeError` for status codes) and value-bearing messages.
  - `res.setTimeout()` emits `'timeout'` once per timer turn on both `req` and `res` before the callback, without duplicating the event when both sides arm the same timer; the compat socket proxy's `destroyed`, `readable` and `writable` assignments now reach the stream; `writeHead()`'s array form accumulates repeated names and no longer sends HEADERS after a local `stream.close()`.
  - `rawHeaders` reaches the fourth `'stream'` argument on the server and the third `'response'` argument on the client, with pseudo-headers and duplicates in wire order. `http2.connect()` throws node's `ERR_HTTP2_UNSUPPORTED_PROTOCOL`, and a peer turning `SETTINGS_ENABLE_CONNECT_PROTOCOL` off produces node's deferred session error and `rstCode` 2. `statusMessage` warns once per process with node's `UnsupportedWarning` name and text.
  - Two residual wire gaps are written down in `DIVERGENCES.md` (entries 21–22): the credit cadence below a 65535 connection window and the teardown frames of a disabled extended CONNECT.

### Measured
- Paired end-to-end matrices were run before and after this change in the same session, three ABBA rounds per case, with the untouched native arm as the drift sensor. Within-arm spread was 0.4–6.4%. Server showcase `cpuPerReq` (h2lean/native): 0 B **0.450 → 0.452**, 16 kB **0.585 → 0.574**, 256 kB **1.016 → 1.014** (compat); stream cases **0.200 → 0.205**, **0.305 → 0.315**, **1.001 → 1.013**. Every case is inside noise — neither a win nor a regression is claimed.
- Client matrix (h2lean/native `cpuPerReq`): 0 B **0.306 → 0.332**, 16 kB **0.595 → 0.603**, 256 kB **1.634 → 1.668**. The 0 B case is a measurable regression from copying the shape-cached flat header array once per response to give `rawHeaders` node's per-response ownership (native 9.886 → 9.932 us/req, flat within 0.6%/0.3% spread; h2lean 3.026 → 3.299, +9%, spread 0.2% → 4.6%); the other two cases are inside their spread. The copy is kept because sharing the cached array would let a later response mutate an earlier event's fields, which node never does. The trade is recorded in `OPTIMIZATION.md` item 73.

## [0.19.9] - 2026-12-02
### Fixed
- **Ten `node:http2` surface gaps found while porting thirty upstream tests are closed, and their `DIVERGENCES.md` entries are gone.** All verdicts were read out of node's bundled source and measured against live v26.12.1 servers/clients; no performance claim is made — these are parity fixes, not matrix cases.
  - The compat layer's stream `'error'` subscription is now blank as node's `onStreamError` is (`internal/http2/compat.js:160`): an application listening only on `res` no longer gets an unhandled `'error'` from a broken content-length promise.
  - `req.method`/`req.url` setters throw node's `TypeError` with `ERR_INVALID_ARG_TYPE` / `ERR_INVALID_ARG_VALUE` codes and the measured messages (`internal/http2/compat.js:411`), not h2lean's plain `Error` and paraphrased text.
  - `req.authority` returns `headers.host` unchanged when `:authority` is absent, port included (node's `getAuthority`, `internal/http2/util.js:974`).
  - `req.setTimeout()` re-emits `'timeout'` on both `req` and `res` before its callback (node's compat subscriptions, `compat.js:303,307`) and, like `setStreamTimeout` (`internal/stream_base_commons.js:246`), is inert once the stream is destroyed; `res.setTimeout()` shares the destroyed guard.
  - `req.trailers` is a plain object, as in node's request constructor (`compat.js:323`), and `req.rawTrailers` receives the flat name/value pairs in wire order; the session publishes them on a private symbol event so a stream's single-argument compat dispatch can forward them.
  - HEAD responses follow node's deferred finish/close: compat state starts `headRequest` false and copies the stream's value in `end()` (`compat.js:849`), `onStreamCloseResponse` returns while the two flags disagree (`compat.js:446`), and `[kBeginSend]` passes only the ending flag to `respond()` (`compat.js:903`). A HEAD closed before `end()` therefore reports no `finish`/`close` until `end()` runs.
  - The compat request emits `'close'` in the stream-close turn for a local teardown or a reset carrying a code, ahead of the queued EOF (`onStreamCloseRequest`, `compat.js:282`); a peer's NO_ERROR reset keeps the deferred close and reports `readableEnded` true. A wrapper on `Http2ServerStream.prototype._destroy` records the local case where the two teardown shapes are still distinct, leaving the per-request dispatch path untouched.
  - A server socket close sweeps live streams with CANCEL before destroying the session (`internal/http2/core.js:3653`), on both `'end'` and the final close path, so `rstCode` reports 8 instead of 0. The connection receive window stays at 65535 when `initialWindowSize` is set — that SETTINGS entry is per-stream only.
  - A client `close(NO_ERROR)` with a body still queued behind flow control discards the unsent DATA and settles the parked write/end callbacks (measured frame by frame: no DATA or END_STREAM follows the close), and a `destroy()` from the `'aborted'` event submits no second RST_STREAM because the handle is already gone (`core.js:512`).
- The thirty differential ports in `test/upstream/` pin node's v26 values across all four server/client library pairs. Where node's own verdict moves on 22 or 24, the affected scenario is version-gated or skipped rather than changing h2lean's pinned v26 behaviour (`client-onconnect-errors`, `client-session-close-before-stream-close`, `client-socket-destroy`, `close-while-writing`, `compat-serverrequest-end-after-abort`). `npm run lint` and `node tools/mutate-guards.js --check` are clean; the full suites pass on 26 and 24, and pass on 22 with 19 server and 2 client skips.

## [0.19.8] - 2026-12-02
### Fixed
- **Four `node:http2` surface gaps found by the upstream-port review are closed.** `getDefaultSettings()` now reports node's `enablePush: true`; this is view-only — the server still advertises no SETTINGS by default and refuses an inbound PUSH_PROMISE on the wire. A `createSecureServer` with an `ALPNCallback` negotiating a protocol other than `h2`/`http/1.1` now creates a session and emits `'session'` before the application's `'secureConnection'` listener, as node's `connectionListener` does (`internal/http2/core.js`), instead of destroying the socket. A client stream's `bufferSize` adds the unwritten remainder of the in-flight `_pending` chunk to the writable queue (node's `writeQueueSize + writableLength`, core.js:2215), so ten 30-byte writes now read 30…300. The compat layer's `req.socket`/`res.socket` is now node's Proxy over the stream (`internal/http2/compat.js`): raw writes are refused and `destroy()` ends one stream rather than the connection. The stream reserves the Proxy slot at construction, as node does, so the first read only fills an existing slot (no hidden-class change) and req/res share one object; a handler that never reads either pays no allocation. Values were read from node's bundled source and live servers on v26.12.1; `test/alpn-session.test.js`, `test/compat-socket-proxy.test.js` and the three updated upstream ports pin them. Paired compat matrix, 64 clients / 8 threads / 8 s, ABBA over two rounds against the tree before this change: h2lean/native `cpuPerReq` 0.427 baseline vs 0.429 changed (per-round range 0.414–0.443), inside the native arm's 8–13% drift — no measurable regression.

## [0.19.7] - 2026-12-02
### Fixed
- **A client stream stays reachable for a reset that arrives after its response ended.** `END_STREAM` used to drop the id from `_streams` while the writable half was still open, so a later `RST_STREAM` found no stream and was ignored: a POST the application never ended, or a response body left unread, never emitted `aborted`/`close`. The id now retires on the stream's own `'close'` -- node removes it from `state.streams` only in the destroy path (`internal/http2/core.js:2531`) -- with a separate live-wire count for `maxConcurrentStreams` so a half-closed stream frees its concurrency slot as soon as nghttp2 would. A reset for a stream whose two wire halves are done is ignored, as nghttp2 ignores one for a stream it already closed, and a second response block on that id is dropped instead of reading as trailers. Measured with `tools/probe-client-unfinished-post.js` and `tools/probe-client-rst-excluded.js`; `test/client/client-rst.test.js` now covers codes 0/1/8 with and without END_STREAM ahead of the reset.

## [0.19.6] - 2026-12-02
### Fixed
- **`maxSessionMemory` charges the right stream size and the session's buffers.** The per-stream record was documented as ~800 octets from an indirect trip-point estimate; `sizeof(Http2Stream)` compiled against the v26.12.1 headers is 360, and node also charges nghttp2's own per-stream allocation to the same budget. h2lean now uses 491 for the record (360 plus a 131-octet allowance derived from the live trip point), opens the budget with its persistent buffers (`_fragHdr`, `_hdrPrefix`, the initial staging buffer) and charges the header assembly buffer when it is allocated or grown, as node charges `sizeof(Http2Session)` and the memory nghttp2 tracks. A first HEADERS larger than 8 KiB is now allocated at its final size instead of allocating 8 KiB and immediately discarding it for a doubled buffer; the client session had the same redundant allocation.
- The `maxSessionMemory` differential test keeps node's ENHANCE_YOUR_CALM refusals pinned. On h2lean those refusals can share a fatal batch with the queued responses and be discarded with it, so the test pins the GOAWAY and the callback-failure error instead of requiring an RST on the wire.

## [0.19.5] - 2026-12-02
### Fixed
- **`maxSessionMemory` now bounds inbound streams.** node charges `sizeof(Http2Stream)` per live stream and name + value + 32 per retained header (node_http2.cc); h2lean ignored the option. It now refuses a stream it cannot account for with `RST_STREAM(ENHANCE_YOUR_CALM)`, escalates after `maxSessionRejectedStreams` refusals to `ERR_HTTP2_ERROR` / "The user callback function failed" with GOAWAY(INTERNAL_ERROR) when one is sent, and releases the charge when the stream leaves. Default 10 decimal MB, `Math.max(1, …)` on the option, from util.js and node_http2.h. The exact trip point depends on node's C++ struct size and on how many frames shared one socket read, so `test/inbound-limits.test.js` pins the wire shape and the error rather than a stream count. A node 26 client with a 1 MB budget and 3000 unanswered requests refuses none of them, so the client keeps accepting the option without a budget of its own.
- **`paddingStrategy` now pads outbound frames.** 0 is unchanged, 1 aligns the whole frame (length + 9-octet header) to eight octets, 2 pads to the 255-octet maximum, and every other number is a no-op — node's C++ switch, verified against a live node 26 server and client. The leading pad-length octet and zero tail are added in both session frame writers; a padded empty `end()` DATA on the compat path goes out ahead of the END_STREAM frame, matching node's wire. No performance claim: padding is opt-in and was not measured in the paired matrix.

## [0.19.4] - 2026-12-02
### Changed
- **HPACK size updates are written straight into the destination on both paths.** The
  server's `block()` reserves five scratch octets and lets `takeSizeUpdateInto()` consume
  the pending change there; the client's `_encodeRequest()` does the same in the staging
  buffer. The octets on the wire are unchanged. `Encoder#takeSizeUpdate()` is removed: the
  unit test and the microbenches were its only callers and now capture the same octets with
  `takeSizeUpdateInto()` into a local five-octet buffer; the test still pins announce-once,
  cache invalidation and peer decoding. This supersedes the 0.19.2 note that the client
  request path still called it. `Encoder#literal()` and `hdr.encode()` stay for the
  header-path microbenches. The otherwise unused `headers.hasBadValue` export and its stale
  comment are gone too. No performance claim: neither path is in the paired matrix.
- **A refused server push is now a documented KNOWN DIVERGENCE.** When the client resets a
  promised stream before the callback answers it, node throws `ERR_HTTP2_INVALID_STREAM`
  from `respond()` and keeps the push request in `sentHeaders`; h2lean accepts the call and
  reports the response. node's own verdict changes with the reset timing, so the case is
  written up in `CONTRIBUTING.md` §5 rather than pinned by a flaky differential test.

### Fixed
- **A refused PUSH_PROMISE no longer advances the HPACK encoder.** The promised stream's
  `respond()` used to call `hdr.block()` even though its HEADERS can never reach the peer,
  inserting a dynamic-table entry the client never saw; the parent's next block then
  risked `COMPRESSION_ERROR`. It now calls `hdr.prepare()`, which fills `sentHeaders` from
  the parsed block without encoding. Measured against a live node v26.12.1 server: with
  the refusal known before `respond()`, the parent's next HEADERS is byte-identical to a
  session that never built the discarded block; when node does get the pushed HEADERS onto
  the wire, its encoder advances and the parent sends `88 be`. No speed claim.

## [0.19.3] - 2026-12-01
### Changed
- **Client request HEADERS are HPACK-encoded straight into the session staging buffer.** The size update and every field line go into the stage, with the frame headers inserted in place from the last CONTINUATION backwards; the refusal path and the one owned cache snapshot per headers object keep their buffers. Paired ABBA x3, 8 x 64, 6 s with a fresh headers object per request (`UNIQUE_HEADERS=1`): 0 B `arrayBuffers` 2.61 against 0.86 MB and `external` 5.75 against 3.61 MB in all six pairs, RSS 157.92 against 154.45 MB in five; `cpuPerReq` 4.3627 against 4.3864 us/req in 0 B and 12.4189 against 12.3531 in 16 KiB, both inside the arms' spread, so no speed claim. This workload is the one where the old per-request block allocation existed; the usual shared-headers-object workload already avoided it. `test/client/client-direct-write.test.js`, `OPTIMIZATION.md` item 72.

## [0.19.2] - 2026-12-01
### Changed
- Removed the unused `headers.pushBlock()` helper and `Encoder#indexed()` method. Item 68 moved PUSH_PROMISE to `_writeBlockAt()` and replaced the indexed cache write with `indexedInto()`, leaving both without callers in `lib/`, `index.js`, `test/`, `bench/` and `tools/`. `Encoder#literal()`, `nameBytes()`, `takeSizeUpdate()` and `hdr.encode()` stay: the client request path and the header-path microbenches still call them. `HPack` is exported for tests and benchmarks only, so no public surface changed; no speed claim is made for the removal.

## [0.19.1] - 2026-12-01
### Fixed
- **A generic server socket no longer reuses a staging buffer the peer may still hold.**
  `performServerHandshake` over a `stream.duplexPair()` whose readable side is paused
  returned each completed stage to the pool at the write callback, while the peer was
  still holding the very view: 2 of 4 issued buffers were rewritten and the client
  failed with `ERR_HTTP2_ERROR` (frame larger than its advertised max frame size).
  Pooling now applies only to `net.Socket` (which includes `tls.TLSSocket`); generic
  streams keep the original allocate-per-batch path, and `reuseBuffers: false` is
  unchanged. Paired ABBA x3, 64 clients x 8 threads, 6 s, tree against tree: `plain`
  1.105 against 1.090 us/req and `--uniq` 1.750 against 1.750 — inside the arms' spread,
  so this is a correctness fix with no speed claim. `test/server-buffer-ownership.test.js`.

## [0.19.0] - 2026-12-01
### Added
- **`reuseBuffers` and `stagingPool` options on `connect()`.** `reuseBuffers` defaults to
  `true`; `false` keeps the allocate-per-batch path. `stagingPool` lets several client
  sessions share one pool. Pinned in `test/client/client-buffer-reuse.test.js`.
### Changed
- **Completed client staging buffers are returned to the pool after the socket write
  callback**, capped at 32 buffers per pool. Paired ABBA x3, 8 x 64, 6 s, one harness for
  both arms: `arrayBuffers` fell from 1.20 to 0.43 MB on 0 B responses in all six pairs;
  16 KiB downloads went from 11.98 to 11.01 us/req, lower in all six pairs (spread
  4.3%/2.0%). CPU on 0 B, `arrayBuffers` and RSS on 16 KiB were inside noise.
  `OPTIMIZATION.md` item 71.
### Fixed
- **A client over a generic stream no longer reuses a buffer the peer may still hold.**
  Pooling applies only to `net.Socket` (including `tls.TLSSocket`); custom `createConnection`
  streams keep the original allocate-per-batch behaviour instead of being copied.

## [0.18.1] - 2026-12-01
### Changed
- **All server outbound header blocks now use the single-stage direct-write path.** `respond()`, `respondWithFD`, trailers (immediate and deferred), informational responses and PUSH_PROMISE go through `_writeBlockAt()`: the HPACK octets are written straight into the session's staging buffer, so no module scratch view, buffer `subarray` or buffer copy lies on the wire path. `sendHeaders()` and `pushBlock()` are no longer used by the server; `block()` remains for the `sentHeaders` copy. Deferred trailers now stash the caller map and encode when the body drains, matching node's prep-time behaviour. Paired ABBA x4 against the `respond()`-only tree, 64 x 8, 8 s, `GC=1`: `plain` 1.083 against 1.089 us/req, `--uniq` 1.734 against 1.738 — both inside the arms' spread, so no speed claim for the extension. `OPTIMIZATION.md` item 68.
### Fixed
- **A large PUSH_PROMISE split its CONTINUATION frames at the wrong offset.** The four-octet promised-id prefix was not subtracted from the split boundaries, so a 20 KiB promise value decoded as 10 000 octets. Pinned by `test/server-push.test.js`.
- **`sendTrailers()` and `additionalHeaders()` no longer depend on owning a scratch view.** `prepare()`/`writePrepared()` write from parsed values into the stage, so a reentrant getter in the caller's map cannot rewrite the octets. `test/scratch-ownership.test.js` updated.

## [0.18.0] - 2026-12-01
### Added
- **`reuseBuffers` server option**, default `true`. `createServer`, `createSecureServer` and
  `performServerHandshake` accept `reuseBuffers: false` to allocate a fresh staging buffer
  per batch. Pinned in `test/buffer-reuse.test.js`.
### Changed
- **The staging-buffer pool is shared by every session of a server, capped at 32 buffers**,
  instead of up to four per session; `performServerHandshake` gets a one-session pool.
  Paired ABBA x2, 64 clients x 8 threads, 8 s: retained `arrayBuffers` fell from
  1.19/1.15 MB to 0.68/0.64 MB on `plain`/`--uniq`, with RSS average/peak ~0.5-0.7 MB
  lower (one pair reversed, so the RSS delta is at noise scale). Request-level time was
  unchanged: `--uniq` 1.75 vs 1.75 us/req medians over four paired rounds. The shared pool
  is a memory bound, not a speed claim. `OPTIMIZATION.md` item 69.

## [0.17.5] - 2026-12-01
### Measured
- **Response HEADERS are written straight into the session's staging buffer.** `prepare()`/`writePrepared()` and `sendHeadersAt()` replace the module scratch block and its copy for `respond()`; the encoder caches a full index as a number, and the capacity bound is `11 + name.length + value.length` per line. Paired ABBA, `GC=1`, 64 x 8, 8 s, four rounds plus four confirmation rounds: default `--api=stream` was 1.07 against 1.07 us/req (parity), `--uniq` 1.78 against **1.725** us/req, faster in all eight confirmation slots, GC share unchanged. Adding only the numeric cache to the pre-change tree gave 1.77 against 1.73, so the cache hit accounts for the gain. `OPTIMIZATION.md` item 68.
- **Completed staging buffers are recycled after the socket write callback.** About 73 000 `Buffer.allocUnsafe(8192)` calls per run disappear with no change in `cpuPerReq` or GC share; steady-state RSS falls by ~4 MB in both workloads (`plain` 139.96/141.32 -> 136.14/137.74 MB average/peak, `--uniq` 154.33/154.47 -> 151.39/151.56), with `arrayBuffers` 3.2 MB -> 0.76 MB. `OPTIMIZATION.md` item 69.
### Fixed
- **A refused PUSH_PROMISE no longer sends its promised stream's response HEADERS.** Writing into staging cannot be undone the way the old scratch block could, so `respond()` now keeps building the block for `sentHeaders` but skips the write when the promise was refused at submit time. Restores node's transcript in `test/outbound-bound.test.js`.

## [0.17.4] - 2026-11-30
### Fixed
- **`sendTrailers()` and `additionalHeaders()` own their encoded header block before reading the caller's header map.** `hdr.block()` returns a view into one module-level HPACK scratch buffer shared by every session. Both methods read the caller's object with `Object.assign()` *after* encoding it, so an enumerable getter there could build another block and rewrite those octets before `sendHeaders()` staged the frame — the peer saw `COMPRESSION_ERROR` instead of the trailers. Both now take `Buffer.from(block)` immediately after `block()`; the deferred-trailers path reuses that copy instead of making a second one. Reproduced with a getter that re-enters `block()` on a separate encoder, so only the scratch moved. The caller map is still read after encoding: a live-node probe showed node uses the same getter value for the wire block and `sentTrailers`, and moving the copy earlier would split them. Pinned in `test/scratch-ownership.test.js`.

## [0.17.3] - 2026-11-29
### Measured
- **Huffman encoder emits octets with integer shifts instead of floating-point division.** The eight-bit table from item 66 cannot be transposed to the encoder (symbol → code is already a direct lookup); what was expensive there was the per-octet division by `POW2[nbits]`. The accumulator now stays below 2³¹, with a split path for the rare 19–30 bit codes. Encoder granularity: 7-digit counter 56.4 → 27.8 ns, 32-octet hex 344.4 → 112.7, header line 316.9 → 103.4, four more shapes 2–3.4×, all byte-identical on 20 000 fuzz strings over every byte value and 200 000 strings against the pre-change function. Paired ABBA ×6, `GC=1`, one session, pre-change worktree against the new tree (only `lib/hpack.js` differs): default `--uniq` 1.78–1.92 against 1.76–1.84 µs/req — overlapping, no claim for that shape; with a 32-octet unique value (`--uniq --uniqval=hex32`) **2.54–2.74 → 2.08–2.25 µs/req**, ranges disjoint, zero failed requests. `OPTIMIZATION.md` item 67. 496 + 94 tests, lint, mutate-guards green; node 26.12.1 only, the 22/24 matrix is left to CI.

## [0.17.2] - 2026-11-29
### Measured
- **Eight-bit Huffman decode table, kept after a corrected workload.** An earlier rejection came because h2load's byte-identical request blocks hit the session's whole-block cache (`lib/session.js:3170`), so the decoder ran 128 times over millions of requests; `--uniq` varies responses, not requests. With `shapeCache: false` and the client encoder table capped at 1 (`--shape=0 --enc-table=1`), the decoder runs 2–10 times per request. Paired ABBA ×4, `GC=1`, one session, pre-change worktree against the table tree (only `lib/hpack.js` differs): heavy 6-field workload **7.70–7.83 → 5.33–5.39 µs/req**, light **1.68–1.79 → 1.54–1.64**, ranges disjoint, zero failed requests. Decode-granularity ABBA ×4: ratios 0.382 / 0.413 / 0.363; 1 497 046 differential fuzz cases, zero mismatches. `OPTIMIZATION.md` item 66.

## [0.17.1] - 2026-11-29
### Measured
- **Client request headers are reordered in place on an outbound block-cache miss.** `orderPseudo` used to allocate five objects per request with a fresh headers object; it now reorders the per-request flat list in place, keeping the old duplicate-pseudo drop. Paired client-side ABBA ×3, `GC=1`, fresh headers per request: **4.880 → 4.574 µs/req** (pre 4.874–5.003, new 4.483–4.633, ranges disjoint; 555–571 k completed requests per run on both arms). Shared frozen headers have no misses and pay nothing. `OPTIMIZATION.md` item 60.
- **Encoder dynamic-table lookup is indexed by name.** The `findFull`/`findName` backward scan is replaced by a name index maintained on insert, eviction, compaction and size change, with HPACK index math untouched and checked by a 60 000-step three-capacity differential fuzz. Identical-call-shape micro ABBA ×4: **35.1 → 19.5 ns** per call (scan 34.7–35.2, index 19.2–19.6). A higher-power paired end-to-end ABBA (6 × 12 s rounds, `GC=1`, `--uniq`, native drift meter) read **1.82 µs/req** (1.79–1.90) against **1.79** (1.77–2.02): both medians sit inside the other arm's range, so **no request-level gain is claimed** — the change is kept by explicit decision to take the measured encoder saving. `OPTIMIZATION.md` item 61.

## [0.17.0] - 2026-11-29
### Added
- **`writeEarlyHints(hints)` on `Http2ServerResponse`.** node's compat API for a 103
  informational block (internal/http2/compat.js:944, v26.12.1). The `link` key is
  validated first, by node's own rules (internal/validators.js:528): a string or an
  array of strings matching the link-value grammar, joined with `', '`; an empty array
  means "nothing to send" and returns `false` without a frame; anything else — including
  a hints object without `link` — is `ERR_INVALID_ARG_VALUE` with the value formatted by
  `util.inspect`, as node formats it. The remaining keys are trimmed, lowercased and
  carried through the same refusal rules an application sees from node, measured against
  a live node server: a non-token name `ERR_INVALID_HTTP_TOKEN`, a pseudo-header
  `ERR_HTTP2_PSEUDOHEADER_NOT_ALLOWED`, an undefined or null value
  `ERR_HTTP2_INVALID_HEADER_VALUE`, a connection-specific field
  `ERR_HTTP2_INVALID_CONNECTION_HEADERS` (that one from `additionalHeaders()`' own
  validation, which the call reaches through `writeInformation(103, ...)`). After the
  response has started the call returns `false` without a frame, like node's
  `writeInformation`. node before v24 lacks the name and value checks and does not trim
  the key; the test pins the v24+ behavior and lets the node arm answer with whichever
  its version produces. Pinned differentially in `test/early-hints.test.js`.

## [0.16.0] - 2026-11-28

### Added

- **`pending` and `sentInfoHeaders` on `ClientHttp2Stream`.** node's base-`Http2Stream`
  getters, previously absent on the client stream. `pending` answers the question node's
  `kID === undefined` answers (internal/http2/core.js:2264) from h2lean's own queueing
  state: `true` while the request waits behind a connecting session or a concurrency
  slot, `false` once the HEADERS are framed, and `false` stays through close. The queued
  id itself (node `undefined`, h2lean a reserved number) remains a documented divergence.
  `sentInfoHeaders` reads `undefined` for a client stream's whole life — node's
  `kInfoHeaders` is populated only by the server's `additionalHeaders()` (core.js:3284),
  and receiving a 103 or a 100 writes nothing there, measured on a live node client.
  The server stream keeps its plain `pending` field and its live `sentInfoHeaders`
  (both already matched node's observable values). Pinned differentially in
  `test/client/client-stream-surface.test.js`.

## [0.15.0] - 2026-11-28

### Added

- **`clientError` on `Http2SecureServer`.** A failed TLS handshake — and a client that
  disconnects before the handshake completes — now reaches the application the way node's does:
  the `tls.Server` machinery's `tlsClientError` (err, tlsSocket) is re-emitted as `clientError`
  (err, socket), and the socket is destroyed with the error when nothing listens for
  `clientError` (node's `onErrorSecureServerSession`, `internal/http2/core.js`, subscribed in
  the constructor). `tlsClientError` itself was already emitted — h2lean's secure server
  extends `tls.Server` — the bridge was the missing piece. Measured against live node 22, 24
  and 26 servers: both events fire, `clientError` first, `ERR_SSL_HTTP_REQUEST` for garbage
  bytes, `ECONNRESET` ("socket hang up") for the early close. Pinned in `test/tls.test.js`.

## [0.14.3] - 2026-11-28

### Fixed

- **The invalid-frame budget is wired and matches node's trip behaviour.** `maxSessionInvalidFrames`
  was accepted but never consulted. Now the two refusal classes node counts — a request that fails
  the HTTP messaging rules and a trailer block without END_STREAM — increment the counter; the
  first limit+1 are refused per stream and the next closes the session. The trip is
  GOAWAY(INTERNAL_ERROR) with an empty debug field and the highest id the peer reached, and the
  session/stream error is `ERR_HTTP2_TOO_MANY_INVALID_FRAMES` — measured on a live node 26 server
  (budget 3, five violations: four RST_STREAM(PROTOCOL_ERROR), then the GOAWAY alone when no
  stream object exists for the killing frame, its RST still sent first when one does). The
  comparison is node's post-increment `invalid_frame_count_++ > max`, not a pre-increment `>=`.
  Immediate protocol violations (control frames on a non-zero stream id, padding rules,
  idle-stream frames, an unfinished header block interleaved with another frame) stay fatal on
  the first one — node does not count those either.
- **A GOAWAY staged while a socket write is in flight no longer gets dropped.** `_fatal()` staged
  the frame and flushed, but with a batch already on the socket the flush could not write, and
  `destroy()` set `_open` false before the write completed — `_writePending()` then dropped the
  queued GOAWAY and the peer never learned why the connection died. Measured on the budget trip
  above, where the killing frame's own RST_STREAM is the write in flight. The GOAWAY now goes
  straight to the socket in that case; socket writes keep their order, so it lands after the
  batch.
- **`ping()` answers `false` when the outstanding-ping queue is full** (`maxOutstandingPings`,
  default 10) instead of throwing — nghttp2's submit fails and node's `ping()` returns false with
  the callback never registered.
- **`connectionWindowSize` is honoured** as the connection-level send window, separate from the
  per-stream `initialWindowSize`.

### Added

- **`maxSessionRejectedStreams` (default 100, nghttp2 `kSessionMaxRejectedStreams`)**: streams
  refused for concurrency/hold/header-size limits are counted; the peer that has been refused
  this many times gets GOAWAY(PROTOCOL_ERROR), the way node bounds the same work.

## [0.14.2] - 2026-11-28

### Fixed

- **The server session now emits `'localSettings'` on every SETTINGS ACK and fires its
  callback on ACK instead of nextTick.** `settings()` queues callbacks in `_settingsAcks`;
  the SETTINGS ACK handler applies ackValues, calls `cb(null, localSettings, duration)`
  (monotonic clock ms), and emits `'localSettings'`. Pending entries are cancelled with
  `ERR_HTTP2_SETTINGS_CANCEL` on destroy. Matches node's measured behaviour.

## [0.14.1] - 2026-11-28

### Fixed

- **The client now rejects `SETTINGS_ENABLE_PUSH` from servers per RFC 9113 §6.5.2.** A server
  sending this setting violates the protocol; node closes with `GOAWAY(PROTOCOL_ERROR)`.
  h2lean's client accepted it, which is both an RFC violation and a security gap (server push
  injection). Validation fires in `_applySettings` before any state mutation.

## [0.14.0] - 2026-11-27

### Added

- **`customSettings` and `remoteCustomSettings`, node-shaped on both halves.** The option's
  `{ id: value }` entries ride the SETTINGS frame with their raw numeric ids and are
  validated the way node's `internal/http2/util.js` does: the value must be a plain object
  with at most `MAX_ADDITIONAL_SETTINGS = 10` entries, ids `0..0xffff`, values
  `0..kMaxInt` (`connect()`, `createServer()`, `session.settings()`; the error shapes are
  node's — `RangeError` with `.min/.max/.actual` for range failures, plain
  `ERR_HTTP2_TOO_MANY_CUSTOM_SETTINGS` for the count). The two known fold ids behave as
  node's packer folds them: id 6 lands as maxHeaderListSize (and its maxHeaderSize mirror),
  id 5 goes out as wire id 5, so `customSettings: { 5: 20000 }` and a named maxFrameSize
  produce the same bytes node produces. `localSettings.customSettings` accumulates every
  entry ever submitted, and `remoteSettings.customSettings` carries the received entries
  whose ids were DECLARED via `remoteCustomSettings` (again booling id 8's value the way
  node's getSettings does and double-reporting id 8 under both names).
- **`getPackedSettings()` / `getUnpackedSettings()` accept and produce the custom section.**
  Packing writes a plain-object `customSettings` into the wire payload in its for-in order,
  after the named entries; unpacking turns unknown ids back into a `customSettings` object
  under their numeric keys, turns the two flags into booleans and fills the id 6 pair. The
  argument is any `ArrayBufferView` with a `length` (node's test; a DataView is refused),
  and `options.validate` re-runs the full validation on the result.

### Fixed

- **A default `maxHeaderSize` no longer overwrites the caller's `maxHeaderListSize` through
  the alias.** The settings-slot alias (maxHeaderSize wins whenever the two differ) read a
  merged defaults bag on an initial submission: node v26's `getDefaultSettings()` carries
  `maxHeaderSize: 65535`, and a server created with `settings: {maxHeaderListSize: 48}`
  then advertised `6=65535` and enforced no list limit at all, where node advertises
  `6=48` and refuses the oversized blocks (measured both stacks, RST\(ENHANCE_YOUR_CALM\)).
  The alias now moves only a `maxHeaderSize` the application named itself; the deprecation
  warning and the alias-first rule in `settings()` are unchanged.
- **`createServer()` lets a caller-mutated `settings` object through cleanly.** The option
  bag is copied before the value reaches the sessions, so a caller mutating the object
  between `createServer()` and the next connection no longer changes that session's
  initial SETTINGS frame.
- **A numeric `settings.maxHeaderSize` is mirrored into `localSettings.maxHeaderListSize`,**
  the way node's settings buffer slots do, instead of the mirror staying undefined.
- **`enableConnectProtocol` reaches `localSettings` as a boolean** in both directions.
- **`getPackedSettings()` refuses `customSettings` that cannot survive packing** (values
  above the 32-bit wire ceiling), instead of silently truncating them.
- **`getUnpackedSettings()` accepts DataView and TypedArray input alike** against node's
  own check, and a `Uint8Array` argument reads the same octets a `Buffer` over the same
  memory does.
- **session.settings(customSettings) verdicts match node for 14 input shapes, measured on a
  live node 26 pair** (pinned as parity in `test/custom-settings.test.js`).

## [0.13.6] - 2026-11-25

### Fixed

- **`settings()` on a server session submits only the entries the current call names, as node
  does.** Every call used to re-advertise the whole accumulated set: `settings({maxFrameSize})`
  followed by `settings({maxConcurrentStreams})` put `5=32768` then `5=32768,3=5` on the wire,
  where a node server puts `5=32768` then `3=5` (measured on a live node 26 pair). The delta is
  node's shape for both halves; `localSettings` keeps the accumulated values the way node's
  settings buffer slots do, and `settings(undefined)` now submits an empty frame on the server
  half too. The entries of both halves' initial frames also go out in ascending setting-id order,
  measured on node for both `createServer({settings})` and `updateSettings()` with two named
  settings. Pinned as parity in `test/settings-validation.test.js`.

## [0.13.5] - 2026-11-25

### Fixed

- **`origin()` and `altsvc()` on a destroyed session throw a plain `Error`, as node does.** Both
  methods raised `ERR_HTTP2_INVALID_SESSION` through `extError`, whose constructor is always
  `TypeError` -- the class the code keeps for the argument validators of the same methods. node's
  `ERR_HTTP2_INVALID_SESSION` is defined off plain `Error` in `internal/errors.js` (the same
  constructor `ping()` and `settings()` already reuse here through `invalidSession()`), so
  `session.origin(...)` after `destroy()` reported `TypeError ERR_HTTP2_INVALID_SESSION` where node
  reports `Error ERR_HTTP2_INVALID_SESSION`. Measured on a live node 26 pair for both methods, both
  classes and the message string identical after the fix. `test/altsvc-origin.test.js` now runs the
  two calls against a destroyed server session on both stacks and pins the `{code, kind}` pair.

## [0.13.4] - 2026-11-25

### Measured

- **A DATA frame that carries the whole response body no longer allocates a view of it**
  (`sendData()` and `_release()` in `lib/session.js`; OPTIMIZATION.md item 57). Each frame went
  out as `buf.subarray(off, off + take)`, and when the first frame takes all of `buf` that view
  is the same pointer, the same length and the same backing store as the buffer the application
  handed over -- it buys nothing and costs the ~31 ns a view costs (item 56). `take === total`
  implies `off === 0`, so one integer compare decides it, and the skip is what
  `lib/client-session.js`, `lib/stream.js` and `lib/client-stream.js` already did at their own
  slice sites. Per frame (`bench/micro/data-full-view.js`, the loop's own shape, 5 ABBA rounds,
  medians): 38.3 → 10.0 ns at 8, 32, 256, 1024, 8192 and 16384 octets, i.e. **28.2–28.4 ns
  saved, flat**, against 0.4–2.7 ns at 16385, 32768 and 65536 where every frame is a real slice --
  the compare costs nothing where it does not fire. Paired against the pre-change tree in one
  session (GC=1, 8 s, ABBA with the arm order reversed in alternate rounds, `cpuPerReq` inside the
  server): 1024-octet responses 2.445 → 2.400 µs (−1.8%), **16384-octet 4.45 → 4.22 µs** (n=20 per
  arm, disjoint ranges 4.40–4.51 against 4.18–4.30, server busy 92.7 → 90.1%), and both controls
  flat -- a no-body GET 1.09 → 1.08 and a 32768-octet body that needs two frames 7.01 → 6.97. The
  wire is unchanged: the same octets leave, only the object the socket is handed differs.

## [0.13.3] - 2026-11-25

### Fixed

- **The server half's `session.settings()` validates its arguments the way node does.** The
  method had no prologue at all: `settings(null)`, `settings('x')`, `settings([])`,
  `settings({maxFrameSize: 1})` and `settings({enablePush: 1})` were all accepted, and a
  destroyed session answered them with `undefined` while a SETTINGS frame went out. node's
  `Http2Session.prototype.settings` (bundled `internal/http2/core.js`) is
  destroyed-guard → `assertIsObject` → `validateSettings` → `if (callback) validateFunction`,
  in that order, and it throws before it submits anything — which is what the last of those
  cases measured as: `settings({}, 'nope')` here reached `process.nextTick`, whose incidental
  `ERR_INVALID_ARG_TYPE` message matches node's, but only *after* the frame had been written.
  `checkSettings` moved from `lib/client-session.js` to `lib/session.js` beside `checkPing` —
  the two methods live on the same base class in node, so both halves now share one validator,
  which is also how the client half keeps its existing verdicts.
- **`ERR_HTTP2_INVALID_SETTING_VALUE` is a RangeError on the range path.** The client half built
  every one of them as a TypeError, and the comment that pinned that claim was measured wrong:
  `internal/http2/util.js` has two constructors for the code, and `assertWithinRange` uses the
  `.RangeError` one while the `enablePush` / `enableConnectProtocol` type tests use the plain
  TypeError one. Measured on a live node 26 pair, both halves identical:
  `{maxFrameSize: 1}` → RangeError with `.min 16384`, `.max 16777215`, `{enablePush: 1}` →
  TypeError with `.actual` and no range; the message text was already right.
- `test/settings-validation.test.js` (new) pins the 38-case verdict matrix on both halves of
  both stacks, the guard-before-validation ordering on a destroyed session, and that a refused
  call puts no frame on the wire. Two standing gaps are pinned there as *differences* rather than
  as parity: node validates and submits a `customSettings` object (`MAX_ADDITIONAL_SETTINGS = 10`)
  that h2lean ignores, and node submits only the entries the current call names while a h2lean
  server session re-advertises everything it has ever advertised. Both are written up beside the
  code (`lib/client-session.js` header, the `_advertised` comment and the `settings()` comment in
  `lib/session.js`), together with a third one this change does not close: node answers the submit
  on the peer's ACK with `(null, localSettings, duration)` and emits `'localSettings'`, while the
  server half calls back with no arguments on the next tick.

## [0.13.2] - 2026-11-25

### Fixed

- **`session.ping()` is node's method end to end, on both halves** — argument prologue,
  return value, event shape, callback contract and answer attribution. Every verdict read
  out of node v26.12.1's bundled `internal/http2/core.js` and `internal/validators`, and
  every wire behaviour pinned differentially against a live node pair in
  `test/ping-validation.test.js` (a 30-case matrix run through the client and the server
  session of each stack).
  - The prologue is node's order: destroyed session → `ERR_HTTP2_INVALID_SESSION`; a
    function in the payload slot is the callback; validation runs only `if (payload)`, so
    `0`, `-0`, `NaN`, `''`, `null` and `false` send a PING while a string, a bare
    `ArrayBuffer`, an `Array`, an object, a bigint and a symbol throw; the accepted shapes
    are `isArrayBufferView` at `byteLength === 8`, so `new Uint16Array(4)` passes and a
    7-byte `DataView` does not; `validateFunction` on the callback is **unconditional** —
    unlike `settings()`, `ping(buf8)` with no callback throws.
  - **A short payload put uninitialised pool octets on the wire.** The client session
    built its body with `Buffer.allocUnsafe(8)` and copied `min(len, 8)` octets, so a raw
    peer read `4142cfda77000000` — somebody else's frame bytes — for the input `'AB'`. The
    length check now refuses the call before a body is built, and a caller-named payload
    always goes out as the eight octets of the *view* (a view that starts at octet 8 of its
    store is pinned).
  - Answers are attributed **in submission order**, not by matching octets. Measured with a
    raw peer that acknowledges only the second of two outstanding pings: node fires the
    *first* callback with the second ping's octets as its pong and leaves the second to the
    teardown cancellation. The payload-keyed registry here paired them the other way and
    silently dropped a callback whenever an application pinged twice with the same octets.
  - The `'ping'` event carries the payload alone (`(false, payload)` on the server half
    before) and fires **only for a PING without the ACK flag** — a pong is a callback, not an
    event. The client half emitted no `'ping'` at all for a peer PING; it now does.
  - An answered ping callback is `(null, duration, pong)` with a millisecond number and the
    echoed Buffer, and `destroy()` cancels the outstanding ones with
    `ERR_HTTP2_PING_CANCEL` off the synchronous path — unfired in `destroy()` and on
    `process.nextTick`, fired by `setImmediate`. The server half called back with
    `(payload)`; outstanding pings are now a bounded queue on the session rather than one
    `once('ping')` listener per ping, which both leaves the application's own handler alone
    and stops eleven unanswered pings reaching `MaxListeners`.
  - `ping()` returns node's submit result, the boolean `true` — not `this` (server) and not
    the payload Buffer (client).
  - Not pinned: the octets of a ping the caller did not name. node chooses them in its C++
    layer and h2lean sends zeros; node's generator was observed to cost two of six same-tick
    calls a frame on the wire, which is a property of that generator and not of any contract
    an application can hold.

## [0.13.1] - 2026-11-25

### Measured

- **The copies inside the frame layer dispatch on their length** (`copyInto`,
  `lib/frames.js`, applied at all 28 copy sites in `session.js`, `client-session.js`,
  `headers.js`, `pieces.js`, `stream.js`; OPTIMIZATION.md item 56). `buffer.copy` is not
  a bare memmove: `copyImpl` runs two `ArrayBufferIsView` tests, three integer
  normalizations and the range checks in the JS layer before it reaches C++, and at the
  sizes this library actually copies that floor is the whole cost. The sizes came from a
  histogram rather than from an assumption (`tools/probe-copy-sites.js`): **3.00 copies
  per request**, all short — the response's HEADERS block (3 octets once warmed), a body
  under `BODY_MIN` (11), the client's `WINDOW_UPDATE` credit (4). Per call
  (`bench/micro/small-copy-idioms.js`, unaligned, 7 ABBA rounds, medians): 26.0 ns for
  `copy` at eight octets against 12.1 for the stores, 26.7 against 10.6 at four; the two
  meet at ~32, so the dispatcher loops below it and calls `copy` above it. The word
  idioms that look cheaper were measured and rejected (`writeUInt32LE` twice 25.8, no
  better than `copy`; the BigUInt64 round-trip 65.1).
  Paired against the pre-dispatcher tree in one session (GC=1, 8 s, ABBA, `cpuPerReq`
  inside the server, 12 runs per case): **stream 1.115 → 1.10 µs medians (means
  1.130 → 1.108, −1.9%), compat 5.04 → 4.96 µs (means 5.013 → 4.955, −1.2%)**, with the
  spread inside a single arm at ±4% (stream) and ±2% (compat) — the direction held in 2
  of 3 rounds per case and is consistent with the ~36 ns/req the per-call numbers
  predict, but the magnitude is inside noise, so this is a per-call result, not a
  throughput claim. No wire or behavioral change: the bytes are identical, and the
  dispatcher only chooses how they are moved.

## [0.13.0] - 2026-11-24

### Added

- **The client stream carries node's remaining `Http2Stream` surface**
  (`lib/client-stream.js`; every value read off a live node v26.12.1 client and
  pinned differentially in `test/client/client-stream-surface.test.js`):
  - `stream.state` — the six-field `getStreamState` shape (`state`, `weight`,
    `sumDependencyWeight`, `localClose`, `remoteClose`, `localWindowSize`), `{}` while
    the request is queued behind a still-connecting session (no id yet, node's pending
    shape) and after the teardown. One divergence documented in the same header list:
    `localWindowSize` counts DATA at arrival, node consumes it at delivery, so an
    unread body already counts against the reported number — the reading also stands
    behind the client's no-partial-credit accounting, the same deliberate shape the
    server documents in `lib/compat.js`.
  - `stream.headRequest` — always `false`; the flag naming a HEAD request is a
    server-side construction only (core.js:416/3046).
  - `stream.close(code, callback)` — node's shape on the client side: validation, the
    silent second call, and the callback riding `'close'` with no arguments behave as
    on the server (below); `close(8)` on a GET earns no `'error'` and no `'aborted'`,
    the RST goes out at once and the JS teardown lands a turn later with the full
    state object still readable in the same tick.

### Fixed

- **Server `Http2Stream.close()` follows node's closeStream** (core.js:2071-2101, read
  in the bundled source and measured against a live arm). The closed flag and
  `rstCode` are set at entry: `closed` reads `true` synchronously after the call and a
  second `close()` is a silent no-op even while the teardown waits on `'finish'`. The
  RST defers onto `'finish'` only when the writable was already ending but not
  finished and the code is `NO_ERROR` — the shape that lets a body parked on credit
  flush before the reset. A `NO_ERROR` close on an unread body now delivers the EOF
  (`'end'`) the way node's `onStreamClose` `push(null)` does; a CANCEL or error code
  stops at `aborted`+`finish`, as node's direct-destroy branch does.
- **The server `close()` second argument is the callback, not a reason string.** The
  old `(code, reason)` shape was h2lean's invention: RST_STREAM carries no reason text
  (RFC 9113 6.4) and node's second argument rides `'close'` with no arguments
  (measured: `cb(0)`). Argument validation matches node's
  `validateInteger`/`validateFunction` verdicts byte for byte — the `Received` tail is
  determineSpecificType, ported from the bundled internal/errors.js and measured
  against the live arm (`test/duplex-surface.test.js` pins the twelve verdict texts).
- **`sendRst` wrote an illegal RST_STREAM frame** when a reason string reached it: the
  4-octet error code was followed by the reason text, a payload RFC 9113 6.4 does not
  allow and a strict peer must answer with FRAME_SIZE_ERROR — h2lean's own client
  refuses it that way. The reason tail is gone; the differential drive in
  `test/request-validation.test.js` fails any RST frame whose length is not exactly 4.
- The client books DATA credit before the chunk reaches the application, so a
  synchronous consumer inside the `'data'` event sees the window already shrunken —
  node's shape (16 KiB consumed reads 49151 from the state getter at the last data
  event, before any credit pass could run).
- A request queued behind a still-connecting session that the application destroys no
  longer opens at the queue drain: node never reaches a destroyed stream
  (`requestOnConnect` reads a session slot the stream cleared in its own `_destroy`);
  h2lean skips the destroyed entry (`test/upstream/client-destroy.test.js`'s
  destroy-before-connect block).
- SECURITY.md's guard-coverage paragraph now counts the anchors right: four of the 87
  have no observable test, each with the reason written next to it in
  `tools/mutate-guards.js`.

## [0.12.0] - 2026-11-24

### Changed

- **The client stream is rewritten from a custom Duplex onto the server's Stream
  shape** (`lib/client-stream.js`: `extends Stream` with hand-written readable and
  writable halves — the option A the server stream took). The surface is carried and
  implemented rather than inherited: `read(n)` at node's fromList consumption with the
  empty-decode-to-null rule, the async iterator and the helper set
  (`map`/`filter`/`flatMap`/`drop`/`take`/`reduce`/`forEach`/`toArray`/`some`/`every`/
  `find`), `pipe()` over `Stream.prototype.pipe` with unpipe tracking,
  `setEncoding`/`setDefaultEncoding` at the delivery sites, node's destroy derivation
  (`destroy()` runs its body inline the way node's constructed branch does, the
  error/close pair lands one nextTick behind, and a not-finished readable invents node's
  AbortError and resets with RST CANCEL), eos semantics at iterator start, and h2lean's
  server-stream `iterator()` arriving on the client. It is pinned differentially by the
  new `test/client/client-stream-surface.test.js` (14 tests / 26 scenarios; every
  scenario runs against `node:http2` and h2lean in one process and node's measured
  transcript, read off node v26.12.1, is the expectation). Observable parity fixes:
  - `endAfterHeaders` on a request stream is now `false`, like node's — node's flag is
    inbound-only and never true on a client request; h2lean assigned it for response
    HEADERS that carried END_STREAM. The internal signal moved to a private field
    (`lib/client-session.js`).
  - Breaking out of a `for await` over a request stream tears down in node's order —
    `aborted`, `error:ABORT_ERR`, `close` — and the reset carries RST CANCEL.
  - A queued `'end'` is suppressed when a `destroy(err)` lands between the schedule and
    the delivery tick (node's endReadableNT rule, the kErrored mask in
    `internal/streams/readable.js`): a helper started mid-teardown (`some()`/`every()`)
    now answers the error instead of a vacuous result.
  - `read()` follows node's fromList consumption; the experiment vehicle's documented
    `read()` divergence (OPTIMIZATION.md item 42) is not carried into the shipped
    rewrite.
  The server iterator in `lib/stream.js` carried the same defect node's eos does not
  have — its verdict handlers detached at the first verdict, so a destroy racing a
  natural end fell through as an unhandled `'error'` — and is fixed in the same change.

### Measured

- **The shipped rewrite holds the experiment's measured position end to end**
  (OPTIMIZATION.md item 42). Paired gate `bench/client/shipped-gate.js` — the
  experiment gate's fixtures and arm child with the hybrid arm gone; one session,
  conn=8 × streams=64, load 3600 ms, 3 rounds ABBA, median cpuPerReq self-reported
  inside the child, spread = max−min across the arm's rounds, fail=0 everywhere, the
  POST arm verified at 1023.9 uploaded octets/req on both arms: **GET 0 B — node
  9.157±0.132, lean 2.670±0.075 µs/req, ×3.430; GET 16 KiB — 17.579±0.231 /
  9.215±0.341, ×1.908; GET 256 KiB — 104.168±1.930 / 102.356±3.037, ×1.018; POST 1 KiB
  up — 9.310±0.551 / 3.542±0.188, ×2.628**. Against item 42's own session (a different
  one — ratios, not deltas): the shipped client lands at the experiment vehicle's 0 B
  number (2.670 vs the vehicle's 2.629 µs/req) and at the old Duplex's numbers on the
  body cases (9.215 vs 9.290, 102.356 vs 102.322, 3.542 vs 3.539) — the base-class win
  is kept where it acts and nothing is given back where the payload work dominates.

## [0.11.4] - 2026-11-23

### Fixed

- **Inbound request validation follows nghttp2's per-field rules.** All measured
  against a live node v26.12.1 server (`tools/probe-validation-parity.js`), every
  verdict pinned in `test/request-validation.test.js`:
  - A regular field value with a leading or trailing SP/HTAB previously reached the
    application with the whitespace intact -- the reading a downstream HTTP/1.1
    translator disagrees with is the smuggling class (RFC 9113 8.2). It now makes the
    field disappear, the stream lives (`check_header_value_rfc9113()` in nghttp2's
    http.c). An empty value has no edges and is still delivered; a `te` or
    `content-length` carrying an edge keeps its place in the rule order: those are
    `RST_STREAM(PROTOCOL_ERROR)` on node before the value rule ever runs.
  - `:path` with an octet outside `0x21-0x7e`/`0x80-0xff` -- a space, a control octet,
    DEL -- is refused with `RST_STREAM(PROTOCOL_ERROR)` before the handler runs
    (`check_path()`, nghttp2_helper.c); CR/LF inside `:path` is the request-line
    smuggling shape. Octets `0x80-0xff` are accepted (`0x8d` measured served on node).
  - `:scheme` `http`/`https` is flagged case-insensitively (`check_scheme()`'s
    `memieq`), so `:scheme "HTTP"` with a relative `:path` is now
    `RST_STREAM(PROTOCOL_ERROR)` like node; the absolute sibling is served.
  - `host` with an empty value is `RST_STREAM(PROTOCOL_ERROR)`: nghttp2 processes host
    under the pseudo-header rules (the HOST flag of `http_request_on_header`), where an
    empty value is the hard error. It was previously a dropped field.
  - `:authority` and `host` no longer accept `@` (`check_authority()`: "Same as the
    array in nghttp2_helper.c, but '@' is not allowed" -- userinfo is an HTTP/1.1
    shape). An `:authority` carrying one is refused; a `host` carrying one is dropped,
    the request served.
  - `:protocol` validates its value with the same shape rule every regular field uses
    (`check_header_value_rfc9113()`), a hard error on an illegal octet or an edge.
- **`content-length` past 2^53 is refused** (`RST_STREAM(PROTOCOL_ERROR)`). node
  counts in int64 and serves up to INT64_MAX; past 2^53 a JS number stops
  distinguishing unit steps and the octet accounting compares against one, so the
  promise cannot be kept exactly. Written down as a divergence with the constant
  (`CL_53` in `lib/session.js`); the predicate is verified against a BigInt oracle on
  200 080 crafted and random digit strings (`tools/cl53-oracle.js`).

### Measured

- **The inbound validation walk is cached behind bounded Sets of already-validated
  strings** (OPTIMIZATION.md item 7; the security bounds are in AGENTS.md §8 and
  SECURITY.md). A repeated request shape pays `Set.has` instead of the regexes: the
  14-line walk 377-384 ns → 69-74 ns (`bench/micro/inbound-validate.js`, identical
  call shapes, 2M calls/arm, run-to-run spread ≤1.2 ns). The sets remember only
  strings that passed, never more than 1024 entries of at most 512 octets each (they
  are fed by the peer; a legal ~100 KiB authority must not be retained for the life
  of the process), and past the bound a peer that never repeats pays a bounded miss
  premium instead of growing them. `content-length` is deliberately not cached --
  body sizes are workload-shaped and the miss path would then be strictly worse
  (`bench/micro/inbound-validate.js` rotating arms). Paired end-to-end matrices
  (server showcase + client, same session, before and after): every delta inside
  spread, both arms moving equally -- the win prices where it acts, in the walk,
  behind the shape cache.

## [0.11.3] - 2026-11-23

### Measured

- **Server compat request headers are built lazily, at the first read**
  (OPTIMIZATION.md item 49). On the (req, res) API the session no longer builds the
  request headers object for every request: the stable field list travels on the
  stream and `req.headers`/`req.rawHeaders` materialize at the first access, cached
  build-once as before. A handler that only consumes the body and routes on
  `req.url`/`req.method` pays no per-request object -- the allocation node makes
  unconditionally (internal/http2/core.js:382) and h2lean used to make for every
  compat request. Paired ABBA of the showcase compat arm (the handler reads nothing
  from the request), head tree against this one, cpuPerReq inside the server, both
  arm orders, 4+4 rounds: body=0 **−0.195 µs/req, 4 of 4 pairs** (5.38–5.46 →
  5.21–5.25 µs/req); 16 KiB mean −0.25, 4 of 4 pairs (8.30–8.65 → 8.17–8.44). The
  stream API is unchanged -- the object is still built for the `'stream'` emit --
  and the stream arm measures inside the head arm's own spread. Behavior on the
  compat path: `req.headers` materializes on first access; the getters and the
  `method`/`url` setters keep node's semantics (a setter write shows through every
  getter, `rawHeaders` is an own array per request). The compat arming moved onto a
  `newListener` hook, node's own setupCompat mechanism, so `server.once('request',
  ...)` and `server.once('stream', ...)` now arm what they arm on node too.

## [0.11.2] - 2026-11-23

### Fixed

- **`stream.sentInfoHeaders` reads `undefined` until an informational block is sent**,
  matching node's getter — it was an own property initialized to `[]` in every stream
  constructor (node creates `kInfoHeaders` with the first `additionalHeaders()` call,
  internal/http2/core.js:3285). The array now comes into being at that first call, and
  each entry is the null-proto copy of the block node stores (core.js:3265) rather than
  the caller's object, so a later mutation of the map given to `additionalHeaders()` no
  longer shows through the snapshot. One array allocation per stream removed.

## [0.11.1] - 2026-11-23

### Measured

- **Client response and trailer objects are built lazily, at the first read**
  (OPTIMIZATION.md item 48). `stream.responseHeaders` and `stream.trailers` are now
  prototype getters over the stored field list: the object comes into being when a
  `'response'`/`'push'`/`'trailers'` listener receives it as an argument or the getter
  is read, whichever first, and is then cached on the stream (build-once identity as
  before). A body-only client — no listener, no getter read — no longer pays a
  per-response object at all, the allocation node never makes either (its objects pass
  through the events only). Paired ABBA of the client harness, cpuPerReq inside the
  client, both arm orders, 4+4 rounds: body=0 **−0.195 µs/req, 8 of 8 pairs**
  (3.58–3.79 → 3.44–3.51 µs/req); 16 KiB bodies mean −0.356, median −0.272, 7 of 8
  pairs (one pair inside the head arm's own spread). Behavior change: with no
  `'response'` listener the object no longer exists eagerly — read
  `stream.responseHeaders` instead; `'response'`-argument consumers see no difference.
  `responseHeaders`/`trailers` are prototype accessors now, so they no longer appear
  in `Object.keys(stream)`.

## [0.11.0] - 2026-11-23

### Added

- **`batchNextTick`**, an opt-in option on `createServer`, `createSecureServer` and
  `connect` (default `false` = node's own `process.nextTick`; the environment variable
  `H2LEAN_BATCH_TICKS=1` turns the pump on wherever the option is left undefined). With
  it, every deferred callback the session schedules — `'finish'`, `'close'`, `'drain'`,
  the `'wantTrailers'` grant, write callbacks — lands in the shared pump of
  `lib/fast-tick.js` instead of paying one tick-queue entry each, so a busy server pays
  the scheduler entry once per event-loop turn rather than once per deferred callback.
  FIFO order and node's tail-of-the-queue semantics for re-entrant schedules are
  reproduced (the whole suite pins its event orders under the pump); what the pump
  cannot reproduce — the position of the application's own `process.nextTick` between
  two deferred callbacks, and async-context propagation into them — is documented in the
  `lib/fast-tick.js` header and pinned by `test/fast-tick.test.js`.

### Measured

- The pump's paired numbers (OPTIMIZATION.md item 47; same tree, alternating arm order,
  cpuPerReq read inside the server): stream showcase arm, headers only,
  **1.20–1.24 → 1.15–1.20 µs/req, −0.046 µs/req (−3.8%), 8 of 8 rounds**; stream upload
  32 KiB −0.06 µs/req (~1%), 6 of 6 rounds; the compat arm at saturation shows no gain —
  both re-measured shapes straddle zero — so the option is opt-in and the default is
  unchanged.

## [0.10.2] - 2026-11-22

### Measured

- **The stream-API arm's `finish` event no longer pays a tick of its own** when the same
  `end()` goes on to schedule the stream's close-delivery tick: the finish work rides at the
  head of that tick instead (OPTIMIZATION.md item 45, which pins the cost on the
  per-request `_scheduleFinish` the 0.9.0 `respondWithFD`/finish work added and prices the
  fuse against a measurement-only bypass). The
  event order is node's as before — 'finish' before 'end'/'close', `writableFinished` true at
  the close, the trailers and auto-close shapes untouched. Paired in one session, 3 rounds at
  saturation, stream showcase arm body=0: **1.46 → 1.43 µs/req** (fused samples 1.43/1.45/1.42
  against 1.46/1.46/1.46), node's own stream arm in the same session 7.10–7.14 — the ratio
  moves **~4.9× → ~5.0×**; the compat arm is unchanged (its shape keeps its own tick).

## [0.10.1] - 2026-11-22

### Measured

- **Trailer-less compat responses stage their END_STREAM inside the read batch** instead
  of from the deferred 'wantTrailers' tick (OPTIMIZATION.md item 44). The event path is
  unchanged — 'wantTrailers' still fires, and `addTrailers()` after `end()` in the same
  turn still reaches the wire (pinned against node's unguarded `setTrailer` by two new
  differential tests); only the socket batch the frame leaves in changes. Paired ABBA
  against the pre-change tree, 3 rounds, one session, compat showcase arm at saturation:
  **5.96 → 5.33 µs/req** (samples 5.94/5.96/5.99 → 5.31/5.33/5.34), the stream-API arm
  neutral (1.49–1.54 both); against node's arms measured in the same session (compat
  10.45, stream 7.41) the compat ratio moves **0.57× → 0.51×**.

## [0.10.0] - 2026-11-22

### Added

- **The Duplex state getters on the server `stream`-API `Http2Stream`** — `readable`,
  `writable`, `bufferSize`, `writableBuffer`, `writableEnded`, `writableFinished`,
  `writableLength`, `writableNeedDrain`, `writableObjectMode`, `readableBuffer`,
  `readableAborted`, `readableDidRead`, `readableEncoding`, `readableEnded`,
  `readableFlowing`, `readableHighWaterMark`, `readableLength`, `readableObjectMode`,
  `errored` — and the `headRequest` getter (the value h2lean kept internal as
  `state.headRequest`). Each reports the state the hand-rolled machinery already
  maintains, measured against a live node v26.12.1 server per shape; the stream stays
  on its `stream.Stream` base, so the intrinsic Duplex price of OPTIMIZATION.md item
  41 is not paid by applications that never touch these.
- **`read([n])` and `push(chunk[, encoding])`** on the same stream — a mini-Readable
  over the existing pending queue reproducing node's `howMuchToRead` clamping and the
  EOF error matrix, with origin-aware credit: octets that came off the wire release
  flow-control credit, pushed octets never do (crediting them would advertise a window
  the peer never spent). The flowing-start rules are node's, read out of the bundled
  `readable.js`: a `data` attach resumes on the scheduled-resume tick, and the EOF
  becomes known to the application when `END_STREAM` is processed.
- **`setEncoding()` and `setDefaultEncoding()`** on the read half: the queue merges
  into one string entry at the door, and a wire entry split across the merge keeps its
  credit accounted per slice in the encoding's own lengths.
- **`pipe()` destination tracking with `unpipe(dest)` and `unpipe()`**, behaving as
  node's `Readable.prototype.unpipe` does — a never-piped destination is a silent
  no-op, the blanket form drops the whole list — and a source destroyed mid-pipe now
  tears the dest down as node's Duplex pipe does (`pipe, finish, unpipe, close` on the
  destination), closing the residual that 0.6.0 pinned as a divergence.
- **The async-iteration surface**: `[Symbol.asyncIterator]`, `iterator(options)`,
  `toArray()`, `forEach`, `map`, `filter`, `flatMap`, `reduce`, `some`, `every`,
  `find`, `drop`, `take`, `compose()` and `wrap()`, ported member-by-member from node
  v26.12.1's `createAsyncIterator`, `operators.js` and `compose.js`. The destroy
  semantics are node's as measured identically on majors 22, 24 and 26: a `break` or
  still-active `return()` aborts the stream (`AbortError`, `rstCode` 8 — the
  `autoDestroy:false` rule of core.js:2132), a natural end or
  `destroyOnReturn: false` only detaches. Validation codes are node's
  (`ERR_INVALID_ARG_TYPE` where `pipeline`'s body check fires, e.g. `compose(42)`).
  Two written-up differences: `compose()` refuses a web-stream tail that node composes
  (KNOWN DIVERGENCE, `test/duplex-surface.test.js`), and `writev()` is absent because
  node itself throws `TypeError` for it on this surface. `test/pipe-parity.test.js`
  gained the unpipe spec; `test/duplex-surface.test.js` is new and differential for
  the whole surface.

### Measured

- **The shim series pre/post, paired `GC=1 sh bench/matrix.sh`, ABBA layout, 3 rounds,
  6 samples per arm** (OPTIMIZATION.md item 43): untouched paths cost +1.1…+1.7%
  (`cpuPerReq` 1.21→1.23 stream-GET, 5.50→5.58 compat-GET, 1.33→1.35 TLS-GET), the
  32 KiB download case +3.4% (7.00→7.24 µs, non-overlapping — the series' one real
  cost), the 256 KiB download −1.1%; the upload cases **improved ×3.2–×14.4**
  (32 KiB 20.09→6.25, 128 KiB 90.55→6.27, TLS 32 KiB 46.92→5.17 µs/req) with both
  arms verified to consume every body (20 000/20 000 `end` events on a fixed-load
  h2load run, wire WINDOW_UPDATE parity). Native arms drifted −0.1…−0.6%.
- **The five consumer shapes at their own granularity**
  (`bench/micro/duplex-surface-cost.js`, 300 B upload, same-process loopback): h2lean
  36–40 µs wall/req against node's 54–59 across `'data'`, pull, `for await`,
  `iterator()` and `toArray()`; the iterator family sits within ~2 µs of the event
  shape because its price (item 42) is per chunk pushed, not per request.

## [0.9.1] - 2026-11-21

### Fixed

- **`respond()` and `pushStream()` no longer read `options.sensitiveHeaders`.** node's
  `buildNgHeaderString` consults only the `sensitiveHeaders` symbol hung on the headers
  object itself (`internal/http2/util.js`, read from the bundled source) and ignores any
  option of that name; h2lean honoured both, so an application setting the option got
  never-indexed lines here and indexed lines on node. The extension is dropped, and the
  outbound mark now rides the symbol alone on every path — server `respond`/trailers/
  informational/`pushStream` and client `request`/trailers alike.
- **A `WINDOW_UPDATE` that overflows a send window is a connection error, on both sides.**
  RFC 9113 6.9.1 makes a window past 2^31-1 the connection's problem and node v26.12.1
  agrees in both directions: the server answers the overflowing update with
  `GOAWAY(FLOW_CONTROL_ERROR)` naming the stream in `lastStreamID`, no `RST_STREAM`,
  `ERR_HTTP2_ERROR` on the stream and the session (h2lean reset only the stream and kept
  the connection alive for a peer that had already broken its budget); the client answers
  with `GOAWAY(3)` outbound, `ERR_HTTP2_ERROR` on stream and session, the stream closed
  `rstCode` 2 — its update path had no cap at all and absorbed increments unbounded.
  Pinned for sid 0 and sid>0 on both arms (`test/inbound-limits.test.js`,
  `test/client/client-fatal.test.js`).
- **An inbound `GOAWAY(NO_ERROR)` below the open stream ids now refuses those streams, as
  nghttp2 does.** Measured on a live node v26.12.1 client with two unanswered requests and
  `lastStreamID` 0 against a raw peer: the refusal runs newest-id-first — the reverse of
  the non-zero destroy's ascending order — each stream reporting `ERR_HTTP2_STREAM_ERROR`
  naming `NGHTTP2_REFUSED_STREAM` and closing with `rstCode` 7, with no session-level
  error, then the session closes for good and a second `GOAWAY(0,0)` lands on the wire.
  h2lean left those streams alive at `rstCode` 0, so the graceful close waited on work the
  peer had already disowned. A mark above the open ids refuses nothing; both shapes are
  pinned with identical transcripts on both arms (`test/client/client-goaway-inbound.test.js`).

## [0.9.0] - 2026-11-21

### Added

- **`stream.respondWithFD(fd, headers, options)` and `stream.respondWithFile(path, headers,
  options)`** — the file-response surface of node's `ServerHttp2Stream`, ported step for step
  from the bundled `internal/http2/core.js` (v26.12.1: `respondWithFD`/`processRespondWithFD`/
  `doSendFD`/`doSendFileFD`/`startFilePipe`): a numeric fd or an `fs.promises` `FileHandle`,
  the options copy with its `offset`/`length`/`statCheck` checks (the FD path's 3-argument
  `statCheck` never injects `content-length`, the file path's 2-argument one does), the
  non-regular-file rules (`ERR_HTTP2_SEND_FILE` / `ERR_HTTP2_SEND_FILE_NOSEEK`, seek options
  checked exactly as node's `!== undefined || > 0` pair), `waitForTrailers` marked before the
  fd argument is validated, and the destroy-not-throw error path — `HEADERS_SENT` goes up
  before the fields are validated, so a bad field name leaves `headersSent` true and the peer
  sees the HEADERS followed by `RST(NGHTTP2_INTERNAL_ERROR)`, exactly node's shape. The pump
  shares the session's staging buffer and the reference-queue fast path (`OPTIMIZATION.md`
  item 15) instead of node's C++ `StreamPipe`, so a file body travels as owned buffers by
  reference where node's would. Each guard was measured against a live node v26.12.1 server;
  pinned by the ported upstream suite (`test/upstream/respond-file-*.test.js`,
  `test/upstream/respond-with-fd-finish.test.js`, `test/upstream/timeout-large-write-file.test.js`,
  `test/upstream/file-reset-pending-write.test.js`).
- **The `'finish'` event and the `writableFinished` getter on the server `Http2Stream`.**
  `'finish'` is queued on a nextTick once the writable half has ended with every octet
  accepted by the session (nothing parked on window credit), before any `wantTrailers`/close
  tick, and is never emitted for a stream destroyed before completion — node's Writable
  semantics, measured on a live v26.12.1 server (a clean `respondWithFD` reports `finish`
  after the pump completes and `close` with `writableFinished` true; an abort after
  `respondWithFD` reports only `close` with `writableFinished` false). The file paths mark
  the writable ending themselves, the way node's `processRespondWithFD` `self.end()` does, so
  node's `closeStream` rule — a destroyed file response reports no `'aborted'` — holds here
  too. Pinned by `test/upstream/respond-with-fd-finish.test.js`.

### Fixed

- **`PUSH_PROMISE` now precedes the parent stream's final `DATA`/`END_STREAM` on the wire.**
  node's nghttp2 client refuses a push that arrives after the parent stream's final body: the
  promised stream draws `RST_STREAM(CANCEL)` and no `'push'` event fires (measured with a
  crafted raw-socket server speaking to a real `node:http2` client). nghttp2's send cycle
  flushes control frames before DATA (`nghttp2_session_send`), so a server that promises in
  the same batch as the last body always puts the `PUSH_PROMISE` first; h2lean serialised the
  outbound batch in emit order, so `respond(); end(); pushStream()` put `END_STREAM` before
  the promise and node clients cancelled the push (upstream
  `test-http2-respond-file-push.js` hung on it). `DATA`+`END_STREAM` frames are now recorded
  per stream while the batch is staged; `sendPushPromise` cuts the not-yet-written `END_STREAM`
  frame out and the batch write glues it onto the tail after the flush — nghttp2's
  control-before-DATA tail. The markers only move a frame the push cut out, so every
  pre-existing wire order is unchanged. Pinned by `test/upstream/respond-file-push.test.js`.
- **`respondWithFD(fd)` with no headers argument is a valid response.** node's
  `prepareResponseHeadersObject` guards the field copy on the argument being present and
  defaults the status to 200; h2lean's unguarded `Object.keys` turned the same call into a
  `TypeError` that escaped as `GOAWAY` with that reason and killed the whole session, where a
  live node server answers the request normally (measured; upstream
  `test-http2-respond-file-fd-invalid.js` covers the bare call site).
- **The file pump ends the message itself instead of staging an empty `DATA`+`END_STREAM`.**
  node's pump is C++ `StreamPipe` writing into the nghttp2 handle directly and
  `processRespondWithFD` has already closed the writable half before it starts, so the
  application's `end()` after `respondWithFD` is a no-op and the message ends at pump EOF;
  h2lean's pump shared the application write path, so a stale empty `DATA`+`END_STREAM` went
  out ahead of the pump's body and node clients answered `RST_STREAM(PROTOCOL_ERROR)`
  mid-transfer (upstream sequential `test-http2-timeout-large-write-file.js` failed with it).
  The pump now mirrors `end()`'s body completion without the ended-guard, honouring
  `waitForTrailers` with the same split. Pinned by
  `test/upstream/timeout-large-write-file.test.js`.
- **The server arms the idle timeout on accepted sessions.** node's `connectionListener`
  hands every session accepted while `server.timeout` is set a `session.setTimeout()` whose
  callback reports to the server (`server.emit('timeout', session)`) and destroys the session
  when nobody listens; h2lean left accepted sessions unarmed, so an idle connection never
  timed out. Measured against a live node v26.12.1 server with `setTimeout(500)` before
  `listen`.

## [0.8.1] - 2026-11-21

### Fixed

- **Inbound header objects now carry node's `http2.sensitiveHeaders` symbol.** node hangs the
  internal symbol on every header object it delivers (`util.js` `toHeaderObject`): server
  `'stream'`-event headers, compat `req.headers` and `req.trailers`, stream `'trailers'`, client
  response headers and push-promise headers. Its value is the lowercased names of the field lines
  that arrived as never-indexed HPACK literals (RFC 7541 6.2.3) — one entry per *delivered* line,
  duplicates preserved in arrival order, `[]` when there are none. h2lean returned `undefined`,
  so `headers[http2.sensitiveHeaders]` saw a different shape than on `node:http2`. The decoder
  tags never-indexed literals on a side channel, the names are filtered to the lines the
  application actually receives (fields dropped as illegal are not listed), the list is frozen in
  `shareHeaders` mode, and the array is fresh per object the way node allocates it. The server's
  outbound builders (`respond`/`pushStream`) keep honoring `headers[http2.sensitiveHeaders]` for
  never-indexed encoding, as before. Measured against node v26.12.1; pinned by
  `test/sensitive-headers.test.js` on both stacks.

## [0.8.0] - 2026-11-20

### Added

- **`res.cork()` / `res.uncork()` and the `writableCorked` / `writableHighWaterMark` getters on
  the compat `Http2ServerResponse`.** They delegate to the wrapped stream exactly as node's compat
  layer does (`internal/http2/compat.js`: `cork(){ this[kStream].cork(); }`), so a `(req, res)`
  handler now has the same cork surface as the low-level `stream`-API Http2Stream gained in 0.7.0.
  That stream's cork is a counting stub, so the response inherits the same measured cross-tick
  deferral divergence -- node buffers a corked response and defers its DATA to the wire until the
  count reaches 0 (a live v26.12.1 server receives nothing from `res.write('AAA')` under two corks
  until the second `uncork()`), while h2lean writes straight through. The count and
  `writableHighWaterMark` are parity. Pinned by the compat arms of `test/cork-parity.test.js`.

## [0.7.0] - 2026-11-20

### Added

- **`stream.cork()` / `stream.uncork()` and the `writableCorked` / `writableHighWaterMark`
  getters on the server `Http2Stream`.** These are a counting stub, not Writable's buffering
  cork. node's `Http2Stream` extends Duplex, so `cork()` buffers `write()`/`end()` and defers
  the DATA to the wire until the cork count reaches 0 -- measured on a live node v26.12.1
  server: `write('AAA')` under two corks leaves `writableLength` 3 and the peer receives
  nothing until the second `uncork()`. h2lean's `write()` sends straight through, because the
  per-read socket batch already coalesces a synchronous burst of writes; only the cross-tick
  deferral differs, and that is pinned as a KNOWN DIVERGENCE in `test/cork-parity.test.js`
  (both stacks deliver the same final body). The count itself is parity: `writableCorked`
  starts 0 at the application-visible point, rises 1,2 on two corks, falls 1,0 on two uncorks
  and floors at 0 on a further uncork. `writableHighWaterMark` is node's default Writable one
  -- `internal/http2/core.js` sets no `highWaterMark` on the stream -- read off node itself at
  module load rather than hardcoded, so it agrees on every major (16384 on node 20, 65536 from
  22 on). The rest of the Writable surface (`writev()`, `writableLength`, `writableEnded` and
  the other state getters) is still absent.

## [0.6.0] - 2026-11-20

### Added

- **`stream.pipe()` on the server `Http2Stream`.** The low-level `stream`-API server stream now
  extends `stream.Stream` instead of a bare `EventEmitter`, so `stream.pipe(dest)` forwards the
  request body to a destination -- the one part of node's Duplex surface real code reaches for
  that was missing. The base is `Stream`, not `Duplex`, deliberately: the Duplex machinery (two
  state objects plus the nextTick read loop) is the ~1.2-1.4 us/req cost measured in
  OPTIMIZATION.md item 41, and `Stream.prototype.pipe` supplies the method without it. Measured
  against a live node server (`test/pipe-parity.test.js`): piping the stream as a SOURCE now
  delivers the body in full and finishes the dest, at parity; piping a source INTO the stream
  (the response-write path) already worked, because `write()` returns real backpressure and
  `'drain'` fires when the peer returns flow-control credit. One residual is pinned as a known
  divergence: a stream destroyed mid-pipe leaves the dest at `pipe,close` where node's Duplex
  pipe also emits `finish,unpipe` -- legacy `Stream.pipe` ends the dest only on the source
  `'end'`. The rest of the Duplex surface (`read()`, `unpipe()`, `writev()`, `cork()/uncork()`,
  the async iterator and the `readable`/`writable` state getters) is still absent.

## [0.5.5] - 2026-11-20

### Fixed

- **A non-zero inbound `GOAWAY` destroys the client session.** Only a `NO_ERROR` goodbye
  began the graceful close, so a peer's error code left the session open and a stream
  destroyed afterwards reported the caller's error and framed a reset. node's
  `onGoawayData` (`internal/http2/core.js:770-782`) branches on the code and destroys at
  once with `ERR_HTTP2_SESSION_ERROR(code)` -- but answers `GOAWAY(NO_ERROR)`, because
  "there was no error condition on this side of the session that caused the shutdown".
  Measured on a live node client against a raw frame-decoding peer and now matched:
  - codes 1, 2, 7 and 8 all destroy synchronously. The session and every open stream
    report `ERR_HTTP2_SESSION_ERROR` naming the peer's code, each stream's `rstCode` is
    that code, and the event order is `goaway`, then per stream `error` followed by
    `close` in ascending id order, then the session's `error` and `close`;
  - the wire carries the request `HEADERS` and `GOAWAY(last=0, code=0)` **alone** -- no
    `RST_STREAM` for any stream count, where an application `destroy()` resets all but
    the last open stream. nghttp2 has already closed the streams, so `closeSession`'s
    `stream.destroy` finds no handle to submit through (`core.js:2526`). The nghttp2 half
    was not read; the rule is the measurement across three stream counts;
  - `lastStreamID` does not change this branch: 0, 1, 3 and 5 give the same transcript;
  - `destroyed` is true and `closed` stays false; a request made afterwards is accepted
    rather than thrown and errors `ERR_HTTP2_INVALID_SESSION` with the goaway code as its
    `rstCode`; the debug tail arrives as a `Buffer`, `undefined` when the peer sent none.
  Pinned by `test/client/client-goaway-inbound.test.js`, which also pins the `NO_ERROR`
  control whose `lastStreamID` covers the open streams. This closes the second of the two
  gaps recorded under 0.5.3. A `NO_ERROR` goodbye whose `lastStreamID` is *below* the open
  ids is a separate, still-open gap: node refuses the unprocessed streams itself with
  `REFUSED_STREAM`, h2lean leaves them alive.
- **The resets a `destroy()` submits carry each stream's own derived code.** They were
  framed with the session's goodbye code, so an explicit zero zeroed the resets too.
  `Http2Stream._destroy` (`core.js:2504-2521`) starts from `goawayCode || destroyCode`
  and only falls back to the error when that is zero -- `CANCEL` for node's own
  `AbortError`, `INTERNAL_ERROR` for anything else. Measured and now matched:
  `destroy(new Error('boom'), 0)` frames `RST_STREAM(2)` beside `GOAWAY(0,0)`, and
  `destroy(abortError, 0)` frames `RST_STREAM(8)` beside `GOAWAY(0,0)`, the error captured
  from a request aborted through its own `AbortSignal`.
- **`closed` belongs to `close()` alone.** Both `goaway()` and `destroy()` set it, where
  node sets `SESSION_FLAGS_CLOSED` only in `close()` (`core.js:1657`) and never in
  `goaway()` (`core.js:1602-1618`). Measured on a live node client and now matched: after
  a bare `goaway()` `closed` is false and the next `request()` still reaches the wire
  (h2lean refused it `ERR_HTTP2_GOAWAY_SESSION`); after `destroy()` `closed` is false
  while `destroyed` is true; `close()` sets it synchronously and a second `close()` is a
  no-op, so the goodbye no longer goes out twice. Two companion fixes the flag move
  exposed: the graceful-close gate is re-checked when the outbound batch drains, without
  which a `close()` whose goodbye was still staged when the last stream closed never
  finished; and it now counts the pre-connect request queue as live, the way node's
  `kMaybeDestroy` counts `state.pendingStreams` (`core.js:1689-1691`), so a `close()`
  before the socket connects still lets the drain refuse the pending request
  `ERR_HTTP2_GOAWAY_SESSION` instead of cancelling it.
  Pinned by `test/client/client-destroy-goaway.test.js`.

## [0.5.4] - 2026-11-20

### Fixed

- **`client.destroy()` says goodbye on the wire.** The staged outbound batch was dropped
  outright, so a peer saw a bare socket close where node's `closeSession` terminates the
  nghttp2 session with the derived code (`core.js:1265`) and leaves
  `GOAWAY(last=0, code)` behind. Measured on a live node client against a raw
  frame-decoding peer and now matched:
  - `destroy()`, `destroy(err)`, `destroy(8)` and `destroy(err, 1)` frame
    `GOAWAY(0, 0 / 2 / 8 / 1)` respectively, with no streams open as well;
  - the goodbye is submitted even after a graceful `close()` already sent one -- node
    emits two `GOAWAY` frames in that order, the second carrying the destroy's code;
  - every open stream **but the last** is reset with the session's code first: N open
    streams produce N-1 `RST_STREAM` frames in ascending id order, then the `GOAWAY`.
    Verified for one to four open streams and codes 0, 2 and 8, and a stream the
    application destroyed beforehand is not counted. Why the last stream is exempt lives
    in the C++ layer, which was not read; the rule implemented here is the measurement;
  - nothing goes out before the handshake completes, and the batch reaches the socket
    ahead of the FIN the way `_fatal`'s goodbye does.
  Pinned by `test/client/client-destroy-goaway.test.js`. This closes the first of the two
  gaps recorded under 0.5.3; the non-zero inbound `GOAWAY` gap remains open.

## [0.5.3] - 2026-11-20

### Fixed

- **A client stream destroyed by the application reports node's reset code.**
  `ClientHttp2Stream._destroy` called `session.rstStream(id)` with no code, so every
  application destroy framed `RST_STREAM(CANCEL)` and left `rstCode` at 0. node derives
  the code (`internal/http2/core.js:2503-2522`): a stream whose wire life already ended
  keeps the code it closed with, otherwise the session's `goawayCode || destroyCode` is
  the starting point and an error overrides it -- the session's code first, then `CANCEL`
  for node's own `AbortError`, then `INTERNAL_ERROR`. Measured on a live node client
  against a raw frame-decoding peer, and now matched:
  - `req.destroy()` frames `RST_STREAM(0)` and reports `rstCode` 0 (was 8 on the wire);
  - `req.destroy(new Error(...))` frames `RST_STREAM(2)`, reports `rstCode` 2 and re-emits
    the caller's error unchanged (was 8 and 0);
  - an aborted `options.signal` frames `RST_STREAM(8)` and reports `rstCode` 8. The
    `AbortError` is now a class rather than a plain `Error` carrying the name, because
    node tests `err instanceof AbortError`: an application error merely *named*
    `AbortError` takes the `INTERNAL_ERROR` branch on both stacks;
  - a request body still open is `'aborted'` and then ended before the reset goes out,
    as node's `closeStream` does. `writableEnded` afterwards is true for `destroy()` and
    false for `destroy(err)`, matching node's own Duplex behaviour;
  - a destroy after the stream closed still puts nothing on the wire.
- **`client.destroy(error, code)` normalizes its arguments as node does**
  (`core.js:1622-1637`): a number *is* the code and builds `ERR_HTTP2_SESSION_ERROR` for a
  non-zero one, an error with no code implies `INTERNAL_ERROR`, and an explicit second
  argument wins. The code is recorded as the session's `destroyCode`, so an open stream
  destroyed with the session reports `rstCode` 0 / 2 / 8 / 1 for `destroy()`,
  `destroy(err)`, `destroy(8)` and `destroy(err, 1)` -- all four previously reported 0,
  and `destroy(8)` emitted the number itself as the error. The inbound-reset and
  outbound-refusal paths now reach the same derivation node uses (`closeStream` records
  the code, `destroy()` carries no error, `_destroy` synthesizes
  `ERR_HTTP2_STREAM_ERROR` from it), so a peer's reset code is no longer at risk of being
  overridden by the error branch.
- Known gaps left open and written into `test/client/client-destroy-code.test.js`: node's
  `session.destroy()` also submits `GOAWAY(last=0, code)` and h2lean's does not; and a
  non-zero inbound `GOAWAY` destroys node's session at once (`core.js:781`) while h2lean
  leaves it open, so a stream destroyed after one reports the caller's error and frames a
  reset where node reports `ERR_HTTP2_SESSION_ERROR` and frames nothing. The `rstCode`
  agrees in both.

## [0.5.2] - 2026-11-20

### Fixed

- **An inbound request refusal no longer emits a session `'frameError'`.**
  `lib/session.js` `_streamError` emitted one with the stream id and the error code
  swapped and `DATA` hardcoded as the frame type. node's `onFrameError` is the *send*-error
  path -- its own comment reads "Called by the native layer when an error has occurred
  sending a frame. This should be exceedingly rare." (`internal/http2/core.js:675`) -- and
  emits `(type, code, id)`. Measured on a live node server for a trailer block carrying a
  pseudo-header, a trailer block without `END_STREAM`, a `WINDOW_UPDATE` overflowing the
  send window, a connection-specific request field and an unknown request pseudo-header:
  node emitted no `'frameError'` on the stream or the session in any of the five. The
  outbound refusals (`_refuseSend`, the PUSH_PROMISE bound) keep the event and already had
  node's argument order. `test/request-validation.test.js` now pins the four
  stream-refusal shapes differentially, on both emitters.

## [0.5.1] - 2026-11-20

### Fixed

- **`client.settings()` takes a settings object, as `node:http2` does.** It previously
  called `Buffer.from(payload)`, i.e. it expected a raw SETTINGS payload, so drop-in code
  calling `session.settings({headerTableSize: 4096})` failed with `ERR_INVALID_ARG_TYPE`.
  The method now mirrors node's `settings()` -> `submitSettings()` -> `settingsCallback()`
  (`internal/http2/core.js`), measured against a live node client through a raw
  frame-decoding peer:
  - only the entries the caller named go on the wire, in ascending setting-id order
    rather than the object's key order;
  - the argument checks are node's: `undefined` is legal and submits an empty SETTINGS
    frame, a `Buffer` passes and submits nothing, `null`/a string/an array are
    `ERR_INVALID_ARG_TYPE`, and an out-of-range or wrongly-typed value is
    `ERR_HTTP2_INVALID_SETTING_VALUE` (a `TypeError` carrying `.actual`, plus `.min`/`.max`
    for a range check) -- not `ERR_OUT_OF_RANGE`. A non-function truthy callback is
    `ERR_INVALID_ARG_TYPE`;
  - `maxHeaderSize` is honoured as the deprecated alias of `maxHeaderListSize`, with
    node's warning when the two differ;
  - the callback is deferred to the matching `SETTINGS|ACK` and receives
    `(null, localSettings, duration)`, and `'localSettings'` is emitted on every ACK --
    including the one for the connection's own first SETTINGS frame, which has no
    callback. A submitted value reaches `localSettings` when its own ACK arrives, not at
    submit time (measured for all seven settings: `headerTableSize: 8192` produced events
    `[4096, 8192]`);
  - `duration` is node's monotonic-clock reading in milliseconds, not an elapsed time
    (measured: a submit 120 ms earlier answered with `524545981.423` where
    `Number(process.hrtime.bigint())/1e6` read `524545981.445`);
  - a call made while connecting is deferred to `'connect'` instead of being refused;
  - ten unacked SETTINGS frames are the limit, counting the connection's own first one:
    the next submit sends nothing and destroys the session with
    `ERR_HTTP2_MAX_PENDING_SETTINGS_ACK`, as node does.
- **`client.localSettings` reports the eight keys node reports**, in `getSettings()`'s
  order, with `maxHeaderListSize` and its alias `maxHeaderSize` at `4294967295` -- what
  nghttp2 has in effect on a live client, not the `65535` `getDefaultSettings()` prints.
  The client enforces no inbound header-list bound, so this changes the reported object
  (the one the `settings()` callback hands out), not a guard or the wire.

  Known gap, stated in the `lib/client-session.js` header: node also accepts a
  `customSettings` object of raw id/value pairs and submits those entries; h2lean submits
  the seven standard settings only. `test/client/client-settings-call.test.js` pins every
  rule above differentially against `node:http2`.

## [0.5.0] - 2026-11-20

### Added

- **`options.signal` and `options.waitForTrailers` on `client.request()`**.
  A `ClientHttp2Session.request()` call now accepts `options.signal`: the signal's
  `abort` listener destroys the stream with node's `AbortError` shape (`name`
  `'AbortError'`, `code` `'ABORT_ERR'`, message `'The operation was aborted'`,
  `cause` = `signal.reason`), a non-`AbortSignal` throws `ERR_INVALID_ARG_TYPE`
  synchronously, and an already-aborted signal destroys the stream before any
  frame goes out. The listener is disposed on the stream's `'close'`. Signal
  handling lives on the client request path only, exactly as in node's
  `internal/http2/core.js` -- `stream.respond()` and the compat server API do
  not read a signal on either stack. `waitForTrailers` mirrors node's
  `STREAM_FLAGS_HAS_TRAILERS`: the last DATA leaves without `END_STREAM`,
  `'wantTrailers'` fires before the Duplex `'finish'`, and `stream.sendTrailers()`
  then puts the trailer block on the wire with `END_STREAM` (a block with no fields in
  it sends no header section at all -- see Changed). Calling
  `sendTrailers()` on a stream that was not opened with `waitForTrailers`
  throws `ERR_HTTP2_TRAILERS_NOT_READY`. `test/abort-waitfortrailers.test.js`
  pins every case differentially against `node:http2`.
- **ORIGIN (RFC 8336) and ALTSVC (RFC 7838), both directions**. A server
  session now exposes `session.altsvc(alt, originOrStream)` and `session.origin(...origins)`,
  mirroring node's `ServerHttp2Session` methods and their argument validation exactly (same
  `ERR_HTTP2_ALTSVC_INVALID_ORIGIN`, `ERR_HTTP2_ALTSVC_LENGTH`, `ERR_HTTP2_ORIGIN_LENGTH`,
  `ERR_INVALID_URL`, `ERR_OUT_OF_RANGE` codes; same `kQuotedString` character check on `alt`;
  same 16382-byte budget). A session built with `createServer({origins: [...]})` auto-sends
  one ORIGIN frame at connect, the way core.js `setupHandle` does. Both stacks now also
  parse inbound ALTSVC (frame type 10) and ORIGIN (frame type 12) and emit the client
  `'altsvc'` (`alt, origin, streamId`) and `'origin'` (array) events; a malformed payload
  on either is discarded rather than fatal, as measured on live node. `session.originSet`
  is now a real getter (core.js's `ArrayFrom(initOriginSet(this))`): the TLS seed origin
  (from `socket.servername` or `socket.remoteAddress`, bracketed on IPv6, plus
  `:${socket.remotePort}`, run through `getURLOrigin`), plus every origin a peer asserted
  via ORIGIN. Over h2c it reads `undefined`, matching node's TLS gate. A client session
  accepts `options.maxOriginSetSize` (node default 128, min 0); an inbound ORIGIN that
  would overflow it destroys the session with `ERR_HTTP2_TOO_MANY_ORIGINS`. Node's C++
  `CHECK`-abort on `altsvc(alt)` with neither an origin nor a stream id cannot be reproduced
  in pure JS; h2lean throws `ERR_HTTP2_ALTSVC_INVALID_ORIGIN` for that one degenerate call
  instead (documented in `lib/session.js` beside `checkAltSvc`). `test/altsvc-origin.test.js`
  pins every case differentially against `node:http2`.
- **`session.socket` now returns node's safe socket Proxy**. Both the
  server `Http2Session` and the client `ClientHttp2Session` expose a public
  `socket` that is a `Proxy` over the session, as `node:http2` does: `setTimeout`,
  `ref`, `unref` and `destroy` are re-bound to the session, the raw-socket mutation
  accessors (`write`, `end`, `pause`, `read`, `resume`, `emit`, `setEncoding`,
  `setKeepAlive`, `setNoDelay`) throw `ERR_HTTP2_NO_SOCKET_MANIPULATION` on access,
  and every other property falls through to the underlying `net`/`tls` socket, so
  `session.socket instanceof net.Socket` holds and reads like `remoteAddress`
  work. The proxy is built lazily and dropped (reads `undefined`) once the session
  has closed, matching node's `cleanupSession`. `test/socket-proxy.test.js` pins
  the surface differentially against `node:http2`. Drop-in code that reached for
  `session.socket` (previously absent) now finds node's object.

### Changed

- **`sentHeaders` / `sentTrailers` report the message that went out, not the object the
  application passed.** `respond()` used to store the caller's own map (or the `{}` it
  normalizes no argument to), and a client stream's `sentHeaders` was `null`. Both are now
  node's snapshots, read out of `internal/http2/core.js` (`prepareResponseHeadersObject`,
  the memoized getter at :2225, `sendTrailers`) and `internal/http2/util.js`
  (`prepareRequestHeadersObject` / `prepareRequestHeadersArray`) and measured off a live
  node server and client in one session: a null-prototype map that keeps the caller's key
  spelling and order, `':status'` as the coerced **number** (`'201'` reads back `201`, no
  status reads back `200`), the generated `date` last (absent with `sendDate: false` or
  when the application supplied its own), a repeated name in the flat-array form folded
  into an array of values, and the pseudo-headers `request()` resolved -- appended in the
  order `:method`, `:authority`, `:scheme`, `:path` for an object, prepended in that order
  for an array. A pushed client stream's `sentHeaders` is `undefined` (there is no request
  map to fold), a pushed server stream's is the resolved request map, and `sentTrailers`
  is a null-prototype copy on both sides, `undefined` until a block is sent. The views are
  built on the first read and kept, so the encode path allocates nothing extra and the
  frozen-identity HPACK block cache is untouched; the caller's object is never mutated.
  The client's informational `'headers'` event also carries the raw
  HEADERS frame flags as its second argument, the way node's
  `emit(stream, event, obj, flags, headers)` does. Pinned by
  `test/upstream/sent-headers.test.js` (a port of `test-http2-sent-headers.js`) and
  `test/client/client-push.test.js`.

- **Trailer semantics follow node, on the stream API and on the compat API.** Four rules
  were read out of `internal/http2/core.js` and `internal/http2/compat.js` in one session
  and measured off a live `node:http2` server frame by frame:
  * An **empty** trailer block puts no HEADERS on the wire. The END_STREAM the body
    withheld rides on a zero-length DATA instead (node's compat plain answer:
    `HEADERS/EH, DATA len4 flags 0x0, DATA len0 flags 0x1`; h2lean sent
    `HEADERS flags=0x5 len=0` there, a trailing header section with no fields in it).
  * The compat answer asks for trailers on every response -- `kBeginSend` passes
    `waitForTrailers: true` -- and answers the `'wantTrailers'` callback with the
    response's trailer map. `res.end()` is now node's `stream.end()` and nothing else;
    the block is sent from the callback, so an application that called `addTrailers()`
    still gets its fields after the body and one that did not gets no header section.
  * `stream.sendTrailers()` is node's three synchronous throws in node's order --
    `ERR_HTTP2_INVALID_STREAM`, then `ERR_HTTP2_TRAILERS_ALREADY_SENT`, then
    `ERR_HTTP2_TRAILERS_NOT_READY` -- where the permission to call it comes from the
    `'wantTrailers'` callback (`state.trailersReady`), not from the `waitForTrailers`
    option. A call that arrived before the callback used to emit a stream `'error'`.
  * A stream that still owes a trailer block is not finished: `localClose` no longer lets
    the peer's END_STREAM close it. Without that, a compat answer with no body against an
    unread request put HEADERS on the wire and nothing after it, and the client waited for
    an END_STREAM that never came.
  KNOWN DIVERGENCE, one error name: a second `sendTrailers()` in the same turn as the
  first reports `ERR_HTTP2_TRAILERS_ALREADY_SENT` on node and `ERR_HTTP2_INVALID_STREAM`
  here, because node defers the trailer submit to a `setImmediate` while h2lean frames it
  in the call. AGENTS.md §10 / CONTRIBUTING.md §5. Pinned by
  `test/upstream/trailers.test.js` (ports of `test-http2-trailers.js` and
  `test-http2-no-wanttrailers-listener.js`), which compares the whole transcript.

### Fixed

- **A client stream reset by the peer now tears down the way node's does.** Three things
  were missing, all in `onStreamClose` / `closeStream` / `_destroy`
  (`internal/http2/core.js`). A `RST_STREAM(NO_ERROR)` is a clean end, not a discard: node
  pushes null and defers the destroy to `'end'` ("Preserve buffered reads after a clean
  reset"), so the buffered body is delivered and `'end'` fires before `'close'` with
  `rstCode` 0 — h2lean destroyed at once and never reported `'end'`. A reset that finds the
  request body still open emits `'aborted'` and ends the writable half, so `'finish'` fires
  and `writableEnded` is true; h2lean reported neither and left `writableEnded` false.
  And `_destroy` pushes null unconditionally, which is why `CANCEL` (8) also reaches
  `'end'` while an error code does not — `destroy(err)` skips `'end'`, `destroy()` does not.
  The client stream now carries node's `aborted` flag, and `_pump` settles the writable
  half of a reset stream without framing: nghttp2 refuses DATA and HEADERS on a closed
  stream, where h2lean put an `END_STREAM` on the wire for a stream the peer had already
  reset. Measured on v26.12.1 against a raw peer over the nine reachable combinations of
  code (0, 1, 8), `END_STREAM` ahead of the reset or not, and the request body ended or
  not: every transcript now matches, event order included. The unread-body case is a wait
  on both stacks — no `'end'` and no `'close'` until the body is consumed — and is pinned
  as one. Pinned by `test/client/client-rst.test.js` and by
  `test/upstream/large-write-destroy.test.js`, a port of node's
  `test-http2-large-write-destroy.js` (a 60000-octet write then `destroy()`, against a
  content-length promise of 120000): the wire was already identical on both arms —
  HEADERS, four DATA frames, `RST_STREAM(0)` — and only the client's reading of it
  differed. A body over the send window is pinned beside it: `write()` reports
  backpressure and 65535 octets reach the client before the reset ends the message.
  One divergence is written down rather than closed: a stream leaves the client session's
  map at `END_STREAM`, where node keeps it until the Duplex is destroyed, so a reset
  arriving after a completed response never reaches a stream whose body was never ended
  or whose response is still buffered unread — node reports `aborted`/`finish`/`close`,
  h2lean waits. Recorded in `lib/client-session.js` and excluded from the new test.

- **An outbound header block over the session's `maxSendHeaderBlockLength` is now refused,
  the way nghttp2 refuses it.** h2lean put any block on the wire however large; node
  compares an *estimate* against a per-session bound at frame-prep time
  (`nghttp2_hd_deflate_bound` = `12 + 12*fields + Σ(name.length + value.length)`, plus
  `NGHTTP2_PRIORITY_SPECLEN` = 5 for HEADERS and 0 for PUSH_PROMISE, against
  `NGHTTP2_MAX_HEADERSLEN` = 65536 by default). The estimate counts JS string lengths, not
  UTF-8 octets — measured on v26.12.1, values of `é` (2 octets/char) and `€` (3) fall on the
  same line as `X`. For `{'test-trailer': 'X'.repeat(n)}` the estimate is `41 + n`: under
  `maxSendHeaderBlockLength: 200`, n=159 is served and n=160 refused; under the default,
  n=65495 is served and n=65496 refused. The option is taken on a `typeof === 'number'` test
  with no range check and coerced to uint32 (`updateOptionsBuffer`,
  `internal/http2/util.js`) — measured, 200.9 bounds like 200 and -1 like 4294967295.
  The refusal is not a throw: `respond()`, `sendTrailers()` and `additionalHeaders()` return
  normally, the stream emits `frameError(1, 6, sid)`, and a turn later it closes with
  `ERR_HTTP2_STREAM_ERROR` / `Stream closed with error code NGHTTP2_FRAME_SIZE_ERROR` and
  `rstCode` 6 while the session closes behind it (node's `onFrameError`). A refused
  *response* block also stops the body: nghttp2's response-DATA predicate requires a stream
  opened by a sent response HEADERS, so `end('hello')` puts no DATA out either. A refused
  *informational* block stops nothing — the final response still goes out and the stream
  closes with `rstCode` 0. The estimate is compared when the block is framed, so a trailer
  block stashed behind a body that did not fit the send window is refused when the queue
  drains — measured, the same transcript with a 200 000-octet body ahead of the 64 KiB
  trailer, and no `'end'` on the client because the `END_STREAM` the trailers carried never
  went out. One divergence is written down rather than closed: with no reader
  on the request half, node's unread-request auto-close reaches the stream before the
  deferred error close and reports 0 where h2lean reports 6, because the two schedule the
  same pair in opposite orders. Pinned by
  `test/upstream/exceeds-server-trailer-size.test.js`, a port of node's
  `test-http2-exceeds-server-trailer-size.js` with both sides of the bound, the multi-byte
  values and the option coercion asserted against node's measured transcript first.

- **The same outbound bound now applies to a client's request and trailer blocks and to a
  server's `PUSH_PROMISE`.** `connect()` accepts `maxSendHeaderBlockLength` (it was read on
  the server only, and silently ignored on the client), with the same `typeof === 'number'`
  gate and uint32 coercion. The estimate is accumulated in the pass that already sizes the
  encoder scratch and carried in the request-block cache, so a cached block is bounded like
  a fresh one. Which stream closes on the refusal is nghttp2's prep-error path, and it
  differs per frame kind — all three measured on v26.12.1:
  - a **request HEADERS** opens the stream, so nghttp2 closes it itself with
    `NGHTTP2_REFUSED_STREAM`: `frameError(1, 6, sid)`, `ERR_HTTP2_STREAM_ERROR` naming
    `NGHTTP2_REFUSED_STREAM`, `rstCode` **7**, session close, and **nothing on the wire** —
    the server sees no stream at all. For a request with a pinned one-character
    `:authority` the estimate is `120 + n`; under a bound of 200, n=80 is served and n=81
    refused.
  - a **client trailer HEADERS** is submitted on a stream that is already open, so nghttp2
    closes nothing and node's deferred `close(6)` lands: `rstCode` **6**, and
    `RST_STREAM(6)` does go out — the peer reports `ERR_HTTP2_STREAM_ERROR` / 6. One field
    `'x-big'` gives `34 + n`; under a bound of 150, n=116 is served and n=117 refused.
  - a **PUSH_PROMISE** rides on the parent's id, so `frameError(5, 6, parentSid)` lands on
    the *parent* while the *promised* stream closes with `ERR_HTTP2_STREAM_ERROR` /
    `NGHTTP2_INTERNAL_ERROR`, `rstCode` **2**. The parent's own response still goes out and
    closes it with `rstCode` 0, and the client never sees a push. `pushStream()`'s callback
    still runs with no error and still receives the stream object: node hands the callback
    to `process.nextTick` and the send loop refuses the frame after that tick, so the
    promised stream's `respond()`/`end()` submit into a closed stream and reach no wire.
    No priority spec, so five fields give `121 + n`; under a bound of 150, n=29 is pushed
    and n=30 refused, and under the default n=65415 / 65416.
  Pinned by `test/outbound-bound.test.js`, which asserts node's measured transcript first
  for every case. The GOAWAY echo is deliberately not recorded there: whether the peer's
  GOAWAY arrives before the local session finishes closing is a scheduling race, and node's
  server sends two where h2lean sends one.
- **A header block that does not fit one frame carries `END_STREAM` on its HEADERS frame,
  not on the CONTINUATION that finishes it.** Both senders (`lib/session.js sendHeaders`,
  `lib/client-session.js _sendHeaders`) put the flag on the last CONTINUATION and left the
  HEADERS at `0x0`. RFC 9113 §6.2 makes the CONTINUATION frames part of the HEADERS frame,
  §5.1 says they cause no state transition, and §8.1 states it outright for trailers: the
  sequence starts "with a HEADERS frame ... where the HEADERS frame bears an END_STREAM
  flag". Measured on node's wire for a 20 000-octet trailer value: `HEADERS sid 1 flags 0x1
  len 16384`, then `CONTINUATION flags 0x4`. No receiver that follows the RFC accepted the
  old placement — measured across all four stack pairings, a node client answered an h2lean
  server with `ERR_HTTP2_STREAM_ERROR` and `rstCode` 1 (`PROTOCOL_ERROR`) after the response
  headers, and an h2lean client against an h2lean server received the trailers and then
  waited forever: no `'end'`, no `'close'`. All four pairings now report
  `response, end, trailers, close:0`. Pinned by `test/header-split.test.js`, which asserts
  the frame/flag sequence on both arms and the four-pairing round trip. A third path frames
  a trailer block — one stashed behind a body that did not fit the send window, framed when
  the queue drains — and it put the whole block in a single HEADERS however large, with no
  CONTINUATION at all. It goes through `sendHeaders` now. Measured with a 200 000-octet body
  ahead of a 20 000-octet trailer value: node serves the exchange, while h2lean's peer
  answered `ERR_HTTP2_ERROR` and never saw `'end'`. Pinned by a second four-pairing case in
  the same file.
- **A stream ended by `RST_STREAM` reports node's error, and a graceful reset or a client
  abort reports none.** node's rule is one line (`internal/http2/core.js:2543`): an error is
  built only when the code is neither `NGHTTP2_NO_ERROR` (0) nor `NGHTTP2_CANCEL` (8), and
  its message is `Stream closed with error code <name>` from the C++ `nameForErrorCode`
  table. Measured off a live node client and a live node server, one reset per code, all 14
  codes plus 14, 100 and 4294967295 (outside the table the message names the number). Two
  gaps closed: a client stream answered *every* code with `ERR_HTTP2_STREAM_ERROR` and the
  message `HTTP/2 stream error`, including 0 and 8, which node does not error on at all; and
  a server stream answered a peer's reset with `'close'` and no `'error'` for any code.
  Both sides now share one factory (`lib/stream.js streamErrorOf`, names in
  `lib/frames.js ERROR_NAMES`). An inbound reset is still not a `'frameError'` on the stream
  or the session. Pinned by `test/rst-error.test.js`, which drives a raw peer and compares
  the full transcript on both arms for every code.
- **A `421 Misdirected Request` answer now removes the origin it was served on from
  `session.originSet`** (RFC 8336 §3.2; node's `emitStreamEvent`). The client session
  records the origin each request is really sent for — an explicit `:scheme` and
  `:authority`/`host` in the request's own headers win over the session's, the order core.js
  `prepareRequestHeadersObject`/`getAuthority` uses — and the first response `HEADERS` with
  `:status` 421 deletes that origin. Before this, the refused origin stayed in the set, so
  an application that reads `originSet` to pick an authority kept choosing the one the server
  had just rejected. Over h2c nothing changes; `originSet` reads `undefined` there on both
  stacks. Pinned by `test/upstream/origin.test.js`.
- **`session.altsvc()`, `session.origin()` and `connect({ maxOriginSetSize })` now produce
  node's error strings.** Three paraphrases were visible to code that matches on
  `error.message`. A non-string argument said `Received object` where node names the value
  (`Received an instance of Array`, `Received type symbol (Symbol(x))`,
  `Received function namedFn`, a string truncated at 28 characters): node's
  `determineSpecificType` and `addNumericalSeparator` are ported in `lib/session.js` and
  shared with the client option check. The length errors said "16382 octets" where node says
  "16382 bytes". And `maxOriginSetSize` reported one error class for every bad value where
  node splits `ERR_INVALID_ARG_TYPE` (a non-number) from `ERR_OUT_OF_RANGE` (`NaN`, negative).
  Verified against `node:http2` in one session — a 26-call `altsvc` matrix, the `origin`
  validation list, and a 17-value `maxOriginSetSize` sweep, 0 message differences — and
  pinned by `test/upstream/altsvc.test.js`, `test/upstream/origin.test.js` and
  `test/upstream/origin-set-max-size.test.js`.
- **A client session's teardown now follows node's lifecycle rules in four places**, all
  read out of `internal/http2/core.js` and measured on v26.12.1:
  - `request()` on a destroyed or closed session **returns a stream that errors and closes**
    instead of throwing. node keeps argument validation synchronous but captures the
    session-state failure and dispatches `process.nextTick(requestOnError)` —
    `this.destroy(error)` (:1836-1844, :1930-1931) — so a retry issued from a stream callback
    does not throw before the session's lifecycle handlers run. A destroyed session gives
    `ERR_HTTP2_INVALID_SESSION`, a closed one `ERR_HTTP2_GOAWAY_SESSION`, both on the
    stream's `'error'` and followed by `'close'`.
  - `ping()`, `settings()`, `goaway()`, `setNextStreamID()` and `setLocalWindowSize()` throw
    `ERR_HTTP2_INVALID_SESSION` once the session is destroyed. Each opens with that guard in
    node; h2lean had none, so the calls silently succeeded (and `settings({})` failed later
    with an unrelated `ERR_INVALID_ARG_TYPE`).
  - A request **abandoned while the socket is still connecting submits nothing**. node's
    `requestOnConnect` returns early when the stream's session reference is gone, and
    `_destroy` clears it (:2546), so `req.destroy()` or an aborted signal before `'connect'`
    leaves no stream on the server. A session closed in the meantime refuses the queued
    request with `ERR_HTTP2_GOAWAY_SESSION` rather than sending it.
  - When the socket closes, **every live and pending stream is closed with
    `NGHTTP2_CANCEL`** before the session closes (`socketOnClose`, :3653), and CANCEL is not
    an error (:2543). Without the sweep a request whose HEADERS went out but whose answer
    never came stayed live forever: the session emitted `'close'` while the stream was still
    open and never destroyed. Measured on a server that destroys its session from its
    `'stream'` handler — node reports the request's `'close'` with `rstCode` 8, h2lean left
    `req.destroyed` false indefinitely.
  Pinned by `test/upstream/client-destroy.test.js`, a port of node's
  `test-http2-client-destroy.js`: all nine blocks, each asserted against node's measured
  transcript first. The raw-socket destroy upstream reaches through the internal `kSocket`
  symbol is re-expressed with the public `options.createConnection`. The session-level
  `AbortSignal` block needed no implementation — node's http2 core wires a signal only on
  the request path, and `connect(url, {signal})` works through `net`/`tls`, which both
  stacks already pass the option to; the h2c and h2s transcripts are identical. The
  request's `rstCode` in the destroy-before-goaway block is deliberately not recorded: it
  depends on whether the GOAWAY echo lands before the socket dies, the race
  `CONTRIBUTING.md` §5 describes.

### Measured

- **The native-Duplex server stream question is settled with the true arm, not a
  proxy** (`bench/micro/duplex-native-ab.js`, OPTIMIZATION.md item 41). A patched
  copy of `lib/` (`duplex-native-variant.patch`, built and applied by the harness)
  makes `Http2Stream extends Duplex` in node's native shape; three arms (lean EE /
  native Duplex / node:http2), four cases, ABCCBA x3, server cpuPerReq, SINK/req
  verified equal. Medians lean -> duplex: GET 0 B 2.192 -> 3.383 us/req (x1.54),
  GET 1 KB down 3.243 -> 3.891 (x1.20), POST 1 KB up 2.758 -> 3.993 (x1.45),
  POST 16 KB up 9.130 -> 9.535 (x1.04); spreads 0.065-1.211 us. The +1.2 us on
  small requests matches the three-arm micro's ~1.4 us intrinsic prediction, so
  the EventEmitter design stands and the parity route stays a lazy shim, not
  `extends Duplex`. No library change.

## [0.4.2] - 2026-11-19

### Added

- **A third client benchmark arm: `@passcod/faith`** (`bench/client/`), the
  Rust/reqwest-backed fetch client, driven by the same nghttpd responder, slot
  loop and cpuPerReq metric as the node:http2 and h2lean arms. Added to check
  faith's README claim that it is faster than node:http2: on this matrix it is
  3-8x slower per request, and two committed probes show why both results are
  honest. `tools/probe-faith-tls.js` rules out the TLS asymmetry (all three
  clients on the same TLS+ALPN nghttpd: TLS costs the JS arms ~11-14 µs/req at
  16 KiB, faith stays ~4-5x above them). `tools/probe-faith-shape.js` replicates
  faith's own bench — an IN-PROCESS node:http2 server judged by wall-clock rps,
  not CPU — where faith does win on 64 KiB bodies (14.2k vs 7.1k req/s at c64)
  by moving TLS/HPACK/framing onto Rust threads off the shared event loop,
  while still paying more total CPU and losing at 1 KiB. The arm is a
  whole-client comparison, not a shape-identical one: faith 1.1.0 has no h2c
  prior knowledge, so its arm alone runs nghttpd with TLS+ALPN, one pooled
  Agent per connection group replaces the pinned sockets, and a fetch +
  body-reader loop replaces `sess.request()`. `tools/probe-faith.js` pins the
  transport facts; the server certificate is a new serverAuth fixture pair,
  because rustls rejects the existing test fixture's missing EKU extension.
  The package is a devDependency only — the library never requires it.

### Fixed

- **`session.request(headers, null)` now throws a `TypeError`** where it used to be
  silently accepted — the closer shape to node, whose `assertIsObject(options)` throws
  `ERR_INVALID_ARG_TYPE` there (measured live; the code and message still differ).
  The unread `{ ...options }` defensive copy is gone: node spreads options because it
  validates and then mutates the copy for priority options, h2lean only reads
  `endStream`, so the copy had no reader — one object allocation per request removed
  (the speed effect measured inside noise, so no performance claim).
  `test/client/client-session.test.js` pins the synchronous throw on both stacks.

## [0.4.1] - 2026-11-19

### Fixed

- **Upstream push-test parity.** The portable push files of node's own suite
  (`test-http2-*` with `pushStream` / `createPushResponse` / `captureRejections`, tag
  v26.12.1) are ported to `test/upstream-push.test.js` — 16 tests, each run against both
  stacks, h2lean and `node:http2` as the opposing peer. The fixes below are what the port
  found.
- **Compat `res.createPushResponse(headers, callback)`** — server push over the
  `(req, res)` API, with node's order: callback validation, closed-response check,
  `pushStream` with empty options (`test/upstream-push.test.js`).
- **`captureRejections` routing for push** — with `EventEmitter.captureRejections` on, a
  rejecting `'stream'` listener now destroys that stream (the pushed one for a push) and
  every other rejecting event destroys the session, the way node's
  `captureRejectionSymbol` handlers do; the server and client sessions both route it.
- **Client `maxReservedRemoteStreams`** (default 200, like node): a PUSH_PROMISE that
  would exceed the limit is answered `RST_STREAM(CANCEL)` on the promised id and the
  stream is never emitted.
- `remoteSettings.enablePush` / `enableConnectProtocol` are booleans, the way node's
  `getUnpackedSettings` reports them (`value !== 0`, internal/http2/core.js:3786) — a
  listener doing `settings.enablePush === false` now sees what node shows.
- A client stream's `rstCode` is initialised to `0` (`NGHTTP2_NO_ERROR`, core.js:2152):
  a stream closed without a reset now reports `0`, not `null`.
- A rejection routed to a pushed stream whose two halves completed in the same turn no
  longer loses its `'error'` event — node's push streams run `autoDestroy: false` so its
  `destroy(err)` always reaches a live Duplex; h2lean's completion-driven auto-destroy
  could swallow it (the upstream capture-rejection block-4 shape, measured against live
  node).

## [0.4.0] - 2026-11-18

### Added

- **Client PUSH_PROMISE reception.** `connect()` now accepts server pushes by default
  (`enablePush: true` in the client's local settings, matching node). The session emits
  `'stream'` with `(pushedStream, requestHeaders, flags)` when a PUSH_PROMISE arrives;
  the pushed stream emits `'push'` (not `'response'`) for its response headers. The
  pushed stream's writable half is pre-ended (`writableFinished === true` at the event).
  CONTINUATION-split promise blocks are reassembled. Destroying the pushed stream sends
  `RST_STREAM(NO_ERROR)`; late frames for it are silently ignored. A PUSH_PROMISE
  received with `enablePush: false` is `GOAWAY(PROTOCOL_ERROR)`, as node does.
  Pinned by `test/client/client-push.test.js` (10 differential tests against node's
  own server and cross-stack round trips).

## [0.3.0] - 2026-11-18

### Added

- **Server push: `stream.pushStream(headers, options, callback)` and `stream.pushAllowed`.**
  The server can now promise resources to the client via PUSH_PROMISE (RFC 9113 6.6).
  `pushAllowed` reflects the client's SETTINGS_ENABLE_PUSH; `pushStream` validates
  request-style pseudo-headers, fills defaults from the parent request (`:method` GET,
  `:authority`, `:scheme`, `:path` '/'), reserves sequential even stream ids, splits
  oversized promise blocks into CONTINUATION, and delivers the pushed stream via
  `callback(null, stream, headers, 0)` on the next tick. Synchronous throws:
  `ERR_HTTP2_PUSH_DISABLED`, `ERR_HTTP2_NESTED_PUSH`. HEAD implies `endStream`.
  The pushed stream's readable side is pre-ended (no request body); the application
  answers it through the normal `respond()`/`write()`/`end()` path. Inbound
  RST_STREAM/WINDOW_UPDATE on locally-pushed even ids are accepted; GOAWAY
  last-stream-id is not moved by push. Pinned by `test/server-push.test.js`
  (14 differential tests against node's own client).

## [0.2.6] - 2026-11-18

### Added

- **`performServerHandshake(socket, options)`** — a server `Http2Session` over a socket the
  caller already holds, with no server object, as node's does (`initializeOptions` +
  `new ServerHttp2Session(options, socket, undefined)`). It speaks the `stream` API only (no
  compat layer, because there is no server to attach one to), accepts a `net.Socket`, a
  `TLSSocket` or any generic `Duplex` (`stream.duplexPair()` works), and matches node on the
  socket-lifetime behaviour measured off v26.12.1 (`tools/probe-handshake.js`): a
  still-connecting socket is waited for, a paused socket's buffered octets are drained, and
  binding a socket twice throws `ERR_HTTP2_SOCKET_BOUND`. `options`/`options.settings` are
  validated with node's `ERR_INVALID_ARG_TYPE` codes, and only the asked-for settings are
  advertised to the peer. Pinned by `test/server-handshake.test.js`, whose scenarios mirror
  node's own `test/parallel/test-http2-perform-server-handshake.js`.

### Fixed

- **A server session's `'connect'` event now fires at setup with `(session, socket)`, as
  node's does.** It previously fired when the peer's preface arrived and carried no
  arguments; node emits it from `setupHandle` on the next tick after the session is bound,
  before any frame is read (`tools/probe-handshake.js` CASE1/CASE6).
- **A cleartext server session reports `alpnProtocol === 'h2c'`, as node's does.** It was
  `null` before; node reads `'h2c'` for a non-encrypted session.

## [0.2.5] - 2026-11-15

### Fixed

- **A server stream nobody read the request of is now auto-closed when the response
  finishes, as node does.** node's `Http2Stream[kMaybeDestroy]` closes such a stream from
  the writable side's `'finish'` — on the wire `RST_STREAM(NO_ERROR)` right after the
  response — while h2lean held it until the peer ended its half, so a peer that sent
  HEADERS without END_STREAM and never any DATA kept a stream (and its `_liveStreams`
  slot) open until the idle timeout. The node predicate is ported (`lib/stream.js`
  `_maybeAutoClose`): it fires only when the response is fully written, no trailer was
  requested or sent, and the request half was never read or flowed — reading the request,
  pausing it or `stream.on('data')` all stop the auto-close, exactly node's `didRead`
  boundary. Measured against node with `tools/probe-stream-teardown.js` across all five
  request shapes; the teardown event order (`'end'` before `'close'` on the unread half)
  matches node's trace as well.

- **A malformed trailer on a live stream is a stream error, as on node.** The refusal of
  the trailer block (a pseudo-header in it, or the missing-END_STREAM shape) now closes
  the stream object — the application sees `ERR_HTTP2_STREAM_ERROR` on `'error'` and then
  `'close'`, and the closed stream suppresses the unread-request auto-close, so the peer
  receives exactly one `RST_STREAM(PROTOCOL_ERROR)` — the shape measured on node
  (`tools/probe-trailer-rst.js`). h2lean previously reset the wire without touching the
  stream object, leaving a zombie stream that then also emitted the auto-close's second
  `RST(NO_ERROR)` behind the refusal.

## [0.2.4] - 2026-11-13

### Fixed

- **The GOAWAY for a refused header block names the block's stream as its last-stream id, as
  node's does.** nghttp2 opens the stream when the HEADERS frame is accepted — after the
  length, padding and priority checks, before the block is decoded — so when the block is
  refused (an undecodable one, a header list over `maxHeaderListSize`), node's GOAWAY names
  that stream id while h2lean named only the streams a stream object was made for — 0 here.
  The last-stream id is the retry boundary a client reads: the lower id told the peer it may
  resend a request that was already acted on. Control frames refused above the line and frames
  refused before the acceptance point (over `maxFrameSize`, malformed padding) do not move the
  id — measured on both stacks, the boundary is exact.

## [0.2.3] - 2026-11-13

### Fixed

- **A second `respond()` no longer emits `'error'` on the stream.** Node's `respond()` only
  throws `ERR_HTTP2_HEADERS_SENT` ("Response has already been initiated.") when the HEADERS
  went out already — internal/http2/core.js has no emission — while h2lean also emitted
  `'error'` on the stream, which on a stream without an `'error'` listener turned the
  application's own (catchable) throw into an uncaught exception node never produces. The
  emit is gone and the message text matches node's.

## [0.2.2] - 2026-11-13

### Added

- **The outbound half of the strict-single-value rule.** Node throws `ERR_HTTP2_HEADER_SINGLE_VALUE`
  when the application hands it a repeated single-value field or a multi-element array on one —
  in the object and the flat-array form, on `request()` (client) and on `respond()`/`trailers`
  (server), for regular and pseudo-headers alike — and h2lean used to encode both copies, or
  spread the array, onto the wire. The check now runs before any octet exists, and the new
  `strictSingleValueFields` option (default `true`, validated as a boolean at
  `createServer`/`connect` time like node's `validateSessionOptions`) turns the rule off. The
  message text matches node's byte for byte; nested-pair input still raises the same `TypeError`
  node raises. Pinned by a differential test on both stacks, strict and opt-out.

### Fixed

- **A repeated single-value field keeps the first copy, as on node.** When a peer put two
  copies of one of node's ~40 single-value fields (`authorization`, `content-type`, `date`,
  `user-agent`, …) on the wire, h2lean joined the values with ", " — so the application read
  a value no downstream HTTP/1.1 translator agrees with, the CVE-2020-8287 shape on the
  reading side. Node's `toHeaderObject` keeps the first copy and ignores the rest
  (`kSingleValueFields`, internal/http2/util.js), and h2lean now does the same, on the
  server (request headers) and the client (response headers) alike. `cookie` still joins
  with `"; "` and `set-cookie` still accumulates into one array — both measured to sit
  outside node's set. Pinned by a differential test that sends the duplicates raw and
  compares what each stack hands the handler.

## [0.2.1] - 2026-11-13

### Fixed

- With `allowHTTP1` live, a **`removeListener` now takes the handler off the HTTP/1 side
  too**. Node serves both protocols from one listener list, so a handler the application
  removes stops seeing requests of either kind; the 0.2.0 mirror was one-way and the
  removed handler kept firing for HTTP/1.1 connections (double execution if a replacement
  handler had been added). A `once` listener now fires at most once across both protocols,
  the way node's single emitter does. `removeAllListeners` remains unmirrored — it fires
  no per-listener hook — recorded in the `lib/server.js` header comment.

## [0.2.0] - 2026-11-13

### Added

- **`createSecureServer({ allowHTTP1: true })`** — the HTTP/1.1 fallback: the ALPN list
  becomes `['h2', 'http/1.1']`, a connection negotiating `http/1.1` (or offering no ALPN at
  all) is served by an embedded `node:http.Server` configured from **`http1Options`**
  (the option bag node passes to its HTTP/1 server, with the deprecated top-level
  `Http1IncomingMessage` / `Http1ServerResponse` names migrating into it the way node's
  DEP0202 does), and one `request` handler — or `upgrade`, `checkContinue`, `connect`,
  `clientError` listener — receives both kinds of request. With the fallback off, a
  no-ALPN connection now gets node's `unknownProtocol` event, or the 403 text node sends
  when nobody listens, instead of a silent destroy; the socket is bounded by
  `unknownProtocolTimeout` (default 10000). Probed off a live node v26.12.1 server and
  `internal/http2/core.js` in one session; node serves the fallback from the same emitter
  via a private mixin h2lean cannot reach, so the one-listener behaviour is carried by a
  `newListener` mirror — a `removeListener` does not unmirror (see the `lib/server.js`
  header comment).

### Changed

- A TLS connection that offers **no ALPN is no longer accepted as an HTTP/2 session**.
  Node's `connectionListener` routes it to the HTTP/1 fallback / `unknownProtocol` path —
  measured: a no-ALPN client speaking HTTP/1.1 receives node's `HTTP/1.0 403 Forbidden`
  text, never a session — and h2lean's old rule (it attached a session, documented as
  "h2 prior knowledge over TLS") was written down against that measurement in error. Pinned
  by `test/allow-http1.test.js` on both stacks.

## [0.1.1] - 2026-11-11

### Fixed

- The 0.1.0 tarball was cut before the `h2lean` name had reached the shipped code: the
  not-implemented error carried `err.code === 'ERR_H2LITE_NOT_IMPLEMENTED'` and the
  published `repository.url` still pointed at the previous repository. Both are
  `h2lean` now, so a handler that switches on the code has to match the new string
  (`lib/client.js`, `lib/server.js`).

## [0.1.0] - 2026-11-09

First public release.

### Added

- **Server**: `createServer` (h2c) and `createSecureServer` (h2s over `node:tls`,
  with node's ALPN rules — the offered list is forced to `['h2']`), both serving the
  stream API (`'stream'`, `Http2Stream`) and the compat (`req, res`) API.
- **Client**: `connect()` over both transports — h2c over `net`, TLS over `tls.connect`
  with the same ALPN handling node's client has, the preface deferred to
  `secureConnect`, certificate validation delegated to `node:tls`.
- **The rest of the `node:http2` surface**: settings pack/unpack (`HEADER_TABLE_SIZE`
  and the other RFC 9113 settings included), all of the module's constants re-exported
  from `node:http2`, `getDefaultSettings`. Server push and `performServerHandshake` are
  the one deliberate gap: they throw `ERR_H2LEAN_NOT_IMPLEMENTED` rather than answering
  wrong.
- **Zero runtime dependencies.** The library is importable with nothing installed;
  `engines` is node >= 20 (measured against node v26.12.1). The differential suite
  runs green on node 20, 22 and 26: it pins h2lean to the node 24+ verdicts and lets
  the `node:http2` arm answer whichever verdict its bundled nghttp2 produces, because
  the pre-24 bundle reports some protocol failures differently (`INTERNAL_ERROR` where
  node 24+ maps them to `PROTOCOL_ERROR`, a `GOAWAY` code 2 instead of 1).

### Performance

All numbers are paired: h2lean and `node:http2` on the same host, in one session,
ABBA-interleaved, `cpuPerReq` as the metric — re-measurable with
`node bench/showcase/matrix.js` and `node bench/client/matrix.js`
([PERFORMANCE.md](./PERFORMANCE.md) has the full tables, the load shape and the noise).

| workload | versus `node:http2` v26.12.1 |
|---|---|
| server, headers only (stream API) | **~8× less CPU**, ~6.8× more req/s |
| server, 16 kB body | ~2.5× less CPU |
| server, 256 kB body | parity |
| client, headers only | ~3.4× less CPU |
| client, 16 kB body | ~1.7× less CPU |
| client, 256 kB body | parity |

h2lean also outperforms a uWebSockets.js (C++) HTTP/1.1 arm on the header-bound
no-payload case (`bench/showcase/`).

### Compatibility

- Compatibility is **surface level and differential**: names, argument shapes, event
  orders and wire-visible frame sequences (`rstCode`/`goawayCode` included). The suite
  runs the same application script against `node:http2` and against h2lean and compares
  the transcripts (`test/diff-harness.js`).
- Conformance: h2spec 2.6.0 — **146/146**, the same verdict as node's own run
  (`npm run spec`).
- The handful of deliberate, written-down divergences are listed in the header comments
  of `lib/server.js` / `lib/compat.js` and in `CONTRIBUTING.md` §5 — none is silent.

### Security

([SECURITY.md](./SECURITY.md) is the full threat model.)

- **Request smuggling** (translation desync, the CVE-2020-8287 family): field names must
  be lower-case tokens, values may not contain NUL/LF/CR, the five connection-specific
  fields are refused in both directions (RFC 9113 8.2.2, 10.3) — refused at encode/decode
  time, before a single translated line is produced.
- **Unbounded work per frame**: every DoS bound is matched to nghttp2 so that a peer's
  budget against node is its budget against h2lean — SETTINGS entry cap 32
  (CVE-2020-11080), CONTINUATION cap 8 (CVE-2024-28182), rapid-reset budget
  (CVE-2023-44487), outbound staging bounded at 256 KiB, header-list size compared in
  HPACK entry octets (RFC 9113 6.5.2), 1 MiB per HPACK literal. Each bound is pinned by
  a test.

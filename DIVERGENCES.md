# DIVERGENCES.md — gaps that are understood and deliberately left open

This is the single home for every known divergence from `node:http2`. The parity
target is its surface, not its internals (AGENTS.md §1). Each entry names the
scenario, the measured node and h2lean behaviour, and the reason it is not
implemented: a gap closed by inventing behaviour node does not have is worse
than a gap written down. Do not "fix" any of these blind — each is a decision
backed by a measurement or by node's own source, not a to-do list.

Values below were read from node v26.12.1's bundled source or measured on a live
v26.12.1 server in the same session (AGENTS.md §3). No date or host belongs here.

A `KNOWN DIVERGENCE` label in a test is the pin for the transcript, not the
explanation — the explanation lives here. When a gap is fixed, remove its entry
in the same change.

## Wire and session lifecycle

### 1. Custom SETTINGS IDs in `remoteSettings` are process-global in node

**Scenario.** A client submits `settings({ customSettings: { 0xbf: 12 } })` and
the server inspects `remoteSettings`.

**Node.** An undeclared custom ID is *not* reported. It appears only when the
server was built with `remoteCustomSettings: [0xbf]`, in which case the key is the
decimal string `"191"`.

**h2lean.** The same rule: `_applySettings` guards on `_remoteCustomIds` and
`customView` stringifies the numeric key. With a clean process per arm, both
stacks agree on every combination.

**Why no fix.** In one process, node's `updateSettingsBuffer()` writes the last
submitted custom list into a shared `settings_buffer` slot; `FetchAllowedRemoteCustomSettings`
reads that slot, so a previous node client's declaration leaks into a later
session. The leak is nondeterministic across arms and rounds. Removing h2lean's
guard would make h2lean report client-controlled keys that a clean node server
never reports, making parity worse. The differential test intentionally omits
`customSettings` from the snapshot; declaring `remoteCustomSettings` on both
sides removes the artefact.

**Source.** `src/node_http2.cc` `HandleSettingsFrame` / `FetchAllowedRemoteCustomSettings`;
`internal/http2/util.js` `updateSettingsBuffer`, `addCustomSettingsToObj`, `getSettings`.

### 2. A fatal client GOAWAY keeps h2lean's code, debug string and N-1 resets

**Scenario.** An h2 client speaks to an HTTP/1 server that answers the preface
with `400`, or receives any other fatal inbound frame.

**Node** (measured off a live v26.14.0 client against a raw peer). One
`GOAWAY(last=0, code=1, "SETTINGS expected")`, then `ERR_HTTP2_ERROR / Error /
"Protocol error"` on the request and the session, the stream closing with
`rstCode=2`. A malformed padded DATA frame produces one
`GOAWAY(0, 1, "DATA: stream not opened")` instead. No RST_STREAM is sent for
the streams a fatal GOAWAY orphans.

**h2lean.** One GOAWAY as well, but it carries `code=6` and h2lean's own debug
string (`"frame larger than our advertised max frame size"` for the HTTP/1
refusal, node's code with h2lean's text for a fatal inbound frame). With more
than one open stream it also sends the N-1 `RST_STREAM`s from `destroy()` beside
that GOAWAY — three requests, HTTP/1 refusal and malformed DATA alike — where
node measured none. `test/client/client-terminal-goaway.test.js` pins the
shared count on both arms and each stack's own text.

**Why no fix.** Matching the first GOAWAY's code and debug string means adding
a client first-frame-is-SETTINGS rule, a protocol-strictness change that needs
its own node comparison. Removing the resets changes the shared destroy
stream-teardown shape, not just the goodbye, so it needs its own decision and
measurement.

### 3. `destroy()` before connect does not emit `'connect'`

**Scenario.** `client.destroy()` while the socket is still connecting.

**Node.** `setupHandle` still emits `'connect'` (once) on the destroyed session
so that the internal `on('connect')` handlers are cleared, then error and close.

**h2lean.** No `'connect'`: `destroy()` calls `socket.destroy()` synchronously,
so `_start()` never runs.

**Why no fix.** Emitting `'connect'` here requires letting the socket reach the
connect path after the application destroyed the session, i.e. changing the
socket teardown of the graceful-close state machine — the state machine entry
2's terminal-GOAWAY fix deliberately left alone. `close()` before connect *was*
aligned (its `'connect'`/`'close'` order is pinned in
`test/upstream/client-shutdown-before-connect.test.js`);
`destroy()` was deliberately left alone.

### 7. Which of two broken rules a header frame reports

Version-scoped: on node 22.23.5, 22.24.0, 24.22.3 and 26.13.1 a CONTINUATION
that is both over SETTINGS_MAX_FRAME_SIZE and not decodable as HPACK gets
`GOAWAY(COMPRESSION_ERROR)`, while 24.23.0, 24.24.0, 26.14.0 and 26.15.0 answer
`GOAWAY(FRAME_SIZE_ERROR)` (5/5 rounds on each binary,
`tools/probe-goaway-version.js`); h2lean always answers FRAME_SIZE_ERROR. On the
older binaries nghttp2 hands a header block to the decoder while its octets are
still arriving, so the decoding failure is what the peer is told first, while
`_allowFrame()` refuses on the length without reading the payload at all and
the newer binaries let the length win. When the oversized block IS valid HPACK
both stacks answer FRAME_SIZE_ERROR on every binary, and that case is asserted
as a plain parity test; the undecodable one is pinned beside it as a KNOWN
DIVERGENCE in `test/inbound-limits.test.js`, with the native pin gated at the
measured boundary (24 minor 23, or 26 minor 14). On 24 from 23 and 26.14+ the
code no longer differs; matching the older binaries would still mean moving the
length check after the decode — giving up the earliest refusal in the inbound
path so that an error code a peer cannot act on matches octet for octet. The
entry stays because the divergence remains on major 22, on 24 up to 22 and on
26 up to 13.

### 8. Teardown event order

One compat teardown order still differs: in the compat handler that answers without reading a body, node reports
`req:end`, `req:close`, `res:finish`, `res:close`, while h2lean reports the
response pair first. Every event is still present on both sides; matching it
means moving the compat response's `'finish'` from `end()` to the stream close
and belongs to a separate change. `test/event-order.test.js` therefore still
compares the compat teardown tail as a sorted **set** (`TEARDOWN_IGNORED` is
empty) and still collapses a **repeated** `session.goaway` in `normalize()`,
because node's already-destroyed session never reports the peer's echo of ours
while h2lean is still reading it. Nothing else in any trace is forgiven; adding
a third rule needs a reason written next to it.

### 9. Which guard refuses a second `sendTrailers()` in the turn of the first

node's `sendTrailers()` records the block and hands the bytes to
`setImmediate(finishSendTrailers)` — "Send the trailers in setImmediate so we
don't do it on nghttp2 stack" (`internal/http2/core.js`) — so inside the turn
of the call the stream is still neither destroyed nor closed and a second call
reaches the `ERR_HTTP2_TRAILERS_ALREADY_SENT` guard. h2lean frames the trailer
inside the call, which ends the local half and closes the stream in that same
turn, so the second call meets the destroyed guard first and answers
`ERR_HTTP2_INVALID_STREAM`. Both stacks refuse the call, and the case an
application actually reaches for — a call after `'close'`, with or without
trailers sent — reports `ERR_HTTP2_INVALID_STREAM` on both; only the name of
this second-call-in-one-turn differs. Closing the gap costs either one
TickObject on every trailer-bearing response (node's compat layer asks for
trailers on *every* response, so that is every compat response) or a
reordering of node's own guards, which then gets the after-`'close'` case
wrong. Pinned as two explicit expectations in `test/upstream/trailers.test.js`
rather than folded into a general tolerance.

### 12. A refused server push: node throws on `respond()`, h2lean accepts it

When the client resets a promised stream before the server's `pushStream()`
callback answers it, node's nghttp2 has already closed that stream:
`respond()` throws `ERR_HTTP2_INVALID_STREAM`, `headersSent` stays false and
`sentHeaders` remains the push-promise request map. h2lean sets `_blockRefused`
on the promised stream at construction and lets the callback's `respond()` and
`end()` submit into nothing, so it answers normally, sets `headersSent` true
and reports the response map. Measured against a live node v26.12.1 server
with a raw client sending `RST_STREAM(7)` for the pushed id: when the refusal
is known before `respond()`, the parent stream's next HEADERS is
byte-identical to a control session that never built the discarded block; in
a case where the callback's HEADERS for the pushed id does reach the wire
before the reset is processed, the parent's next HEADERS is `88 be` — an
indexed reference into the dynamic table — because node's encoder advanced.
The remaining difference is observable only through the throw and the two getters; there is
no extra frame and no wire-level divergence. node's verdict is itself
timing-dependent — a race of about a millisecond makes it accept `respond()`
and report the response map exactly as h2lean does — so a deterministic
differential pin is not available (`test/upstream/push.test.js` pins the
generic `ERR_HTTP2_INVALID_STREAM` after a session destroy, and
`test/server-push.test.js` pins the refused push's teardown, not this call).
Making h2lean throw on `_blockRefused` would match one timing outcome and
break the other, so this stays a documented divergence.

## Divergences from the conformance tool, not from node

### 13. The h2spec arms that both stacks fail are not ours to fix — do not bend the code to the tool

`npm run spec` prints three buckets and the middle one ("both (n) — node
deviates too, parity keeps it") is the one that gets read as a bug list. Four
arms sit in it over h2c and six over TLS on the latest full `npm run spec` run;
the count moves because two of them are a race (entry 14). h2spec 2.6.0 was
written against RFC 7540: three of the four check wording RFC 9113 changed and
the fourth checks a rule RFC 9113 dropped, so the tool's expectation is not
the RFC's.

| arm | what the tool sends | what the tool demands | what the current RFC says | node | h2lean |
|---|---|---|---|---|---|
| `http2/5.1: closed: Sends a DATA frame` | `HEADERS`(END_STREAM), **wait for the stream to close**, then `DATA` | "MUST treat this as a connection error of type STREAM_CLOSED" | §5.1 *closed*: "An endpoint **MAY** treat receipt of any other type of frame on a closed stream as a connection error of type STREAM_CLOSED" | discards it | discards it |
| `http2/5.1: closed: Sends a HEADERS frame` | the same, with `HEADERS` | "connection error of type STREAM_CLOSED" | the same MAY | discards it | answers `GOAWAY(PROTOCOL_ERROR)` and closes |
| `http2/5.1: closed: Sends a DATA frame after sending RST_STREAM frame` | `HEADERS`, `RST_STREAM`, `DATA` | "MUST treat this as a stream error of type STREAM_CLOSED" (RFC 7540 §5.1) | §5.1 *closed* again, and for a frame that follows a reset: "An endpoint MUST minimally process and then discard any frames it receives in this state" | discards it | discards it |
| `http2/5.1: closed: Sends a HEADERS frame after sending RST_STREAM frame` | `HEADERS`, `RST_STREAM`, `HEADERS` | the same | the same | discards it | discards it |
| `http2/5.3.1: Sends PRIORITY frame that depend on itself` | `PRIORITY`(stream 1, depends on 1) | "MUST treat this as a stream error of type PROTOCOL_ERROR" (RFC 7540 §5.3.1) | RFC 9113 §5.3.2 deprecated the priority signalling and §6.3 keeps only `PRIORITY` on stream 0 → `PROTOCOL_ERROR` and a length ≠ 5 → `FRAME_SIZE_ERROR`; RFC 9218 deprecated the frame itself. No self-dependency rule survives | drops it | drops it |

Three of the four are the RFC's own permission read the other way. RFC 9113
§5.1 relaxed RFC 7540's "MUST treat that as a connection error of type
STREAM_CLOSED" for a frame on a closed stream to a "MAY ... as a connection
error of type STREAM_CLOSED", and where a reset ended the stream it asks for
the opposite of an error at all — minimal processing and a discard. Both
stacks discard, which is what the current RFC asks for; the tool waits for the
error and times out. The fourth is RFC 7540's self-dependency rule, dropped by
RFC 9113 together with the signalling it belonged to, so dropping the frame
is conforming. The tool's own verifier is why the silence is what fails:
`spec.VerifyStreamError` accepts a `GOAWAY` with a matching code, an
`RST_STREAM` with a matching code **or a closed connection**, so a stack that
answers with the connection error the RFC permits passes the arm — only the
silence cannot. Measured on both stacks in one session
(`tools/probe-inbound-limits.js`, cases U1, U3, U6, K4): the
`HEADERS`+`RST_STREAM`+`DATA` shape (U6) is answered `ACK` by node and
`ACK ANSWERED` by h2lean — no error frame on either; the
`HEADERS`(END_STREAM)+`DATA` shape (U1) with the two frames in separate reads
is `ACK ANSWERED` on both and with them in one read
`GOAWAY(5:STREAM_CLOSED)` on both; the self-dependent `PRIORITY` (K4) is
`ACK ANSWERED` on both, the frame dropped. So there is nothing here to fix: a
stack that answered the tool's expectation would end the connection on a frame
the RFC lets it discard, and would do it where node stays silent. These arms
are encoded in the `DOCUMENTED` map in `tools/check-h2spec.js`, so `npm run spec`
reports them under "documented divergence" and keeps them out of the
h2lean-only count that drives the exit code; add an entry here before adding a
key there.

### 14. h2spec's `http2/5.1` 'half closed (remote): Sends a DATA frame' arm is a segmentation race on both stacks, not a verdict

The tool writes `HEADERS`(END_STREAM) and then a `DATA` frame for the same id,
back to back, and waits for an error. Whether the two frames reach the server
in one read or in two decides the arm. In one read the request is still open
when the `DATA` arrives — the half-closed(remote) the arm is written for — and
both stacks refuse it with `GOAWAY(STREAM_CLOSED)`. In two reads the server has
answered in between, the answer closed the stream, and the late `DATA` lands on
a closed stream, where RFC 9113 §5.1 lets the endpoint discard it; the tool's
wait for the error then times out. The report of a failing run says which of
the two happened: its last event is the answer's 14-octet `DATA` frame, i.e.
the server had answered and the frame was discarded. Measured with a throwaway probe (both frames in one write versus two
writes, six rounds each): the two shapes do not separate on loopback —
back-to-back writes land in one segment — and the run that separates them is a
delay between the writes (`tools/probe-inbound-limits.js` case U1 with
`GAP=40`), where both stacks answer `ACK ANSWERED` and nothing else. In the
conformance runs the split is not stable either: over five runs of the
`http2/5.1` section on h2c, h2lean failed this arm in 2 of 5 and node in 3 of 5
(in the other two node runs it fails the neighbouring 'half closed (remote):
HEADERS' one instead), while the three 'closed:' arms fail on both stacks in
5 of 5. The `http2/6.1` 'DATA frame on the stream that is not in "open" or
"half-closed (local)" state' arm is the same shape with the same expectation —
h2spec's own source calls it "duplicated with 5.1" — so it races the same way.
The arm belongs with the other two races (`http2/7` and `http2/8.1.2.6`), not
with the stable node-parity deviations: it is the third thing that moves the
full run's totals between runs.

## Surface-level gaps in the public `node:http2` shape

These are missing or deliberately unimplemented pieces of the API surface,
not wrong answers: a missing method is `undefined`, so calling it throws
`TypeError`, never a fabricated result.

### 15. `ServerHttp2Stream` is not a `stream.Duplex`

Its base is `stream.Stream`, but `pipe()`, `read()`, `cork()/uncork()`,
`setEncoding()` and the `readable*`/`writable*` getters are carried as
methods/getters over the hand-rolled core. `util.inspect` shows node's
`Http2Stream` class name and `state`/`readableState`/`writableState` fields via
own data properties holding lightweight views (entry 34). Deliberate: a Duplex base
costs ~1.4 µs/req of intrinsic machinery (OPTIMIZATION.md item 41).
`on('data'/'end')`, `pause/resume`, `write/end`, `setTimeout`, `priority`,
`sendTrailers` all work. node's `Http2Stream` emits `'finish'` on the stream
object; h2lean's stream emits it too, queued on the writable-side finish
(`lib/server/Http2ServerStream.js`).

### 19. h2lean is stricter than node at encode time on header fields

Request-smuggling defense by construction (RFC 9113 §10.3): field names must
be lower-case tokens, values may not carry NUL/CR/LF, and connection-specific
fields are refused in both directions — all refused at encode time, *before a
single octet reaches the wire*. Node accepts some of these, so this is a
deliberate, measured divergence in the strict direction. Note the asymmetry
recorded in SECURITY.md: the server refuses to *send* a value carrying a CR
and drops one that arrives, but the client keeps node's behaviour and puts
such a value on the wire. The boundary of that strictness is `sendTrailers()`:
node refuses every key beginning with `:` in a trailer block with a `TypeError`
carrying `ERR_HTTP2_INVALID_PSEUDOHEADER` and the lower-cased key in the message;
h2lean now answers identically on both the server and the client instead of
accepting those fields (measured on v26.12.1, pinned in
`test/upstream/misused-pseudoheaders.test.js`).

## Found while porting node's upstream tests

### 20. The compat response's writable knob lives on the stream

node's `res.stream` is a Duplex whose private `_writableState.highWaterMark`
can be set by the application; `write()` compares the bytes handed over this
turn against that bound, and `'drain'` fires on the next tick when the length
reaches zero. h2lean now keeps a lightweight per-stream `_writableState` with
the same knob plus length/needDrain bits; the compat response delegates
`writableLength`, `writableNeedDrain` and `writableHighWaterMark` to it. The
stream also reports `_writableState.ended` for the HEAD-push transcript. No
Duplex base was added: one was measured at ~1.4 µs/req intrinsic and ×1.54
end-to-end `cpuPerReq` (OPTIMIZATION.md item 41). The credit-driven drain and
the highWaterMark-driven drain share one needDrain bit, so one stall owes one
event. `test/upstream/compat-serverresponse-drain.test.js`,
`test/upstream/backpressure.test.js`, `test/upstream/res-writable-properties.test.js`.

### 21. `connectionWindowSize` below 65535 changes the credit cadence

With the option at or below the default, node reports `effectiveLocalWindowSize`
as the option but leaves the live `localWindowSize` at 65535: a WINDOW_UPDATE
cannot shrink a live window. h2lean now reports the same two numbers, but it
still releases connection credit in half-of-the-option steps, so a sustained
upload progresses where node's window stalls (measured with the option at 1024).
Every value above the default matches node's state and wire frames exactly. The
stall is nghttp2's C-layer behaviour, not a JS rule; reproducing it would mean
modelling the peer's window after a value the local session advertised but never
granted, with no source in the JS core to read it from.

### 22. A disabled extended CONNECT keeps h2lean's teardown wire shape
**Scenario.** A peer disables `SETTINGS_ENABLE_CONNECT_PROTOCOL`.
**Node.** No HEADERS and one GOAWAY with node's debug string; the deferred
session error and `rstCode` 2 are the same on both stacks.
**h2lean.** HEADERS and DATA before its GOAWAY, and its own debug string.

### 23. `maxSessionMemory` charges actual JS bytes, not node's C++ `sizeof()`

**Scenario.** A peer opens a flood of small header-only streams on a session
with a 1 MB `maxSessionMemory` cap.

**Node.** Charges each live stream `sizeof(Http2Stream)` (360 octets compiled
against v26.12.1), its own nghttp2 allocation, `name + value + 32` per retained
field and the full length of every queued output buffer. After a thousand-odd
streams it refuses with `RST_STREAM(ENHANCE_YOUR_CALM)` and finally dies with
`ERR_HTTP2_ERROR` / "The user callback function failed".

**h2lean.** Charges the `byteLength` of the buffers the session actually holds —
HPACK decoder scratch, split-frame header and header-prefix scratch, the staging
buffer, the header-assembly buffer and the bodies streams park without credit —
read on demand, so growth needs no parallel counter. Views of a socket read are
not counted: the session does not own that memory (AGENTS.md §5). All two
thousand streams are accepted, with no refusal and no teardown.

**Why no fix.** The old model invented a 491-octet stream record (360 plus a
131-octet allowance) and a 32-octet field overhead to reproduce node's trip
point, which made the counter a calibration rather than a measurement. h2lean
has no C++ objects to charge, so inventing them would only fake a number. The
parked-body half is still bounded by `_heldCost()` against the same ceiling, so
a peer withholding credit cannot grow the held bytes without limit — an honest
difference in what is charged, not a missing guard.

**Source.** `node_http2.cc` `CanAddStream` / `OnHeader` /
`current_session_memory()`; `test/inbound-limits.test.js` pins both transcripts;
OPTIMIZATION.md item 74 records the paired hot-path measurement.

### 24. Reused and skipped stream ids: h2lean obeys RFC 9113 5.1.1, node stays silent

**Scenario.** After streams 1 and 3 have closed, a raw peer sends HEADERS
reusing id 1, then HEADERS for id 5.

**Node.** Discards the reused block, leaves the highest id unchanged and opens
stream 5: ids [1, 3, 5], with no error and no GOAWAY (measured 4/4 rounds on v26.12.1).
See [issue](https://github.com/nodejs/node/issues/68045).

**h2lean.** Sends GOAWAY(PROTOCOL_ERROR), creates no stream for the reused id
and therefore never reaches stream 5.

**Why no fix.** RFC 9113 §5.1.1 treats an id at or below the highest one opened
that this side never saw as an unexpected identifier and mandates
GOAWAY(PROTOCOL_ERROR). node's silence contradicts a MUST and may be a bug fixed
by a later node version; copying it would put h2lean on the wrong side of a
protocol rule. Per AGENTS.md §2, an RFC violation or a potential vulnerability
found in node is reported and waits for a decision instead of being copied.

**Source.** RFC 9113 §5.1.1; `test/inbound-limits.test.js` and
`test/upstream/misbehaving-multiplex.test.js`; guarded by
`tools/mutate-guards.js` #55.

### 25. Pinned surface-level gaps from the upstream ports

Each entry names the test that pins it; none changes the protocol verdict.

* `test/upstream/pack-end-stream-flag.test.js` — **Node.** creates `Http2Stream`
  performance entries in C++, so a client observer sees one. **h2lean.** emits
  no `'http2'` entry from its client. **Why no fix.** The public `perf_hooks`
  API cannot create an entry of that type; matching it from a zero-dependency
  library would need internal bindings or a flag.
* `test/upstream/padding-aligned.test.js` — **Node.** writes the padded frames
  as several chunks on an in-memory transport. **h2lean.** writes the same
  frames and lengths in one staged batch. **Why no fix.** Output is deliberately
  not byte-identical (AGENTS.md §1), and splitting the batch would undo the
  measured staging optimisation (OPTIMIZATION.md item 15).
* `test/upstream/misbehaving-flow-control-paused.test.js` — **Node.** accepts the
  private readable `highWaterMark` assignment. **h2lean.** throws a `TypeError`
  for it. **Why no fix.** h2lean's streams are not Duplexes (entry 15); making
  the compat one a Duplex was measured at ×1.54 end-to-end `cpuPerReq`
  (entry 20), and nothing supports paying that here.
* `test/upstream/capture-rejection.test.js` — **Node.** discards the HEADERS
  queued by `respond()` when an async listener rejects in that turn.
  **h2lean.** frames them, so the client sees 200 before the stream error.
  **Why no fix.** AGENTS.md §10 freezes the teardown order; the transcript is
  pinned rather than rearranged.
* `test/upstream/exceeds-server-trailer-size.test.js` — **Node.** reports
  rstCode 0 with no `'error'` when the unread-request auto-close wins the race.
  **h2lean.** reports 6. **Why no fix.** The two stacks schedule the same pair
  in the opposite order; the protocol verdict is the same.

## Divergences from the upstream port wave

Every value below was measured on a live node v26.12.1 server against the current
h2lean in the same session. Every fact is pinned in the named
`test/upstream/*.test.js` file; the `KNOWN DIVERGENCE` label in those tests is the
transcript pin, not the explanation. No library change was made for any of them
during the port: where no standing decision applies, the entry records the
measurement for a maintainer decision rather than claiming a fix.

### 28. Load-dependent EPIPE on local teardown

**Scenario.** A session is destroyed from a stream handler under load; a client
socket is destroyed after close. Pinned in
`session-destroy-stream-handler.test.js`, `socket-proxy-destroy.test.js` and
`server-session-destroy.test.js`.

**Node.** Under 40 rounds of 8-stream sessions it emits zero errors; after a
plain `session.destroy()` it reports no error and leaves `client.socket === undefined`.

**h2lean.** Under the same load it emits 2–10 client `EPIPE` errors, with the
count moving from round to round; a plain destroy can also report
`Error/EPIPE "write EPIPE"` where node reports nothing. **Why the remainder stays open.** The EPIPE count depends on how many writes land
after a peer has torn its socket down, so no stable expectation can be asserted;
the test pins only the class of error, not how many there are. A scratch probe
also showed an `EBADF` session error when a close races a destroyed raw socket
(`socket-close.test.js`); it is a race and is not pinned.

### 29. Error classes, codes and messages

**Remaining node value.** On a server-side pending-ACK storm the peer still
sees a socket `EPIPE` before its GOAWAY(INTERNAL_ERROR) is read, where node's
client reports session error 2.

**Why no fix (remaining item).** That peer-visible error is the shared teardown
race of entries 2 and 33; closing it means changing when the session drops its
pending frames, not the cap itself.

### 32. Backpressure cadence and window state

**Scenario.** An unread peer, tiny window updates, a local window change and
unsolicited SETTINGS ACKs. Pinned in `stream-backpressure-unread-peer.test.js`,
`window-size.test.js`, `server-setLocalWindowSize.test.js`,
`settings-unsolicited-ack.test.js` and `backpressure.test.js`.

**Remaining node values.** Three corked 1024-byte writes are delivered as
`[1024, 3072]` in two DATA events on node against four 1024-byte frames on
h2lean; `outboundQueueSize` goes 1→2 after `setLocalWindowSize(2^20)` on node
and stays 0 here; unsolicited SETTINGS ACKs are followed by a connection
WINDOW_UPDATE on node and not here. The connection-window stall of entry 21
also remains.

**Why no fix.** The chunking is the staged batch of OPTIMIZATION.md item 15;
the queue size is an internal counter h2lean does not maintain and upstream
does not assert it; the trailing WINDOW_UPDATE is the C-layer credit cadence
of entry 21.

### 33. Wire and teardown frames

**Scenario.** HEADERS after GOAWAY, a graceful `session.close()`, an oversized
HEADERS frame with and without a prior peer GOAWAY, a destroy with pending
writes, a file send aborted by the client and a response started in the same turn
as a destroy. Pinned in `rst-stream-reentrancy.test.js`,
`session-graceful-close.test.js`, `session-cleanup-on-nghttp2-goaway.test.js`,
`session-cleanup-on-nghttp2-goaway-after-peer-goaway.test.js`,
`session-destroy-pending-write.test.js`,
`respond-with-file-connection-abort.test.js` and `respond-file-errors.test.js`.

**Node.** Ignores HEADERS for streams 3/5/7 after `GOAWAY(0, NO_ERROR)`; a graceful
server close emits no `'goaway'`; an oversized HEADERS frame produces a session
`ERR_HTTP2_ERROR / "Protocol error"` and `GOAWAY(last 0, code 6)` with the 20-byte
debug string `"too large frame size"`; after a peer GOAWAY it sends
`GOAWAY(last 1, code 6)` with the same debug bytes. That GOAWAY verdict is stable
on both stacks. The tail is not: in the four idle pinning rounds node emitted no
session error or close and left the stream open inside the 350 ms window, while
under full-suite load the same `ERR_HTTP2_ERROR / Protocol error` plus a stream
error and close arrived within that window on node as well. A destroy with
pending writes sends SETTINGS plus a SETTINGS ACK and raises
`ERR_HTTP2_SESSION_ERROR` for REFUSED_STREAM; a TCP abort mid-file reports
`ECONNRESET` on the stream.

**h2lean.** Opens those three streams; a graceful close emits two GOAWAYs (code
0, last 0); the oversized frame produces
`ERR_HTTP2_SESSION_ERROR / "frame larger than our advertised max frame size"`
with 47-byte debug bytes (the last-stream id
and code agree), and after a peer GOAWAY it closes the session and the stream; a
destroy with pending writes on a real transport sends SETTINGS, the final
GOAWAY(last=1, code=0) and raises no REFUSED_STREAM error — the frames node
v26.15.0 leaves (measured, sync destroy in the stream handler; the zero-GOAWAY
verdict pinned before was stale on v26.12.1); the aborted file send reports
`:status 200` and closes without an error.

**Why no fix (remaining).** The real-transport half is closed: the destroy path
writes its final GOAWAY straight to the socket, as `_fatal` already does. What
remains is upstream's synthetic held-write-callback shape, where node's nghttp2
suppresses the GOAWAY behind the write in progress and writes only SETTINGS plus
its ACK, while h2lean's synchronous socket write delivers it — pinned with the
measured verdicts in `session-destroy-pending-write.test.js`.

### 34. Object and state shapes visible through the public API

**Scenario.** `util.inspect` of a stream, the stream/session `state` snapshot,
the compat response's writable properties, the internal `'connect'` listener
count after `request()` and a pushed stream's `writableEnded`. Pinned in
`stream-client.test.js`, `session-stream-state.test.js`,
`res-writable-properties.test.js`, `request-remove-connect-listener.test.js` and
`server-push-stream-head.test.js`.

**Remaining node values.** The server `state` value is 2 and the dynamic-table
sizes are 57/65; h2lean reports 6 and 0/0 (all fields are numbers on both, so
only the values are pinned as different).
* `sentHeaders` from an array-form header map: node's array preparation mutates
  the caller's array (`unshift(':status')` and `push('date')`,
  `internal/http2/core.js:2732-2739`) while h2lean leaves it alone. The
  `sentHeaders` view itself matches on every form; only the caller's object
  differs.

**Why no fix.** Those values are internal bookkeeping whose types, not values,
are the compatibility target. Hard-coding node's constants would be a fake
rather than behaviour.
The array mutation is node's own `prepareResponseHeadersArray()` side effect;
copying it would mutate the caller's map for no `sentHeaders` difference.

### 35. Options accepted but not acted on

**Scenario.** The RFC 9113 whitespace option and the priority events. Pinned in
`server-rfc-9113-client.test.js`, `server-rfc-9113-server.test.js` and
`priority-event.test.js`.

**Node.** `strict`/`relaxed` changes which whitespace-bearing fields reach the
application (strict drops them on the client, relaxed exposes six on the
server). Neither the server nor the client emits priority events on the
measured binary.

**h2lean.** No priority events either.

**Why no fix (remaining item).** The absence of priority events was measured
only on v26.12.1; no named version gate exists for an older major that might
emit them, so a test would pin a value it cannot justify across the supported
range. Adding events node does not emit would invent behaviour, not close a gap.

### 36. The END_STREAM of a `respond()+end('body')` destroyed in the same turn

**Scenario.** A response started with `respond()`, ended with `end('body')` and
destroyed in the same turn of the loop — the one shape of the old refuse/destroy
divergence the outbound purge does not close. Measured with
`tools/probe-zero-write.js`; pinned in `test/response-start.test.js` (the fifth
shape there).

**Node.** nghttp2 has the HEADERS and DATA queued but its `endCheckNT` has not
run, so END_STREAM never attaches: the peer sees `HEADERS DATA(body)` and
`RST(NO_ERROR)` with no END_STREAM.

**h2lean.** `end()` frames the END_STREAM into the staged body at once, so the
peer sees `HEADERS DATA(body)/ES` and `RST(NO_ERROR)`.

**Why no fix.** Matching node would mean deferring END_STREAM framing out of
`end()` to a later tick on every response — a hot-path change to the flush
shape — while every other started-and-destroyed shape already matches node
through the refuse/destroy purge. Left as a measured, pinned difference.

### 37. A same-turn push reorders the parent's END_STREAM behind the pushed HEADERS

**Scenario.** A parent stream that ends (`end(body)`, any body size) and opens a
push with `pushStream()` in the same turn, before any flush: the parent's
not-yet-written END_STREAM is cut out of the queue and moves behind the
PUSH_PROMISE. Pinned in `test/server-push.test.js` (the owned END_STREAM test).

**Node.** `HEADERS(1), PUSH_PROMISE(1→2), HEADERS(2), DATA(1, ES),
DATA(2, ES)` — the pushed response's HEADERS (staged on the turn after the
cut) precede the parent's END_STREAM DATA.

**h2lean.** `HEADERS(1), PUSH_PROMISE(1→2), DATA(1, ES), HEADERS(2),
DATA(2, ES)` — the cut-out parent DATA rides at the tail of the turn that cut
it, and the pushed HEADERS are staged on the next turn.

**Why no fix.** The invariant an nghttp2 client needs — the PUSH_PROMISE on the
parent before the parent's END_STREAM — holds on both stacks, so the push is
never refused. Matching the remaining interleave would move the requeued
END_STREAM across turn boundaries relative to frames staged later, a queue-order
change the current shape does not need. Left as a measured, pinned difference.

### 38. A client `settings.initialWindowSize` above 65535 deadlocks the connection window
**Scenario.** A client connects with `settings: { initialWindowSize: 1048576 }`
and no `connectionWindowSize`, then reads 256 KiB responses back to back on one
session.
**Node.** Measured on a live v26.14.0 client: the per-stream SETTINGS increase
does not touch the connection window — `state.effectiveLocalWindowSize` stays
65535 and connection credit is released every 32768 octets. Back-to-back
requests complete without a stall.
**h2lean.** `_effectiveLocalWindowSize` is seeded from the stream window
(`lib/client/Http2ClientSession.js`), so the connection-credit release step
becomes half of 1048576 and the "remaining window < step" guard compares against
a bound the peer can never fill (the connection window starts at 65535). After
the catch-up phase the client accumulates 65535 unannounced octets, the peer's
connection window reaches 0, and the third back-to-back 256 KiB request stalls
at 114683 of 262144 octets. `state.effectiveLocalWindowSize` reports 1048576
where node reports 65535 — the getter diverges with the bug.
**Workaround.** Set `connectionWindowSize`: the release step then matches the
window actually maintained and no stall occurs.
**Status.** Fixed. `_effectiveLocalWindowSize` is seeded from the connection
window (65535, or `connectionWindowSize` when set) and the stream release step
scales with the advertised window, so the getter reports what node reports and
the connection step stays at half of the window the peer actually runs with.
The connection window's size is kept apart from the unannounced share and a
release restores the availability without growing the size, so
`state.localWindowSize` follows node's availability semantics on every config
(measured on v26.14.0 sample for sample across a 256 KiB download). Pinned in
`test/client/client-credit.test.js` (getter 65535, connection releases at the
32767 threshold, no stream update at a 1 MiB window, a window below the
default does not shrink the connection step) and
`test/client/client-roundtrip.test.js` (three back-to-back 256 KiB downloads
complete).

### 39. `setLocalWindowSize` overwrites the live connection window instead of granting it
**Scenario.** A session calls `setLocalWindowSize(2 ** 20)` on `'session'` (server)
or `'connect'` (client) and then carries a 256 KiB upload or download. A decrease
to 20 on the same call is the other half of the defect.
**Node.** Measured on live v26.14.0 pairs through a frame-logging TCP proxy: a
raise sends exactly one `WINDOW_UPDATE(0, 983041)` (1048576 − 65535) and reports
`effectiveLocalWindowSize`/`localWindowSize` as 1048576/1048576; the transfer
completes. A decrease sends no grant, leaves `localWindowSize` at 65535, moves
only `effectiveLocalWindowSize` to 20, and the transfer still completes. nghttp2
never reclaims connection credit, so a sequence of raises and decreases keeps
the live window at the largest size ever advertised.
**h2lean.** `setLocalWindowSize` overwrote both counters. On a raise the peer was
never granted the delta, so the release step became `size >> 1` (524288) against
the peer's 65535 connection budget: neither release condition could fire and the
transfer stalled at 65535 octets on both sides. On a decrease the live window was
set to 20, so the next 16 KiB DATA frame exceeded it and the session died with
`FLOW_CONTROL_ERROR` (`ERR_HTTP2_SESSION_ERROR`, code 3) on the client.
**Status.** Fixed. A raise grants `size − available` with one `WINDOW_UPDATE(0)`
and moves the live window to `size`; a decrease moves only the advertised stream
window. The client keeps the invariant `availability = _connRecvWin − _connRecvUsed`
by setting the size to `size + used`, so the getter and the release guard read the
new size exactly. Pinned in `test/setlocal-window-grant.test.js` (three live
scenarios against node) and `test/client/client-credit.test.js` (exact increment
999041 after 16000 consumed octets, no grant on a decrease).

### 40. `setLocalWindowSize` before `'connect'`: node throws, h2lean accepts
**Scenario.** A client calls `session.setLocalWindowSize(size)` immediately after
`connect()`, before the `'connect'` event has fired.
**Node.** `Http2Session.setLocalWindowSize` (internal/http2/core.js:1442-1449)
passes the destroyed check and `validateInt32`, then dereferences `this[kHandle]`.
Before `'connect'` the handle does not exist yet, so the call throws a bare
`TypeError: Cannot read properties of undefined (reading 'setLocalWindowSize')`
(no `code`). Measured on the running binary: the same call after `'connect'`
returns `undefined` and reports `effectiveLocalWindowSize`/`localWindowSize` as
1048576/1048576.
**h2lean.** The client session owns its window counters from construction, so the
same pre-`'connect'` call is accepted, returns `undefined` and sets both counters
to 1048576; the preface and the subsequent connection are unaffected (measured:
the session still connects and completes a request).
**Why no fix.** The node error is an artefact of an uninitialised native handle,
not a protocol or validation rule — reproducing it would mean inventing a
"not connected yet" state that node itself only exposes as a JavaScript
`TypeError` from a missing property. The call is valid in every other respect and
h2lean's result is the one node produces once the handle exists. Pre-existing:
this divergence was present before the grant fix of entry 39 and was not
introduced by it. Applications that need node's exact timing can defer the call
to `'connect'`, which both stacks accept identically.

### 41. IPv6-literal default `:authority`: node unbracketed, h2lean bracketed

**Scenario.** `connect('http://[::1]:<port>')` without an application-supplied
`:authority` on the request.

**Node** (measured against a live v26.15.0 server). The request arrives with
`:authority` `::1:<port>`: `internal/http2/core.js` strips the URL's brackets for
the socket and reuses that bare host in `${options.servername || host}:${port}`.

**h2lean.** The same URL sends `[::1]:<port>`; an explicitly bracketed
`servername` is left as supplied and IPv4 names are unchanged. Pinned in
`test/client/client-authority.test.js`, which measures both arms against one server.

**Status.** Fixed per RFC 9113 §8.3.1 (MUST): `:authority` conveys the authority
component of the target URI (RFC 3986 §3.2), where an IP-literal host is
bracketed. node's unbracketed value contradicts that MUST, so parity is
deliberately not kept here.

### 42. Window tickling: node sends one DATA octet per `WINDOW_UPDATE(+1)`, h2lean waits for a wake step

**Scenario.** A client advertises `SETTINGS_INITIAL_WINDOW_SIZE=1`, requests a
200 000-octet resource and returns one octet of credit per DATA frame it receives.
The same guard applies to a client's request body
when a server credits it one octet at a time.

**Node** (measured on a live v26.15.0 server and client stack). 100 `+1` credits
produce 101 DATA frames of one octet each, no GOAWAY and no RST_STREAM;
`nghttp2_session_next_data_read` is `min(window, maxFrameSize)` and has no lower
floor. The described attack is CVE-2019-9511 / GHSA-89fc-749h-w2fj: a peer that
manipulates the window makes the sender queue data in 1-byte chunks, spending
excess CPU and memory. RFC 9113 §5.2.1 and §6.9 require neither a minimum DATA
size nor a limit on the frequency of WINDOW_UPDATE; `+1` is legal.

**h2lean.** Credit is still added octet by octet to `_sendWin` and the byte
accounting is unchanged, but a stream whose answer (or request body) is parked is
woken only when the accumulated increment reaches half of the peer's
`SETTINGS_MAX_FRAME_SIZE` (8192 with RFC 9113 §5.2.1's 2^14 default), or on the
next ~1 s expiry of the shared clock in `lib/fast-timer.js`. One carve-out keeps
a legitimate small window alive: when no more than one half-frame of the answer
is parked, a tiny credit wakes at once, because the cost left is one frame, not
an unbounded sequence of them. With paced `+1` credits the probe sends four
one-octet DATA frames in four seconds instead of one hundred; with all 100
credits in one burst the same 100 octets leave in a single DATA frame after the
clock tick. A client with a small but honest window (16 KiB, 8 KiB increments)
reaches the step on every increment and receives all 200 000 octets without
waiting for a tick; a 16-octet window answering 271 octets finishes without one
either (the upstream window-size port).

**Status.** Deliberately different. There is no node value to copy — the
floor does not exist in nghttp2 — and matching node would keep the attack.
The step is the project's existing half-window credit cadence tied to a wire
constant from RFC 9113 §5.2.1 rather than an invented number, and the clock
fallback keeps a sub-threshold peer from stalling forever. The trade-off is
that a peer crediting a few octets at a time is served no more often than once
per clock expiry. Pinned in `test/window-tickle.test.js` and in SECURITY.md's
limits table.

### 43. Client rapid reset: node's client has no budget, h2lean closes on the 1001st reset

**Scenario.** A hostile server answers every client request with `RST_STREAM(CANCEL)`
as soon as the HEADERS arrive. The client pays a stream allocation, an object teardown
and an application error for each 13-octet frame; no stream stays open long enough for
the concurrency limit to bind. This is the client-side half of CVE-2023-44487.

**Node** (measured on a live v26.15.0 client against a raw frame-decoding peer).
3000 requests answered by 3000 resets in 16 ms produced no GOAWAY on the wire, no
session `error`, no session `close` and no RST_STREAM from the client: the client has
no inbound reset budget. The same node server *does* have nghttp2's budget: 1000
resets are served and the 1001st draws GOAWAY(INTERNAL_ERROR).

**h2lean.** The server already matched that budget (`RST_BURST` 1000, `RST_RATE` 33
per elapsed second, one token per inbound RST_STREAM). The same state and charge now
live in the shared base (`lib/Http2Session.js`, `_chargeRst`) and the client's
`_onRst` charges the frame before looking up the stream. The 1001st reset sends
GOAWAY(last=0, code=INTERNAL_ERROR, debug="RST_STREAM: too many resets in a short
period") and destroys the session with `ERR_HTTP2_ERROR`, the same fatal shape the
server path uses. A full bucket of 1000 leaves the session usable; resets this client
sends itself go through `rstStream()`, never `_onRst`, and are not charged, so
cancelling requests and rejecting pushes cannot trip the guard. Pinned in
`test/client/client-rst-flood.test.js`, with the node and h2lean server budgets in
`test/rst-flood.test.js`.

**Status.** Deliberately different, by maintainer decision. RFC 7540 §6.4 defines
RST_STREAM's payload, state transitions and per-frame errors, and §5.4.1 allows an
endpoint to end a connection at any time; neither prescribes a reset rate, so there
is no node value to copy on the client. The burst and rate are nghttp2's own
mitigation numbers (v1.57.0, `session_update_stream_reset_ratelim()` in
`lib/nghttp2_session.c`), already used by h2lean's server; reusing them on the client
bounds work a hostile server can impose without throttling ordinary load shedding
or push rejection. Recorded in SECURITY.md's limits table.

### 44. Outbound ORIGIN/ALTSVC beyond the peer's max_frame_size: node aborts, h2lean splits or refuses

**Scenario.** An application calls `session.origin(...)` or `session.altsvc(alt, origin)`
with an answer larger than the frame size the peer advertised in
`SETTINGS_MAX_FRAME_SIZE`. A raw-h2c probe with the default 16384 and origins of ten
octets each: 1365 origins produce a 16380-octet ORIGIN on both stacks; at 1366 the
single payload would be 16392. For ALTSVC the same probe sets the public
`session.remoteSettings.maxFrameSize` to 8000 and uses a record whose payload is
8001 octets.

**Node** (measured on a live v26.15.0 server and read out of its bundled source).
The JS half caps `origin()` and `altsvc()` at `kMaxALTSVC = 2**14 - 2` on the sum of
the origin and alt lengths (`internal/http2/core.js`, `ERR_HTTP2_ORIGIN_LENGTH` /
`ERR_HTTP2_ALTSVC_LENGTH`, both `TypeError`). That check does not look at the peer's
frame size: at 1366 origins the C++ `Http2Session::Origin` aborts the process on
`CHECK_EQ(nghttp2_submit_origin(...) == 0)` (`src/node_http2.cc`, the assertion at
line 3455). `Http2Session::AltSvc` has the same `CHECK_EQ(nghttp2_submit_altsvc(...) == 0)`.
A peer cannot actually make either abort with a smaller `max_frame_size`: RFC 9113
§6.5.2's 16384 floor is enforced inbound, and `SETTINGS_MAX_FRAME_SIZE=8000` draws
`GOAWAY(PROTOCOL_ERROR)` on both stacks before any application call. Mutating the
public `remoteSettings` object does not change nghttp2's internal frame size, so
node still sends the 8001-octet ALTSVC in that white-box case.

**h2lean.** Every outbound ORIGIN and ALTSVC frame is held to
`remoteSettings.maxFrameSize`. `origin()` builds the same RFC 8336 length-prefixed
list, then splits it at `Origin-Entry` boundaries: 1366 entries go out as 16380 +
12, two 8191-octet entries as 8193 + 8193, and one 16382-octet entry as exactly
16384. An entry that cannot fit on its own is refused with
`ERR_HTTP2_ORIGIN_LENGTH` before any frame is sent. `altsvc()` is one record per
frame and refuses an 8001-octet record with `ERR_HTTP2_ALTSVC_LENGTH` (the node JS
class and code, with a message for this case) rather than aborting. Pinned in
`test/altsvc-origin-frame-size.test.js`, which also drives both client roles from
a raw peer and checks that a node client unions two ORIGIN frames.

**Status.** RFC 7540 §4.1 says an endpoint MUST NOT send a frame larger than the
peer's declared `SETTINGS_MAX_FRAME_SIZE`; keeping a 16392-octet answer on the wire
is an interop and per-frame-DoS defect (CVE-2026-123828), so node's process abort
is not a behaviour to copy. RFC 8336 §2.2 and its Appendix A make successive
ORIGIN frames additive to the client's Origin Set, which is what makes the split
compliant; RFC 7838 §4 gives a single ALTSVC frame one origin and one field value,
so there is no legal split and the only compliant answer is to refuse. The
observable differences from node are the two `'origin'` events where node would
have sent one aborting frame, and a synchronous `TypeError` where node aborts.
By maintainer decision. Recorded in SECURITY.md's limits table.

### 45. Validly ignored PRIORITY and unknown frames are no longer free

**Scenario.** A raw TCP peer sends unknown extension frames (type `0xBF`) or deprecated
PRIORITY frames (RFC 9113 §5.5/§6.3) to a live session that has no streams to answer.
`tools/probe-glitch.js` binary-searches the smallest count that makes the peer close,
on both the client and the server side of both stacks.

**Node** (measured on v26.15.0, both roles and both classes). The 10000 discarded frames
are silently ignored; the 10001st inside one clock second ends the session with
`GOAWAY(last=0, code=11)`, empty debug data, `ERR_HTTP2_ERROR "Protocol error"` with
errno -505 and `error` → `close` on the session. No local `'goaway'` event is emitted:
node emits that event on receipt only. A burst crossing a second boundary can trip a
little later, up to 330 frames per additional elapsed second. The transcript is
identical for the client and the server session.

**h2lean.** Before this change the same 12000 frames left both sessions open: the frames
were discarded as RFC 9113 §5.5 requires, but nothing counted the work. The shared
`_chargeGlitch()` bucket in `lib/Http2Session.js` now charges each discarded PRIORITY
and unknown-type frame on both roles. Its numbers and second-granular refill are
nghttp2's, and the fatal hook sends the node transcript above. The existing
`maxSessionInvalidFrames` cap is not involved: it counts frames refused for HTTP
messaging, not frames validly ignored. `test/glitch-limiter.test.js` pins the node
transcript for both roles and classes and checks the refill white-box.

**Status.** Parity, not a new divergence. RFC 9113 §5.5 makes the discard mandatory;
nghttp2 1.71 adds a role-independent rate limiter over the discarded work
(`session_update_glitch_ratelim()` in `lib/nghttp2_session.c`, defaults
`NGHTTP2_DEFAULT_GLITCH_BURST = 10000` / `_RATE = 330` in `lib/nghttp2_session.h:106-107`,
with `nghttp2_ratelim_update()` applying the gain per elapsed integer second). node does
not disable the limiter for either role, so copying it closes a per-frame DoS gap rather
than making h2lean stricter than node. The implementation covers the two classes a peer
can feed without a stream; nghttp2 charges other suspicious events (empty DATA without
END_STREAM, some ALTSVC/ORIGIN and PRIORITY_UPDATE cases) too, but those are either
already fatal here or masked by the existing invalid-frame cap. Recorded in SECURITY.md's
limits table. By maintainer decision.

### 46. A garbage HTTP/1 preface on the h2c server: the GOAWAY code, not the message

**Scenario.** A raw TCP peer sends an HTTP/1.1 request (`GET / HTTP/1.1`, headers,
blank line) to an h2c server of either stack.

**Node** (measured on v26.15.0, 3/3 rounds in two probes). Its `SETTINGS` is followed by one
`GOAWAY(last=0, code=2 INTERNAL_ERROR)` with empty debug data, and the server error is
`ERR_HTTP2_ERROR "Received bad client magic byte string"`.

**h2lean.** The same transcript with one difference: the GOAWAY carries `code=1
PROTOCOL_ERROR`. The error class, code and message are identical.

**Status.** Keep h2lean's code. RFC 9113 §3.4: "Clients and servers MUST treat an
invalid connection preface as a connection error of type PROTOCOL_ERROR" — node's
INTERNAL_ERROR deviates from the MUST, h2lean does not. The client-side mirror of this
scenario (an h2 client against an HTTP/1 server) is entry 2, where h2lean is the looser
one; the two directions are independent seams. The code is wire-visible only to a peer
that sent garbage, so no differential pin exists; recorded here as the decision.

### 47. The server refuses to send a payload a bodyless status promised — h2lean stays stricter

**Scenario.** A server application declares a payload on a bodyless status and writes a
body: compat `writeHead(304|204, { 'content-length': '5' })` + `write`/`end('hello')`, or
the stream-API `respond()` equivalent.

**Node** (measured on v26.15.0, both stacks in one
session). The compat API silently drops the body and puts `HEADERS(END_STREAM)` with
`content-length: 5` on the wire — a frame whose promise and payload disagree, which
node's own receiver (nghttp2 `nghttp2_http.c`) refuses with a session error (see entry
44/commit 4082a9c's receive-side rule). The stream API sends the same `HEADERS(END_STREAM)`
and errors the subsequent write with `ERR_STREAM_WRITE_AFTER_END`, `rstCode` 0. A
`content-length: 0` on 304 goes out as declared on both stacks.

**h2lean.** Throws `ERR_HTTP2_PAYLOAD_FORBIDDEN` ("response with 304/204 status must not
declare a payload") at `writeHead`/`respond`, before any octet leaves, in both APIs; the
stream closes with `rstCode` 8 after the throw and nothing reaches the wire.

**Status.** Keep. This is the deliberate divergence in the safe direction of entry 19
(h2lean stricter than node at encode time): node's sender and node's receiver cannot
agree with each other on this frame, so a node server sending it interoperates only with
receivers that are *looser* than node — exactly the request-smuggling surface the
receive-side rule closes. The receive path is node parity (commit 4082a9c); the send path
stays strict. By maintainer decision, recorded as such.

### 48. Client `WINDOW_UPDATE` cadence (consumption credit; the default now matches node's pairs)

**Scenario.** A peer streams a response body to a client whose application
never attaches a reader, or reads slower than the peer sends.

**History.** The client used to credit both receive windows on frame arrival
(`_accountData`/`_creditRecv`, reading or not), so five 16 KiB `DATA` frames
answered by no read released credit and the response ended normally; a slow
reader never throttled the peer. Differential probes against live v26.15.0
(`tools/probe-client-credit.js`, `tools/probe-flow-client-shapes.js`) showed
nghttp2 running with `NO_AUTO_WINDOW_UPDATE`: the same five frames produce no
stream `WINDOW_UPDATE` at all (the over-window fifth frame errors
`ERR_HTTP2_ERROR`), and a well-behaved peer stalls with the unread bytes held
at the advertised 65535 window. By
maintainer decision the client was converted to consumption-based stream
credit, matching node: `_consume` debits `stream._recvUsed` and accrues
`stream._unannounced`, and `_creditRecv` releases only consumed octets once
they cross half the advertised stream window. Entry 54 originally grew out of
the former arrival credit; its server-side close shape is unchanged, but its
8 MiB unread corollary no longer holds.

**Node** (measured on v26.15.0, `tools/probe-client-credit.js`,
`tools/probe-flow-cadence.js`, `tools/probe-flow-client-shapes.js`, both arms
in one session). Credit at 32768/32767 alternating pairs on each window:
1 MiB at 16 KiB frames produces 64 `WINDOW_UPDATE`s (32 on stream 0, 32 on
stream 1), with connection credit before stream credit in each pair.
After 81920 bytes (65535 + 16385) read back-to-back,
`state.localWindowSize` ends at 49150; after a parked 65535 and one bulk
resume (`tools/probe-flow-resume.js`), six updates leave: 32768/32767 on
stream 0, 65535 on stream 1, then 32768 on stream 0, 32768 on stream 1 and
32767 on stream 0.

**h2lean.** Stream credit follows consumption like node: no reader means no
stream `WINDOW_UPDATE`, so the peer stalls at the advertised window, and
unread response bytes cannot exceed it. With the `creditUpdateThreshold`
option (default `0.5`), the increment cadence is node's: thresholds and caps
are cached per window (`Math.floor(window × m)` / `Math.ceil(window × m)`) and
the default multiplier reproduces node's alternating 32768/32767 pairs —
`tools/probe-flow-cadence.js` prints byte-identical deltas and counts on both
arms (16×32768 + 16×32767 per level per MiB, 1048560 total), and shapes a, b,
d and e of `tools/probe-flow-client-shapes.js` show node's delta shapes. Three
residuals remain, each visible in the committed probes:

1. **Wire order inside one read batch.** h2lean emits a stream's update during
   frame dispatch and the connection's coalesced after the batch; node
   interleaves connection-before-stream per pair. Shape a, both arms in one
   session: h2lean `[s1 32768, s0 32768, s1 32767, s0 32767]`, node
   `[s0 32768, s1 32768, s0 32767, s1 32767]` — same deltas, different order.
2. **Credit-visibility timing.** `state.localWindowSize` reflects credit
   synchronously in h2lean and lags a turn in node: shape a ends `req.end` at
   65535 on h2lean against node's 49150, and the slow-reader shape c shows
   h2lean coalescing the stream credit to one 65535 update at the resume turn
   where node has already split 32768/32767 during the pause (3 updates against
   4, `tools/probe-flow-client-shapes.js`; the bulk-resume probe shows the same
   class — 7 updates against 6, `tools/probe-flow-resume.js`).
3. **The coarser cadence is now an operator choice.** Through 0.26.10 the
   one-update-per-crossing cadence (up to 65535, 34 per MiB) was h2lean's
   default; it remains available as `creditUpdateThreshold: 1` (measured 8
   updates per 4×65535 upload on both levels; `t = 0.75` gives 49151/49152
   pairs). A non-default threshold is not a divergence from node — node has no
   equivalent option, and node ignores unknown options entirely, so the option
   itself plus its validation (non-number → `ERR_INVALID_ARG_TYPE`, values
   outside (0, 1] → `ERR_OUT_OF_RANGE` on `createServer`, `createSecureServer`,
   `connect` and `performServerHandshake`) is h2lean-only surface, accepted by
   maintainer decision.

**Status.** The node cadence is the default and pinned on both arms in
`test/client/client-credit.test.js`,
`test/client/client-credit-backpressure.test.js` and
`test/client/client-unread-budget.test.js`; the option's pins and validation
live in `test/credit-update-threshold.test.js`. The three residuals above stay
as documented: the batched wire order and the credit-visibility timing are
properties of h2lean's one-staging-buffer-per-batch output path (#15 in
OPTIMIZATION.md) — matching node's interleaved order would mean emitting the
connection update mid-dispatch between stream updates, and the state timing
follows from crediting synchronously at consumption. The consumption
conversion itself is the maintainer decision recorded above. The
connection-level `WINDOW_UPDATE` trigger in the big-window slow-consumer shape
matched node at the default cadence and is recorded under entry 55.

### 49. Unread inbound DATA charges maxSessionMemory; over budget, new streams are refused on the wire

**Scenario.** A raw peer uploads DATA on one stream to a server whose
application never reads, past `maxSessionMemory` (both advertised windows big
enough to carry the upload), and then opens more streams on the same
connection. `tools/probe-unread-new-stream.js`, both stacks in one session:
budget 1 decimal MB, windows 8 MiB, 3.5 MiB unread on sid 1, then HEADERS on
sids 3 and 5.

**Node** (measured on v26.15.0, `tools/probe-unread-new-stream.js` and
`tools/probe-mem-matrix.js`). The documented contract
(nodejs.org/api/http2.html, `maxSessionMemory`) says "inbound DATA frames
retained by undrained streams … are all counted towards the current limit" and
"new `Http2Stream` instances will be rejected while this limit is exceeded".
Measured, neither happens observably: the upload is taken in full, and the two
probe streams bring no answer and no refusal — the peer sees nothing on the
wire, no `'stream'` event fires, no `RST_STREAM(ENHANCE_YOUR_CALM)` is sent,
the session stays up. Worse, under the same pressure node keeps reading the
socket and accepts DATA beyond the flow-control windows it advertised: with
both windows at 1 MiB a 4 MiB unread upload is taken whole (3 MiB over the
window) with no stream error and no GOAWAY, a 12 MiB upload takes 11 MiB over
the window with no visible ceiling, while the same violating peer with no
pressure (budget 10 MiB, 4 MiB upload) is killed with
`GOAWAY(FLOW_CONTROL_ERROR)` — the window enforcement is dropped exactly when
the budget should bind, at every tested budget (1, 2, 10; the trigger is unread
bytes > maxSessionMemory, so the default 10 MB budget is affected too). RFC
9113 §5.2.1 requires a receiver to either account an inbound flow-controlled
frame against its window or treat it as a connection error; node does neither.
See [issue](https://github.com/nodejs/node/issues/68395).

**h2lean.** The wire octets the applications have not read are charged
(`session._unreadBytes`, maintained at `_deliverData` and returned at every
consumption shape and at stream close), `_memUsed` includes them, and the
existing refusal point (after decode, before stream creation) answers an
over-budget stream creation with `RST_STREAM(ENHANCE_YOUR_CALM)` and node's
escalation to `ERR_HTTP2_ERROR` after `maxSessionRejectedStreams` refusals —
the documented node contract, made visible on the wire. The charge is exact:
`test/session-memory-unread-request.test.js` pins 3 670 016 octets queued, 0
after the application reads, 0 after the stream is closed unread, and the
refusal-then-recovery on the same connection. The unread bytes stay bounded by
the advertised windows besides (both roles return stream credit only on
consumption, see the operational note on `initialWindowSize`), so the budget
only matters when the operator advertises windows larger than it.

**Status.** By maintainer decision. h2lean implements node's documented
contract where node's measured behaviour delivers neither half of it; refusing
new streams while unread data is over the budget is the weaker interference
(open streams and their frames keep flowing; only admission is gated). node's
own documented answer for the over-budget session ("stops reading from the
socket") is not implemented: a socket pause interacts with the batch read
architecture (the two read backends — `socket.on('data')` and the
`attachRead` handle pump under `ephemeralBuffers` — stop at batch boundaries,
and a mid-batch stop would have to copy a view of the shared 64 KiB slab) and
is left as a possible follow-up, recorded in SECURITY.md's known-gaps text.
Recorded in SECURITY.md's limits table.

### 50. App-handler throws surface as uncaughtException after the read batch

**Scenario.** One raw-socket segment carries three DATA frames on one stream plus a
control stream; the application's `'data'` handler (or the `'stream'`/`'request'`
handler) throws on the first or last chunk. Fresh process per case, with
`uncaughtException` observed rather than swallowed.

**Node** (measured on v26.15.0). One `uncaughtException` (plain Error, code
undefined); no stream `'error'`; the victim still receives the remaining chunks
then `'end'` and `'close'`; no GOAWAY; other streams on the session deliver fully;
the next stream's handler still runs. Without an `uncaughtException` handler the
process crashes. The isolation is the per-callback C++ `MakeCallback` TryCatch
boundary at each stream-handle read turn — `addChunk` in
`internal/streams/readable.js` and `onStreamRead` in
`internal/stream_base_commons.js` have no try/catch of their own. node
interleaves the `uncaughtException` between chunks.

**h2lean.** The delivery gate and the app-callback dispatch wrap the emit in
try/catch, queue the error and schedule a real rethrow on `process.nextTick`
(never the batched pumps). Same event set and per-stream order: one
`uncaughtException`, remaining chunks, `'end'`/`'close'`, no GOAWAY, no stream
`'error'`, other streams unaffected. The queued rethrows fire after the
synchronous batch completes, so the `uncaughtException` lands after the last
chunk rather than between chunks.

**Status.** By maintainer decision. The timing shift is the unavoidable
consequence of a JS-layer emit boundary; matching node's interleaving would
require the C++ `MakeCallback` scope. Recorded so a transcript that pins the
exact position of the `uncaughtException` is not mistaken for a regression.

### 51. Mixed readable+data consumers see fewer 'readable' emissions

**Scenario.** A response stream fed three DATA chunks (one burst, and 5 ms apart —
both measured) with both a `'readable'` listener that drains via `read()` and a
`'data'` listener attached, in either attachment order. Fresh process per case;
the `'readable'` emissions are counted without deduplication.
`test/upstream/stream-readable-contract.test.js` runs this matrix.

**Node** (measured on v26.15.0). Four `'readable'` emissions for three chunks:
one before each chunk and one at EOF — `readable, data:alpha, readable,
data:bravo, readable, data:charlie, readable`. Stable across 10 fresh processes
per attachment order, at both gap 0 and gap 5 ms.

**h2lean.** Two `'readable'` emissions: one when the first chunk is parked and
one at EOF — `readable, data:alpha, data:bravo, data:charlie, readable`. The
chunks and their order are identical to node's; only the count differs. Stable
across 10 fresh processes per attachment order, at both gap 0 and gap 5 ms. The
delivery gate emits `'data'` directly on its fast path (lib/Readable.js), so a
burst of DATA frames skips native `addChunk`'s per-chunk `emitReadable` pump.

**Status.** By maintainer decision. The test pins the first `'readable'` event
and the ordered chunks both consumers observe, not the emission count, so the
matrix passes on both arms. Recorded so the count gap is not mistaken for a
regression; matching node's per-chunk `'readable'` would mean routing the gate's
fast path through native `addChunk`, which is the batching the gate exists to
avoid (OPTIMIZATION.md).

### 52. Server 'altsvc' and 'origin' events have no node counterpart

**Scenario.** A raw peer sends an ALTSVC frame (type 10, stream 0, URL origin) or an
ORIGIN frame (type 12, TLS connection) to a server whose session has a listener for
that event which throws. Fresh process per case, measured on v26.15.0.

**Node** (measured on v26.15.0). The server never emits either event. For ALTSVC,
nghttp2 excludes the server case in `nghttp2_session_on_altsvc_received`
(`nghttp2_session.c` v1.71), so `onAltSvc` is never called on a server session. For
ORIGIN, a raw TLS peer's frame is parsed but no `'origin'` event reaches the
application, with or without an active stream and whether sent in the preface write
or later. No `uncaughtException`, no GOAWAY, session stays up.

**h2lean.** The server emits both events when the frames arrive. A listener throw
propagates out of frame dispatch to `_dispatchFrame`'s catch and ends the session
with `GOAWAY(ERR_HTTP2_SESSION_ERROR)`. These two emits are deliberately left
unwrapped: node has no isolation contour to match, so there is nothing to wire.

**Status.** By maintainer decision. Recorded so the server-side throw contour is
not mistaken for a missed isolation site; the client-side counterparts are isolated
and wired (entry 50's mechanism, extended to the remaining session emits).

### 53. Fast-tick mode loses the foreign-tick position

**Scenario.** A server or client opts into `batchNextTick: true` (or `H2LEAN_BATCH_TICKS=1`).
A deferred callback scheduled by node's own `Readable` — `endReadableNT` in
`internal/streams/readable.js` — interleaves with h2lean's deferred end/close chain, which
rides `this._tick` (the shared pump, `lib/fast-tick.js`). Fresh process per case, measured
on v26.15.0.

**Node** (measured on v26.15.0). One `process.nextTick` queue: every deferred callback is a
separate entry, so a foreign tick keeps its position between two of the session's ticks.
`test/client/client-rst.test.js` passes in this mode.

**h2lean (default).** Same contour: `this._tick` is `process.nextTick`, so the native
`endReadableNT` tick and h2lean's end/close ticks interleave as node does. The suite passes.

**h2lean (fast mode).** The pump drains a whole generation as ONE real tick entry, so a
foreign tick cannot land between two of ours. Measured: `H2LEAN_BATCH_TICKS=1` makes
`test/client/client-rst.test.js`'s `code=8, es=false, end=false` case fail — `'end'` lands
after `'close 8'` instead of before it (`response, aborted, finish, data 100, close 8,
wEnded true, end` against node's `response, aborted, finish, end, data 100, close 8,
wEnded true`). AsyncLocalStorage context is likewise lost in deferred callbacks: the pump
runs them in its own context. Both are documented costs of the opt-in in `lib/fast-tick.js`
and README; the default stays node's tick.

**Status.** By maintainer decision. The pump is opt-in only and never patches global
`process.nextTick`; applications that read AsyncLocalStorage in deferred callbacks or
interleave their own ticks with the session's must leave the option off. The end/close
chain already routes through `this._tick`, so it is batched with the rest of the generation
when the option is on — no separate wiring.

### 54. A graceful close with a parked response (client arrival-credit shape, now historical)

**Scenario.** The server's `close()` lands while an in-flight response is parked on
flow control because the client never reads. Recommended arming an unref'd timer in `close()` and read it as the "kill switch" of node issue #66739 (fixed by PR #67114, which is about a queued request body
blocking an early response, not about a parked answer). The sweep's first verdict
here — "no self-close on either stack" — was wrong; the corrected measurement
follows.

**Node** (measured on live v26.15.0 pairs, both arms in one session,
`tools/probe-parked-close.js` plus the timestamped and cross-paired runs it grew
from). A 1 MiB compat response against a client that never reads; `close()` called
300 ms after the response headers. Node's own pair: no `session-close` inside a
12 s watch — no closing timer, the parked response holds the connection open.

**h2lean.** Same server behavior: a node client against an h2lean server sees no
close in 6 s — the server side matches node. But an h2lean client against a node
server finishes the whole response without reading it, so `close()` completes about
1 ms after it is called (`client-close` then `session-close`). The mechanism is
documented, not new: the client credits flow control when DATA arrives, not when the
application consumes — `lib/client/Http2ClientStream.js`'s header comment calls it
the "no-partial-credit shape" (`state.localWindowSize` shrinks on arrival). With
credit released at every read batch (`_endBatch` → `_creditRecv`), the server is
never stalled, the response completes, and the graceful close has nothing left to
wait for.

**The corollary the shape once bought — no longer holds at default settings.**
With arrival crediting, an untrusted server could push unbounded DATA into an
h2lean client whose application never reads: an 8 MiB response against a paused
`request()` streamed fully and landed in the readable's internal buffer
(`readableLength` 8388608), while node's client — which credits only on
consumption — held the same body at 65535, its advertised window. After the
conversion to consumption credit (entry 48), h2lean's client stalls the peer at
the advertised window like node: `readableLength` is capped by the window and the
8 MiB push no longer completes. `maxSessionMemory` was deliberately a server-side
budget when this entry was opened ("nothing for the client to enforce", written
when the client's inbound work meant request records and headers); unread
response bytes are a third inbound surface that comment did not cover, and the
client-side charge is now a backstop that binds only when the operator raises the
windows above the budget. The consumption-credit behaviour is pinned in
`test/client/client-unread-budget.test.js` and
`test/client/client-credit-backpressure.test.js`.

**Status.** Decided — the server-side close shape above stays as documented; the
client's former early completion is historical and disappeared with the
consumption conversion (`tools/probe-parked-close.js` now shows both arms holding
through the watch). The timer stays rejected (node
has none, and the h2lean server matches node). The ceiling question is decided
the first way: h2lean charges the wire octets parked unread
against the same `maxSessionMemory` budget the server enforces —
`DEFAULT_MAX_SESSION_MEMORY` moved to `lib/Http2Session.js`, shared by both roles,
the client's charge `Http2ClientSession._unreadBytes` maintained by the delivery
gate's `_onBytesParked`/`_onBytesConsumed` hooks on the client stream — and resets
the flooded stream with `RST_STREAM(ENHANCE_YOUR_CALM)`, dropping its charge so one
flooded stream cannot cascade resets into the rest; the session and every other
stream continue. node's client has no such trip: it holds unread response DATA in
nghttp2's handle buffer and credits on consumption, so its window caps the
retention (the same flood holds it at readableLength 65535). The bound is
h2lean's own, pinned on both arms in `test/client/client-unread-budget.test.js`;
SECURITY.md's `maxSessionMemory` row records the client side.

### 55. Client connection `WINDOW_UPDATE` trigger in a big-window slow-consumer shape

**Scenario.** A client calls `setLocalWindowSize(262144)` (sending the initial
`WINDOW_UPDATE(0, 196609)`), then receives a 262144-octet response in 16 KiB
frames while pausing 150 ms after each consumed chunk. Measured on live
v26.15.0 in one session with `tools/probe-flow-slow-bigwin.js`.

**Node.** Stream credit leaves on consumption turns: 32768 + 32767 at 47 ms,
then 65535 at 648, 1250 and 1999 ms. Connection credit leaves once, 147454 at
648 ms with 196605 octets sent, on the consumption turn that completes 65535
of stream credit (total connection credit 196609 + 147454 = 344063).

**h2lean (through 0.26.10).** Stream credit left on consumption turns as
65535 increments at 199, 349, 499 and 649 ms (entry 48's coarse cadence), and
connection credit left once, 196605 at 350 ms — one turn after the third
stream update, against half the effective connection window rather than on
the consumption turn that released stream credit (total connection credit
196609 + 196605 = 393214).

**Resolution.** The default `creditUpdateThreshold: 0.5` cadence (entry 48)
removed the divergence. Re-measured with `tools/probe-flow-slow-bigwin.js`
against a live v26.15.0, both arms in one session: h2lean now emits stream
32768 + 32767 on the first consumption turn, then 65535 per later turn, and
connection 147454 on the same turn as the first 65535 stream release — the
same shape, deltas and turn alignment as node (the wall-clock offsets differ
by the reader's scheduling, as they do between node runs). The remaining
cross-arm differences are entry 48's residuals: the wire order inside one
batch and the synchronous credit visibility in `state.localWindowSize`.

**Status.** Resolved at the default multiplier. The measured node numbers
above stay as the record of what the coarse cadence (now
`creditUpdateThreshold: 1`) did differently; pinned by
`tools/probe-flow-slow-bigwin.js` alongside entry 48's probes.

### 56. An abandoned pre-connect request reserves its stream id

**Scenario.** A client issues a request on a session whose connection is not
established yet (the pre-connect queue), then abandons it — the session is
destroyed, or the request is refused before it reaches the wire — while other
requests keep flowing. Measured on live v26.15.0 and h2lean in one session while
pinning the refusal invariant in `test/client/client-request-memo-snapshot.test.js`
("a memo hit replay after an abandoned first sighting refuses like node").

**Node.** The abandoned request never reserves a stream id: its `stream.id` is
`undefined`, and the subsequent tracked requests are refused at ids 1, 3, 5.

**h2lean.** The abandoned request reserves id 1 (the queue opens the odd-id
space when the request is queued, not when its HEADERS hit the wire), and the
same subsequent refusals number 3, 5, 7.

**Why not implemented.** Diagnostic-only: the id shift is visible in
`stream.id` and in the RST_STREAM/`frameError` sids of the later refusals, and
the reserved id-space burns one slot faster, but there is no wire desync —
both stacks send the same frames in the same order with the same codes, and
every response event carries the id of the stream that produced it. Emulating
node's laziness would mean deferring the id assignment out of the queue open
path, a structural change to the client's request pipeline for a value the
application can only observe after it has abandoned the request. The memo
snapshot test normalises the sids with this entry cited; the refusal
invariant itself is pinned identically on both arms.

**Status.** Decided — h2lean keeps the reservation; the divergence is
recorded, not closed.

### 57. Client `cork()` counts corks but does not defer DATA

**Scenario.** A client calls `stream.cork()`, writes `'AAA'`, checks
`writableLength` and what the peer received, then calls `uncork()` and writes
`'BBB'`. Pinned in `test/client/client-cork-deferred.test.js` against a fixed
`node:http2` server so only the client arm varies.

**Node.** `Http2Stream extends Duplex` (`internal/http2/core.js`); while corked
the Writable state buffers the write (`writableLength === 3`, peer `got === ''`).
`uncork()` reaching 0 flushes `'AAA'`, and the final body is `'AAABBB'`.

**h2lean.** The client stream is a hand-written Stream over the shared
`lib/Http2Stream.js` base: `cork()`/`uncork()` maintain the counter and
`writableCorked`, but `write()` puts `'AAA'` on the wire immediately. This is
the client-side twin of the server divergence pinned in
`test/cork-parity.test.js`.

**Why not implemented.** No wire desync or lost bytes: the peer sees the same
octets in the same order, only earlier. Making the client hand-written stream
defer writes through a real cork buffer means adding Writable-style buffering
and cork-state plumbing to `lib/Http2Stream.js` and `lib/client/Http2ClientStream.js`
for an observable that is local to the caller's socket buffer timing.
`test/client/client-stream-surface.test.js` pins the counter parity and the new
file pins the deferred-byte difference.

**Status.** Decided — recorded, not closed; the same decision as the server
cork divergence.

### 58. Client idle timeout fires during a slow upload

**Scenario.** A client sets a 200 ms `setTimeout` and trickles a POST body in
8 writes of 60 ms each (480 ms of continuous activity, more than twice the
timeout). Pinned in `test/client/client-idle-slow-writer.test.js`.

**Node.** `Http2Stream.prototype.write` calls `session[kUpdateTimer]()`
(`internal/http2/core.js`), which refreshes the timer, and `callTimeout()`
refreshes again while `writeQueueSize > 0` and `chunksSentSinceLastWrite` has
changed. The timeout is held off for the whole upload; after the stream goes
quiet the session emits `'timeout'` once and stays alive.

**h2lean.** The client arms a one-shot native timer in `setTimeout()`
(`lib/Http2Session.js`, `lib/client/Http2ClientSession.js`) with no refresh on
write activity, so it emits `'timeout'` in the middle of the upload (once per
armed period), while the session remains alive.

**Why not implemented.** Both stacks deliver the complete body and neither
destroys the session on timeout; the difference is when the application's
`'timeout'` callback runs. Refreshing h2lean's shared 499 ms fast-timer clock
per write would change the batching cadence of every idle and keep-alive
timeout in the process, which is a larger structural change than this
application-visible timing difference warrants.

**Status.** Decided — recorded, not closed.

### 59. Server write callback ordering relative to inbound `'end'`

**Scenario.** `test/upstream/write-callbacks.test.js` writes `'abc'` with a
callback that ends the stream with `'xyz'`, on both sides, and records the
event order. Measured 8 rounds per arm on live v26.15.0 and h2lean in one
session: `server-write-return`, `client-write-return`, their two callbacks,
`client-end:abcxyz` and `server-end:abcxyz` all occur, with the same chunks and
no errors.

**Node.** In all 8 rounds `server-end:abcxyz` precedes `server-write-cb`:
node defers the server's write callback until the DATA has been flushed.

**h2lean.** In all 8 rounds `server-write-cb` precedes `server-end:abcxyz`:
the callback runs when the write is staged, before the peer's `'end'` arrives.

**Why not implemented.** No protocol or causal violation: every write callback
still runs, both directions deliver `['abc', 'xyz']`, and the test asserts the
cross-side causal partial order instead of sorting it away. Deferring write
callbacks to post-flush would touch the shared outbound staging path
(AGENTS.md §5) for an ordering invisible on the wire.

**Status.** Decided — recorded, not closed.

## Checked non-bugs

Sweeps also flagged shapes that measured as none. These are recorded so
the same suspicion is not re-litigated; they are not divergences from node, and
each names where the verdict comes from.

**Inbound GOAWAY Last-Stream-ID parity.** The server refuses an odd id
and accepts every even one — re-measured on a live v26.15.0 pair in one session
(`tools/probe-goaway-last-parity.js`): last=3 → session `ERR_HTTP2_ERROR` /
"Protocol error" and close on both stacks; last=4 → accepted and graceful on both.
The client deliberately has no parity check: a server's last-stream-id is odd or
zero by role construction (the highest odd id it processed, pinned by
`test/server-push.test.js`'s "names the highest inbound odd id, not push ids"), and
node's own client sends last=0 because the C layer substitutes the last processed
id, which for a client is the highest promised push id.

**Late DATA on a fully closed stream.** The
sweep reported h2lean answering `GOAWAY(STREAM_CLOSED)` where node stays silent and
credits the windows. Not reproducible on the current revision. Measured with
`tools/probe-closed-sid-data.js`, four shapes, both arms, one session: late DATA on
a fully closed and answered stream — silence plus connection-window credit on both
(node two 32768 increments, h2lean one coalesced increment; the coalescing is the
cadence class of entry 32); `DATA(END_STREAM)` plus one more `DATA` in one read, and
`HEADERS` without END_STREAM plus `DATA(END_STREAM)` in one read —
`GOAWAY(STREAM_CLOSED)` "DATA: stream in half-closed(remote)" on both; DATA after
the client's `RST_STREAM` — silence plus credit on both. The server's branch table
in `_accountData` (gone → discard + credit, `_ended` in-batch → STREAM_CLOSED,
idle → PROTOCOL_ERROR, never-seen ≤ highest → discard + credit) matches node's
measured answers branch for branch.

**`_flush` inside a batch leaves `_inBatch` set.** The interim `_flush`
calls from `sendData` and `_windowUpdate` are exactly the intra-batch contour, and
`_schedule` is gated on `_inBatch`; `_endBatch` clears the flag when the read ends.
Verified by walking both call sites; do not "repair" the flag without a failing
transcript.

**`_wuStreams` survives an aborted read batch.** The list holds strong
references until the session dies as a whole; the destroy walk clears everything.
Nothing leaks; walk-verified.

**`__proto__`-named header fields.** `request()` reads `Object.keys`, so
an assignment-created `__proto__` key is invisible on both stacks and a
`defineProperty` key is visible on both, handled alike. Parity by construction,
measured against node's header-string builder during the sweep.

**`maxHeaderListPairs` counts client trailers.** `_refuseHeaders` counts
every line of the block, trailers included.

**Shape-cache hits re-check `maxHeaderListSize`.** The byte-limit
comparison runs on every request, hit path included.

**`setLocalWindowSize` after SETTINGS ACK.** Streams opened before the
call keep the initial window they opened with; node does the same.

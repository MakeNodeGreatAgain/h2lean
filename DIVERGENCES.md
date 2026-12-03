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

### 2. HTTP/1 refusal on the h2 preamble: the second GOAWAY stays

**Scenario.** An h2 client speaks to an HTTP/1 server that answers the preface
with `400`.

**Node.** One `GOAWAY(1, "SETTINGS expected")`, then `ERR_HTTP2_ERROR / Error /
"Protocol error"` on the request and the session.

**h2lean.** The public error message is ported, but the wire is not: the first
GOAWAY carries `code=6` and h2lean's own debug text, and `destroy(err)` emits a
second `GOAWAY(2)`.

**Why no fix.** The first-frame check itself is safe to add on the client, but
the second GOAWAY comes from the destroy path shared with graceful close
(entries 4 and 6). Three measured, rejected fixes in that area stand; changing
it would re-litigate a standing decision without a new paired measurement. Only
the observable error message was aligned.

### 3. `destroy()` before connect does not emit `'connect'`

**Scenario.** `client.destroy()` while the socket is still connecting.

**Node.** `setupHandle` still emits `'connect'` (once) on the destroyed session
so that the internal `on('connect')` handlers are cleared, then error and close.

**h2lean.** No `'connect'`: `destroy()` calls `socket.destroy()` synchronously,
so `_start()` never runs.

**Why no fix.** Emitting `'connect'` here requires letting the socket reach the
connect path after the application destroyed the session, i.e. changing the
socket teardown of the graceful-close state machine — the same frozen decision
as entry 2. `close()` before connect *was* aligned (its `'connect'`/`'close'`
order is pinned in `test/upstream/client-shutdown-before-connect.test.js`);
`destroy()` was deliberately left alone.

### 4. Graceful close: who is allowed to finish it

h2lean's predicate is
`_liveStreams === 0 && _outLen === 0 && _frozenLen === 0` (bytes handed to the
socket with the write callback still owed) and it is re-run at `close()` and on
a stream teardown. node's is `handle.hasPendingData()` — bytes still inside
nghttp2, which its own write path drains before returning — re-run from
`Http2Stream`'s teardown in a `setImmediate` ("Delay with setImmediate so we
don't do it on the nghttp2 stack") and from nghttp2's
`ongracefulclosecomplete`. The consequence is measured, not theoretical:
close a session whose last stream is then answered normally, with a peer that
says nothing back, and node destroys it within milliseconds while h2lean sits
with live streams 0, queued bytes 0 and the callback delivered — forever
(`test/goaway.test.js` pins both arms; `tools/probe-stream-teardown.js`, case
`request-ended`, prints it). Two fixes were tried and both were measured, so
this is a decision and not an oversight: re-checking inside `_onWritten` costs
seventeen event-order traces that agree with node today, and the node-faithful
deferred version (`setImmediate`) still costs seven — the session's `'close'`
then goes out before the peer's. The third option is the structural one:
node's `finishSessionClose` **does not destroy the socket of a gracefully
closing session** — it ends it, `resume()`s it and waits for the peer, and
`session.destroyed` is a state flag set in `closeSession()`, not a statement
about the socket. h2lean still conflates the two: the socket teardown now has
node's shape (end, then destroy after the flush — AGENTS.md §8, anchor 15), but
the read side does not, so the peer's answer to our GOAWAY cannot arrive. What
is missing here is the predicate, not the teardown: nothing re-runs
`_maybeFinishClose()` once the last stream has answered.

### 5. An `end()` with no body on a stream that never responded

node puts nothing on the wire: no HEADERS, no DATA, no END_STREAM, and
`headersSent` stays false — the writable side finishes and the stream is let
go only when the connection is. h2lean answers `200` with an empty `DATA/ES`,
because a stream the peer never gets an answer on is released only by the idle
timeout. Pinned as a KNOWN DIVERGENCE in `test/response-start.test.js`, which
`tools/probe-response-start.js` measures both arms for. Matching node means a
local-half close with no frame at all, a shape no teardown trace covers today.
Two adjacent measured facts go with it: the auto-respond h2lean now shares
with node belongs to the **write** path, not to `end()` (`write('x')` alone puts
HEADERS in front of the DATA — h2lean used to queue the body first), and node's
`Http2Stream` is a `Duplex`, so it emits `'finish'` on the stream object while
h2lean's stream is an `EventEmitter` and does not.

### 6. An answer queued in the same read batch as a refusal goes out here and is discarded by node

A handler that responds as soon as the stream opens has its HEADERS flushed by
h2lean even when a later frame in the batch breaks a message-framing rule;
nghttp2 drops the queued response and the peer sees only the reset. Measured
with `tools/probe-inbound-limits.js` (cases M1, M1b, N1, N2, P6, P8 — three
runs each, no variation): the **codes agree**, only whether a HEADERS reaches
the peer differs. A handler that answers after reading the body has nothing
queued at refuse time and the two stacks then agree completely, which is why
the parity tests for those rules are written with `respond: 'read'`. Matching
node means discarding outbound state at refuse time — the stream-object-lifetime
and graceful-close conflation of entry 4, not a patch. Pinned as a KNOWN
DIVERGENCE in `test/inbound-limits.test.js`. It is also what leaves the two
h2lean-only arms in `npm run spec` (http2/8.1.2.6, the `content-length` promise
that does not equal the sum of several DATA frames, once over h2c and once over
TLS): the spec target answers without reading (so the queued 200 is in the
batch), and the frames the two stacks send for the shape are the SAME code —
`RST_STREAM(PROTOCOL_ERROR)` short, `GOAWAY(INTERNAL_ERROR)` long — only
h2lean's HEADERS reaches the tool first and node's does not. Re-run against a
reading handler and the arm is green; the content-length accounting itself is
at parity.

The **destroy** side of the same decision is measured by
`tools/probe-zero-write.js` and pinned in `test/response-start.test.js`: a
response started and then destroyed in the same turn of the loop (`write('')`,
`respond()`, `respond()+end()`, `respond()+close()`) reaches the peer here and
not on node, where nghttp2 has the HEADERS queued but nothing has sent them
before the teardown discards them — the peer sees `RST_STREAM(0)` alone. The
trigger is the turn, not the empty write: `write('x')` then `destroy()` flushes
on both arms, and so does a destroy a `setImmediate` later.
`respond()+end('body')` then `destroy()` loses the END_STREAM on node (its
`endCheckNT` had not run) and keeps it here. `headersSent` and `rstCode` agree
on every shape. Which of the two node wires a shape produces is nghttp2's
write batching, not a rule: the discard is node 26's norm and the older majors
send the queued response, but node 22 discarded the `write('')` shape in CI
(the transcript resolved on the terminal RST in ~125 ms, so no window was
involved) and the refusal-batch test caught node 26 answering once under
full-suite load — so the test pins the rule, a started response ending in the
unread-request `RST_STREAM(0)` with `headersSent` true on both stacks, plus
h2lean's exact wire, and keeps the per-major wires as norms for the failure
message. Matching node means discarding outbound state at destroy time, and
the staging buffer is flat bytes with no per-stream handle on them — the same
patch the refusal case needs, not a second one.

### 7. Which of two broken rules a header frame reports

A CONTINUATION that is both over SETTINGS_MAX_FRAME_SIZE and not decodable as
HPACK gets `GOAWAY(COMPRESSION_ERROR)` from node and
`GOAWAY(FRAME_SIZE_ERROR)` from h2lean: nghttp2 hands a header block to the
decoder while its octets are still arriving, so the decoding failure is what
the peer is told first, while `_allowFrame()` refuses on the length without
reading the payload at all. When the oversized block IS valid HPACK both
stacks answer FRAME_SIZE_ERROR, and that case is asserted as a plain parity
test; the undecodable one is pinned beside it as a KNOWN DIVERGENCE in
`test/inbound-limits.test.js`. Matching node here would mean moving the length
check after the decode — giving up the earliest refusal in the inbound path so
that an error code a peer cannot act on matches octet for octet.

### 8. Teardown event order

For a request the application never read, node emits `req`'s `'end'`/`'close'`
before the response finishes; h2lean emits them as the stream is torn down.
All events fire; the order within the teardown turn differs. Documented in
`lib/server/compat.js` and tolerated in `test/event-order.test.js` by exactly
two allowances: the compat teardown tail is compared as a sorted **set**
(`TEARDOWN_IGNORED` is empty — every event is present on both sides), and
`normalize()` collapses a **repeated** `session.goaway`, because node's
already-destroyed session never reports the peer's echo of ours while h2lean
is still reading it. Nothing else in any trace is forgiven; adding a third
rule needs a reason written next to it.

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

### 10. `req.pause()`/`req.read()` do not slow the peer down

Stream credit is released as the buffered body is consumed and connection
credit in half-window steps, not per `read()`. Documented in
`lib/server/compat.js`; closing it would need partial credit accounting.

### 11. A caller that mutates its headers object after `respond()` sees the mutation in h2lean's `sentHeaders`, not in node's

node copies the map in `prepareResponseHeadersObject()` and stores that copy
in `kSentHeaders` synchronously inside `respond()` (`internal/http2/core.js:2677-2708`,
`:2665`); an array is kept raw and the getter builds the object from it later
(`:2225-2253`). h2lean keeps the caller's map in
`Http2ServerStream._sentSrc` and builds `hdr.responseView()` lazily at the
first getter read, so the getter reflects later writes. Measured in one session
against both live servers: `respond({ abc: 'one' })`, then
`h.abc = 'TWO'; h.late = 'LATE'` before the first read gives
`sentHeaders.abc === 'one'`, `sentHeaders.late === undefined` on node and
`'TWO'` / `'LATE'` on h2lean (both null-prototype objects, both with the
resolved `:status`). The same laziness keeps the caller's object reachable
until the getter runs or the stream is collected; `_sentDate` is not a
duplicate calculation — `respond()` already reads `hdr.sent.date` right after
the encoder, which also covers a cache hit. Closing this means an eager
null-prototype copy on **every** `respond()`, including the responses whose
`sentHeaders` is never read, and preserving the frozen-object identity the
block cache needs — a hot-path change that has not been measured, so it stays
here as a decision rather than an unfinished fix.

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
h2lean now calls `hdr.prepare()` on the refused branch
(`lib/server/Http2ServerStream.js`), which fills `hdr.sent` for `sentHeaders`
without encoding a block, so the encoder does not advance when no HEADERS
reaches the peer and the peer cannot be desynchronised. The remaining
difference is observable only through the throw and the two getters; there is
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
arms sit in it over h2c and six over TLS on the run in `out/spec-final2.txt`;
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
the server had answered and the frame was discarded. Measured with
`out/probe-h2spec-51.js` (local scratch; both frames in one write versus two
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
methods/getters over the hand-rolled core. Deliberate: a Duplex base costs
~1.4 µs/req of intrinsic machinery (OPTIMIZATION.md item 41).
`on('data'/'end')`, `pause/resume`, `write/end`, `setTimeout`, `priority`,
`sendTrailers` all work. A related observable: node's `Http2Stream` emits
`'finish'` on the stream object; h2lean's `EventEmitter` stream does not (see
entry 5).

### 16. `server.timeout` getter is absent

`setTimeout()` is present; the getter is not.

### 17. `'ready'` is not emitted on a stream

node emits it when the stream id is assigned.

### 18. Options accepted but ignored: `headerHintTimeout`/`headerHintSize`

No 1xx informational-flood guard. `paddingStrategy` (0/1/2, with node's
8-octet-aligned and 255-octet-pad wire shapes) and `maxSessionMemory`
(per-stream and retained-header budget with node's ENHANCE_YOUR_CALM refusal
and callback-failure teardown) are implemented and documented in SECURITY.md.

### 19. h2lean is stricter than node at encode time on header fields

Request-smuggling defense by construction (RFC 9113 §10.3): field names must
be lower-case tokens, values may not carry NUL/CR/LF, and connection-specific
fields are refused in both directions — all refused at encode time, *before a
single octet reaches the wire*. Node accepts some of these, so this is a
deliberate, measured divergence in the strict direction. Note the asymmetry
recorded in SECURITY.md: the server refuses to *send* a value carrying a CR
and drops one that arrives, but the client keeps node's behaviour and puts
such a value on the wire.

## Found while porting node's upstream tests

### 20. The compat response stream has no `_writableState` or `'drain'`

node's `res.stream` is a `Writable`, so the upstream test can set
`_writableState.highWaterMark` and observe the stream emit `'drain'` when credit
returns. h2lean's compat `res.stream` is its own `Http2ServerStream` (entry 15):
the assignment throws a `TypeError`, no `'drain'` is emitted from that object,
and h2lean's real backpressure is credit-based on `write()`. Found while porting
`test/upstream/compat-serverresponse-drain.test.js`; this is a deliberate cost
trade, not a missing feature to patch: making the stream a Duplex was measured at
+1.4 µs/req intrinsic and ×1.54 end-to-end `cpuPerReq` on a small GET.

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

After the parity fix the observable transcript of a peer disabling
`SETTINGS_ENABLE_CONNECT_PROTOCOL` matches node, including the deferred session
error and `rstCode` 2. The wire does not: h2lean sends HEADERS and DATA before
its GOAWAY and emits two GOAWAYs (code 1 with the debug string, then code 2 from
`destroy()`), while node sends no HEADERS and one GOAWAY. The second GOAWAY is
the shared teardown shape of entry 2, not something the CONNECT path adds.

### 23. Error shape (group with info-headers + client validation)

**Scenario.** Invalid informational statuses/pseudoheaders in
`stream.additionalHeaders()`, and invalid header names in the client API.

**Node.** `additionalHeaders({':status':201})` throws a `RangeError` with code
`ERR_HTTP2_INVALID_INFO_STATUS` and message `Invalid informational status code: 201`;
`:status: 101` is an `Error` with `ERR_HTTP2_STATUS_101` and
`HTTP status code 101 (Switching Protocols) is forbidden in HTTP/2`;
`:method: POST` is a `TypeError` with `ERR_HTTP2_INVALID_PSEUDOHEADER` and
`'":method" is an invalid pseudoheader or is used incorrectly'`. A client
`request()` with an invalid name throws a `TypeError` with
`Header name must be a valid HTTP token ["<name>"]`; an unknown pseudo-header
`:test` throws `ERR_HTTP2_INVALID_PSEUDOHEADER` with the same quoted phrasing.

**h2lean.** All of those are plain `Error` instances. The first two use the same
codes with shorter messages (`invalid informational status code: 201`,
`HTTP status code 101 is disallowed`). The pseudoheaders use
`ERR_HTTP2_PSEUDOHEADER_NOT_ALLOWED` with `cannot send :method/:test ...`; the
client invalid-name error is `Error` with `<name> is an invalid header token`
(no node-style `code` for that one).

**Why no fix.** The wire and control flow agree — both stacks refuse the same
inputs. h2lean's hand-rolled validator (`lib/headers.js`, `prepare()`) shares one
response/request path and emits its own shorter strings; reproducing node's
per-call error class, quoted phrasing and error code would mean duplicating
node's error catalogue for text that is never observable on the wire. The ports
pin node's values and record h2lean's separately.

### 24. Client-side stream surface

**Scenario.** Inspect a client stream's `additionalHeaders`, the third argument
of the server `'stream'` event, and `_writableState.decodeStrings`.

**Node.** Client stream `additionalHeaders` is `undefined`; the server `'stream'`
event's third argument is the numeric flags value `5`; the request's internal
`_writableState.decodeStrings` is `false`.

**h2lean.** `additionalHeaders` is an array holding inbound 1xx blocks; the
`'stream'` event's third argument is `{ endStream: true }`; `_writableState` is
absent on the hand-rolled stream so `decodeStrings` is `undefined`.

**Why no fix.** h2lean records inbound informational blocks on the client to
drive `'information'`/`'continue'` without a C++ layer; node keeps them private.
The flags argument and `_writableState` are the same hand-rolled-stream shape
already recorded in entries 15 and 20. The wire bytes are identical on every
encoding; none of these fields is a documented application contract.

### 25. Typed arrays passed to `getUnpackedSettings`

**Scenario.** `getUnpackedSettings(new Uint16Array([...]))`.

**Node.** Reads the view by element, so the values are word-sized
(`headerTableSize 100`, `maxConcurrentStreams 200`, `maxFrameSize 20000`, etc.),
matching `internal/buffer.readUInt16BE`'s `buf[offset]` on a typed array.

**h2lean.** Wraps the view in a Buffer and reads octets, so the word array
decodes as a single custom setting `{ '0': 67108864 }`.

**Why no fix.** Node's element-indexed read of typed arrays is a quirk of
`readUInt16BE` on a non-Buffer view; h2lean's decoder is octet-based by design
and Buffer/DataView inputs agree with node. The divergence is confined to
non-Uint8 typed-array arguments, which are not how packed SETTINGS are produced.

### 26. Inbound GOAWAY with a non-zero last stream id

**Scenario.** A client sends `GOAWAY` with lastStreamId 1 (not the highest id
the server could have received).

**Node.** The server emits one `'sessionError'` with `{ ERR_HTTP2_ERROR,
"Protocol error", ServerHttp2Session }` and closes the session. With
lastStreamId 0 there is no error.

**h2lean.** Accepts the frame, emits `'goaway'`, keeps the session alive and
emits no `'sessionError'`.

**Why no fix.** This is an inbound-validation gap, not an event-name difference:
node's C layer rejects a non-zero id here, h2lean's frame dispatch accepts it.
Adding the check is feasible, but it is a protocol-behaviour change to the
server and must be decided with a paired measurement against SECURITY.md's
inbound rules; the port records the node value without changing the server.

### 27. Client HEADERS batching

**Scenario.** With server `SETTINGS_MAX_CONCURRENT_STREAMS=1`, open two requests
before the first completes.

**Node.** Both HEADERS leave in one socket write; the server sees two concurrent
streams and its `'stream'` handler runs once (the second is refused).

**h2lean.** The two HEADERS leave in separate socket writes; the server
dispatches its handler twice.

**Why no fix.** The client stages each `request()` separately instead of
coalescing HEADERS across calls in the same turn. Matching node would mean
reworking the client's outbound batching for a timing difference that does not
change the wire frames themselves. The port fixes the client to node:http2 so
the server arm is measured without this race; no paired measurement of the
client batching has been taken.

### 28. Client-side `maxSessionMemory`

**Scenario.** A client with `maxSessionMemory` set low and several unanswered
streams sends more requests.

**Node.** Rejects further requests with `ERR_HTTP2_SESSION_MEMORY_EXCEEDED`.

**h2lean.** No client-side enforcement; requests are accepted.

**Why no fix.** The server enforces `maxSessionMemory` (SECURITY.md) where
untrusted bytes arrive; the client path has no equivalent frame-preparation
accounting (`lib/client/Http2ClientSession.js`). Adding it means modelling
nghttp2's admission accounting on an arm that is not the trust boundary.

### 29. GOAWAY opaque data and lastStreamID

**Scenario.** `session.goaway(code, lastStreamID, opaqueData)` with a Buffer as
the opaque data, and with `lastStreamID = 0` while stream 1 is still open.

**Node.** A Buffer of five octets is accepted and sent as
`GOAWAY(code=0, lastStreamID=1, data=0102030405)`, the request completes with
`response/end/close`. A zero `lastStreamID` is substituted with 1 so the open
stream still completes.

**h2lean.** A Buffer raises `ERR_HTTP2_SESSION_ERROR` with the message
`argument must be a string`; the resulting GOAWAY carries `PROTOCOL_ERROR (2)`
and the message text as data. A zero `lastStreamID` is sent as 0, the session is
torn down and the request reports `ERR_HTTP2_STREAM_ERROR` with no response.
With an explicit `lastStreamID = 1` or a string argument the transcripts agree.

**Why no fix.** Two independent differences in the GOAWAY path: the argument
type check and the zero-id substitution. Both are local to `goaway()` and could
be aligned, but the port records them instead of changing the library; no
measurement has established a caller that depends on the Buffer form or on the
substitution, and the standing GOAWAY/teardown decisions (entries 2, 4, 6) are
shared with this path.

### 30. Client stack depth and write() backpressure on many small writes

**Scenario.** A client writes thousands of small (6-byte) request bodies in one
synchronous loop before ending the stream.

**Node.** 4000 `write()` calls are all accepted (return `true`), the response
ends and closes with no error.

**h2lean.** Around 1700-1800 calls the loop throws `RangeError: Maximum call
stack size exceeded` from the mutual recursion between
`Http2ClientSession._pump` and `Http2ClientStream._driveW`. For the 1200-write
arm that fits, every `write()` returns `false` although delivery is identical.

**Why no fix.** The recursion and the credit signal are in the client's pump,
not in a protocol rule: 4000 writes are legal and node handles them. This is a
true defect and a candidate fix (flatten the pump loop and align the
backpressure return), but it needs a paired measurement of the fix against the
node arm before any change; the port fixes the large arm to a node client and
keeps a reduced h2lean arm with the divergence pinned.

### 31. `maxSessionInvalidFrames` on the client

**Scenario.** A client with `maxSessionInvalidFrames: 0` receives a stream of
empty DATA frames that never carry END_STREAM (upstream's
`test-http2-empty-frame-without-eof.js` fixture).

**Node.** The option is honored: the stream and the session both report
`ERR_HTTP2_TOO_MANY_INVALID_FRAMES` with the message `Too many invalid HTTP/2
frames`, and the body is not delivered. With the limit at 2 the fixture ends
normally (3419 octets).

**h2lean.** The client ignores the option: all 3419 octets are delivered with no
error at either level.

**Why no fix.** SECURITY.md records the invalid-frame limit on the server, where
untrusted bytes are terminated. The client path does not run that counter. It
is a limit gap on an arm that is not the trust boundary; adding it needs a
measurement of the client-side accounting before changing the client state
machine. The port pins the node values and records h2lean's transcript.

### 32. Response memory budget: h2lean refuses where node serves

**Scenario.** A server with `maxSessionMemory: 1000` sends 100 responses of
139837 bytes each.

**Node.** All 100 requests complete with the exact body and no errors.

**h2lean.** 61 complete; the other 39 are refused with `RST_STREAM(REFUSED_STREAM,
7)`, which the clients report as `ERR_HTTP2_STREAM_ERROR`. Reproduced in
isolated and concurrent runs with both node and h2lean clients.

**Why no fix.** This is the opposite direction from nghttp2's memory accounting:
h2lean's own per-session budget (SECURITY.md) trips before node's does on a
large owned-body workload. Making them agree means either changing the budget
or how queued owned bodies are charged; that is a security-limit change to the
server and must be decided with a paired measurement, not by a test port. The
port pins both transcripts separately rather than bending either arm.

### 33. Empty POST body: END_STREAM placement

**Scenario.** An h2lean client sends a POST with no body.

**Node.** The HEADERS frame has no END_STREAM; the stream ends with an empty
DATA frame carrying the flag, so `endAfterHeaders` is false at `end`.

**h2lean.** END_STREAM is placed on the HEADERS frame directly; a node server
reads `endAfterHeaders === true` at `end`. The moments upstream asserts
(flags at handler entry and at the client's `response`) agree on all stacks,
and the peer always sees a correctly ended stream.

**Why no fix.** h2lean coalesces an empty body into the HEADERS frame instead of
emitting an empty DATA frame. Both are legal (RFC 9113 6.3/6.4) and the wire
frames differ only in the flag bit, so the port records it without asserting a
failing pin. Aligning it would mean staging a zero-length DATA frame for every
empty request, an extra frame per request with no measured compatibility gain.

## Minor, observed but not pinned

* For CONNECT without `:protocol`, node computes the request origin as
  `undefined://…`; h2lean uses the session scheme. The origin is used for RFC
  8336 421 handling, and no test reaches it with a CONNECT request.
* Node validates request headers before request options; h2lean validates the
  options first. Both reject the same calls, but the first error differs when a
  call breaks two rules at once.
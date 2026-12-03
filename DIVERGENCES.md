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

## Compat-layer `(req, res)` gaps

### 20. A stream error reaches the compat request in h2lean

**Scenario.** A compat server handler writes part of the answer, then destroys the
underlying stream with a known `Error`.

**Node.** The same `Error` reaches `res.stream`. The request emits `'aborted'`
with `complete=true`, then `'end'` and exactly one `'close'`, and no `'error'`.
The response emits neither `'error'` nor `'aborted'`; the client sees the written
chunk and both closes.

**h2lean.** The same `Error` reaches `res.stream` and the request still reports
`aborted` and `complete=true`, but the request also emits `'error'` with that
object, never emits `'end'`, and emits `'close'` twice.

**Why no fix.** This is one of the deliberate differences listed in
`lib/server/compat.js`: `onRequestError` destroys the compat request with the
stream error so an application listening only on `res` still sees the failure.
node's `onStreamError` is purposefully blank ("errors in compatibility mode are
not forwarded to the request and response objects"), and its
`onStreamCloseRequest` pushes the EOF, resumes an unread request and emits one
`'close'`. h2lean's early destroy suppresses the queued EOF and the later stream
`'close'` emits the second request close. Removing that subscription would
change the public error surface of every compat request, not only this corner;
the exact transcripts of both sides are pinned in
`test/upstream/compat-errors.test.js`.

The same mechanism appears when a peer resets with CANCEL a stream whose body
is shorter than its `content-length`: node's request still reports no `error`,
one `close` and a late `end`, while h2lean's short-body check in
`Http2ServerStream._remoteEnded()` produces a stream error that reaches the
request and is followed by a second `close`. Both clients see `rstCode 8` in
that shape; which error the server stream itself reports was not inspected.
The shape is pinned in
`test/upstream/compat-serverrequest-end-after-abort.test.js`.

**Source.** `internal/http2/compat.js` `onStreamError` / `onStreamCloseRequest`;
`lib/server/compat.js` `onRequestError` / `onRequestClose`;
`lib/server/Http2ServerStream.js` `_remoteEnded`.

### 21. Compat method setter: same codes, different error class and message

**Scenario.** A compat request handler assigns `req.method = '   '` and then
`req.method = true`.

**Node.** `ERR_INVALID_ARG_VALUE` (`TypeError`) with "The argument 'method' is
invalid. Received '   '" and `ERR_INVALID_ARG_TYPE` (`TypeError`) with
"The \"method\" argument must be of type string. Received type boolean (true)".

**h2lean.** Both codes match; the error name is `Error`, and the messages are
`method must not be empty` and `method must be a string`.

**Why no fix.** Both calls are refused with the same codes, so the observable
contract used for dispatch is equal; the class and text come from node's
internal `validateString()` / `ERR_INVALID_ARG_VALUE`, while h2lean's compat
setter builds a plain `Error` through its `err()` helper. Reproducing node's
internal validator text would mean rebuilding those messages in h2lean, with no
behavioural gain beyond the codes that already agree. The two lines are gated by name in
`test/upstream/compat-serverrequest-headers.test.js`.

**Source.** `internal/http2/compat.js` `set method`; `internal/errors.js`
`ERR_INVALID_ARG_VALUE` / `ERR_INVALID_ARG_TYPE`; `lib/server/compat.js` setter.

### 22. Host-derived `req.authority` keeps the port on node

**Scenario.** A request arrives with `host: localhost:1234` and no `:authority`,
and the compat handler reads `req.authority`.

**Node.** `'localhost:1234'` — the `host` value verbatim.

**h2lean.** `'localhost'` — the getter strips a trailing `:digits`.

**Why no fix.** `req.authority` is a public value applications use to reconstruct
the origin; changing it affects every compat request that arrives with a `Host`
header, while this corner is reached by a single upstream scenario. The value
is kept as it is and the difference is pinned rather than folded into a test
port. The line is gated by name in
`test/upstream/compat-serverrequest-host.test.js`.

**Source.** `internal/http2/util.js` `getAuthority`; `lib/server/compat.js`
`get authority`.

### 23. `req.setTimeout()` runs the callback but does not emit request `'timeout'`

**Scenario.** A compat request handler calls `req.setTimeout(1, cb)`, waits for
the callback and then calls `setTimeout(1, cb2)` after `'finish'`.

**Node.** The callback runs once, the compat request emits `'timeout'` once, and
the post-finish callback never runs.

**h2lean.** The callback runs once and the post-finish callback never runs, but
the request emits `'timeout'` zero times.

**Why no fix.** node's `setStreamTimeout` registers the callback as a stream
listener and the compat layer subscribes `stream.on('timeout', …)` to re-emit it
on the request. h2lean routes the compat `setTimeout` to the session's idle
timer, so the callback fires on the session channel that the compat dispatch
does not observe. A request-side re-emit would need a stream-level timeout
channel, while the callback the application registers already reaches it. The
difference is pinned, not changed by this port. The line is gated by name in
`test/upstream/compat-serverrequest-settimeout.test.js`.

**Source.** `internal/stream_base_commons.js` `setStreamTimeout`;
`internal/http2/compat.js` `onStreamTimeoutRequest`; `lib/server/compat.js`
socket-proxy `setTimeout` case.

### 24. Raw socket close with an open server stream: `rstCode` 8 vs 0

**Scenario.** An h2c server writes a body on a stream but never ends it; the
client destroys the underlying socket on `'response'`.

**Node.** The server stream's `rstCode` is `8` (`NGHTTP2_CANCEL`) in 18 of 20
rounds and `0` (`NO_ERROR`) in 2 — a race between two teardown paths in the
same turn.

**h2lean.** `0` (`NO_ERROR`) in every round.

**Why no fix.** node's `socketOnClose` sweeps every live and pending stream with
`NGHTTP2_CANCEL` before `closeSession`, which is where the `8` comes from; when
`closeSession` wins the same turn it destroys the open streams with `NO_ERROR`,
giving the `0`. h2lean's server `_onSocketClose` has no CANCEL sweep and calls
`destroy(NO_ERROR)` directly, so its streams always see `0`. Adding the sweep
changes the teardown of every socket close, including the graceful-close
predicates that AGENTS.md records as a standing decision; the difference is
pinned as one named line with both node outcomes accepted in
`test/upstream/client-socket-destroy.test.js`, and the rest of the transcript is
compared strictly.

**Source.** `internal/http2/core.js` `socketOnClose` / `closeSession`;
`lib/server/Http2ServerSession.js` `_onSocketClose` / `destroy`.

### 25. Compat request trailers: plain object and raw pairs on node

**Scenario.** A POST carries five case-variant trailer fields; the compat
handler reads `req.trailers`, `Object.getPrototypeOf(req.trailers)` and
`req.rawTrailers` at request `'end'`.

**Node.** `req.trailers` is a plain object (`Object.prototype`) with the merged
values; `req.rawTrailers` is a 10-element array of name/value pairs in wire
order. Both carry `Symbol(sensitiveHeaders)`. Upstream's own null-prototype
assertion does not hold on v26.12.1.

**h2lean.** `req.trailers` has a null prototype and the same merged values;
`req.rawTrailers` is empty.

**Why no fix.** node initialises `kTrailers = {}` and `kRawTrailers = []` on the
request and `onStreamTrailers` merges the map and spreads the raw pairs.
h2lean creates a null-prototype trailers map (the fast-map shape used throughout
the compat layer, OPTIMIZATION.md item 4) and its session emits only the merged
map to the stream, so the compat layer has no raw pairs to expose. Keeping the
shared map shape matters for the response path; the difference is pinned as two
named lines in `test/upstream/compat-serverrequest-trailers.test.js`.

**Source.** `internal/http2/compat.js` `onStreamTrailers` and the
`Http2ServerRequest` constructor; `lib/server/compat.js` request initialisation;
`lib/server/Http2ServerSession.js` inbound trailers dispatch.

### 26. HEAD responses: node defers compat finish/close to the stream end

**Scenario.** Two cases: a HEAD whose client cancels or whose connection is
lost before the response, and a HEAD answered headers-only with `end()` called
after the stream has closed.

**Node.** In the first case the response emits no `'finish'`, no `'close'` and
the `end()` callback never runs. In the second, `'finish'`/`'close'` see
`ended=true` and `writableEnded=true`.

**h2lean.** In the first case `res.end()` reports `ok` through its callback and
the response emits both `'finish'` and `'close'`. In the second, the same events
fire but both flags are still `false`.

**Why no fix.** node's `onStreamCloseResponse` returns early unless
`this.headRequest === state.headRequest`, and `state.headRequest` is only set
inside `end()`; `end()` then calls `onStreamCloseResponse` itself after the
stream ends. h2lean's `onResponseClose` emits both events unconditionally and
its compat dispatch reaches them before the application's deferred `end()`.
The event names, status and callback agree; guarding on `headRequest` would
change the close path shared with every other compat response, including the
cut-short shape where node *does* emit `'finish'`. The differences are pinned as
named lines in `test/upstream/compat-serverresponse-close-head.test.js`.

**Source.** `internal/http2/compat.js` `onStreamCloseResponse` / `end`;
`lib/server/compat.js` `onResponseClose` / compat dispatch.

### 27. Local destroy mid-body: `end` before `close` in h2lean

**Scenario.** A compat server handler has read part of an upload and then
destroys the backing stream (or the whole session).

**Node.** The request emits `'close'` while `readableEnded` is `false`, then
`'end'`.

**h2lean.** The owed EOF is replayed first, so the request emits `'end'` and
reports `readableEnded === true` at `'close'`.

**Why no fix.** h2lean's `onRequestClose` queues its `'close'` behind the EOF
tick, so the replayed EOF — the read-side ownership rule in AGENTS.md §5 —
reaches the application first. node emits `'close'` directly and the pushed EOF
only arrives afterwards. This is the local-destroy case of the teardown-order
difference recorded above (entry 8), pinned as a named line in
`test/upstream/compat-serverrequest-end-after-abort.test.js`; changing the
order would change the EOF replay shared with every request nobody read.

**Source.** `internal/http2/compat.js` `onStreamCloseRequest`;
`lib/server/compat.js` `onRequestClose`.

## Stream close and queued bodies

### 28. `close(CANCEL)` followed by `destroy()` submits a reset only from h2lean

**Scenario.** A client calls `stream.close(NGHTTP2_CANCEL)` and destroys the
stream from its `'aborted'` handler; both server stacks are observed.

**Node.** No `RST_STREAM` is submitted: the server stream snapshot stays at
`['stream']` with `rstCode null`; the later teardown sweep closes it with `0`.

**h2lean.** The client submits `RST_STREAM(CANCEL)`; either server sees
`['stream', 'aborted', 'close']` with `rstCode 8`.

**Why no fix.** node's `closeStream` emits `'aborted'` before
`finishCloseStream`, so the handler's `destroy()` removes `kHandle` before
`submitRstStream`'s guard and no frame reaches the wire; CANCEL is not surfaced
as a stream error on either stack. h2lean submits the reset on the close path.
Changing that path re-litigates the graceful-close decision (entry 4). The
four server/client pairs are pinned in
`test/upstream/close-aborted-destroy.test.js`.

**Source.** `internal/http2/core.js` `closeStream` / `finishCloseStream` /
`submitRstStream`; `lib/client/Http2ClientStream.js` close path.

### 29. `close(NO_ERROR)` with a queued body drains DATA in h2lean

**Scenario.** A `1 MB` upload is queued behind a `16384` window; the client
calls `close(0)` and `destroy()` before it drains.

**Node.** Server: `['stream', 'aborted', 'close']`, no error, and `rstCode 0`
in isolated runs; under full-suite load the same server reports `8` when
`socketOnClose`'s CANCEL sweep wins the turn against `closeSession`'s NO_ERROR
(the race recorded in entry 24). Client: `['close']`, `rstCode 0`, no error.

**h2lean.** The same server events but `rstCode 3` (`FLOW_CONTROL_ERROR`),
and the client session reports `ERR_HTTP2_SESSION_ERROR`.

**Why no fix.** h2lean defers the `NO_ERROR` reset to the writable's
`'finish'`, so the queued DATA is still written; the server then counts those
octets against the connection receive window and answers with
`GOAWAY(PROTOCOL_ERROR)`. node's JS also defers when ending an unfinished
writable, but the queued-byte drop happens inside nghttp2 and cannot be read
out of node's bundled JS (AGENTS.md §3): only the wire transcript establishes
it. The wire and both sides' facts are pinned in
`test/upstream/close-destroy-queued-body.test.js`; no implementation change
was made here.

**Source.** `internal/http2/core.js` `closeStream`;
`lib/client/Http2ClientStream.js` deferred reset;
`lib/server/Http2ServerSession.js` connection-window check.

## Minor, observed but not pinned

* For CONNECT without `:protocol`, node computes the request origin as
  `undefined://…`; h2lean uses the session scheme. The origin is used for RFC
  8336 421 handling, and no test reaches it with a CONNECT request.
* Node validates request headers before request options; h2lean validates the
  options first. Both reject the same calls, but the first error differs when a
  call breaks two rules at once.
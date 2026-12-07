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

### 2. HTTP/1 refusal on the h2 preamble: narrowed to the first GOAWAY

**Scenario.** An h2 client speaks to an HTTP/1 server that answers the preface
with `400`.

**Node** (measured off a live v26.14.0 client against a raw peer). One
`GOAWAY(last=0, code=1, "SETTINGS expected")`, then `ERR_HTTP2_ERROR / Error /
"Protocol error"` on the request and the session, the stream closing with
`rstCode=2`. Any fatal inbound frame gets the same single-goodbye shape: a
malformed padded DATA frame produces one `GOAWAY(0, 1, "DATA: stream not
opened")` instead. A graceful close or an application `goaway()` followed by
`destroy(err, 8)` still produces *two* GOAWAYs (0 then 8), and a plain
`destroy()` produces one.

**h2lean.** The public error messages were already aligned. The second GOAWAY
is now gone too: the HTTP/1 refusal produces one `GOAWAY(0, 6, "frame larger
than our advertised max frame size")`, and a fatal inbound frame one GOAWAY
with node's code but h2lean's own debug string. The graceful and plain
teardowns above are unchanged. `test/client/client-terminal-goaway.test.js`
pins the count on both arms and node's exact text, including the two-goodbye
controls that keep the fix scoped.

**Mechanism.** `_fatal` sets an internal `_goawayTerminal` flag beside
`_goawayCode`/`_goawayLastStreamID` before sending its terminal GOAWAY;
`destroy()` skips *only its own GOAWAY* when the flag is set. Nothing is added
to the public surface, to errors or to streams. `close()`, `goaway()`,
`destroy()` and an inbound GOAWAY never set the flag, so the goodbyes of
entries 4 and 6 and the tests they pin stay intact. The existing `_goawayCode`
could not discriminate: it records an inbound GOAWAY only, and is `null` on
both the fatal-inbound and the graceful-close paths.

**Why the rest stays.** The first GOAWAY's code and debug string are still
h2lean's own: matching node's `SETTINGS expected` means adding a client
first-frame-is-SETTINGS rule, a protocol-strictness change that needs its own
node comparison. With more than one open stream h2lean also still sends the
N-1 `RST_STREAM`s from `destroy()` beside its terminal GOAWAY, where node
measured none (three requests, HTTP/1 refusal and malformed DATA alike);
removing them changes the shared destroy stream-teardown shape, not just the
goodbye, so it needs its own decision and measurement.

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

### 4. Graceful close: resolved

The gap was liveness, not wire shape: with the last stream answered normally and
a peer that never answered our GOAWAY, h2lean sat closed-but-alive. Its predicate
(`_liveStreams === 0 && _outLen === 0 && _frozenLen === 0 && _stageLen === 0`)
was re-run at `close()` and on stream teardown, but the last answer's bytes were
still in flight at both points and nothing looked again when the write callback
landed. node's mechanism, read from its bundled JS: `close()` sets
`SESSION_FLAGS_CLOSED`, sends GOAWAY, calls `handle.setGracefulClose()` and then
`[kMaybeDestroy]()`; the predicate is `!closed || streams.size || pendingStreams.size
|| handle.hasPendingData()`, with `ongracefulclosecomplete` bound to
`[kMaybeDestroy]` for nghttp2's deferred re-check once pending data drains and a
`setImmediate` re-check in `Http2Stream`'s teardown. Its `finishSessionClose`
ends and `resume()`s the socket of a gracefully closing session, waits for the
peer and emits session `'close'` on socket `'close'`; it only destroys the socket
when `!session.closed`.

h2lean now asks for one deferred re-check when the predicate finds that only
bytes stand between a closed session and its completion, and consumes it in the
write path after the batch has been handed over — not on every write callback,
not through `setImmediate`. `destroy()` on a closed session ends and resumes the
socket rather than destroying it, which keeps session `'close'` behind both the
server's and the peer's answer. Measured with `tools/probe-stream-teardown.js`,
case `request-ended` with `session.close()` after the response: before, h2lean
reported `session=true/false`, `fin=false`, `writable=true`; after, both arms
report `session=true/true`, `fin=true`, `writable=false` within the probe's
250 ms window. `test/goaway.test.js` pins both arms; all twelve event-order
traces stay green (the two rejected shapes recorded here cost seventeen and
seven traces respectively). The remaining wire difference is that node
sends a second GOAWAY when its graceful close completes; that is not a liveness
gap. The unread-stream cases in the same probe stay as documented in entry 8.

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

The read-side teardown orders that this record used to tolerate now match node,
measured on a live v26.14.0 server in the same session:

* a clean `RST_STREAM(NO_ERROR)` before END_STREAM gives the server stream
  `'aborted'`, `'finish'`, `'end'`, `'close'`, with `destroyed` false until the
  last one (`test/upstream/reset-aborts-readable-not-drained.test.js`);
* a body piped into a file while the response has already ended gives
  `stream`, `response:200`, `req:end`, `file:end`, `req:close`, `stream:end`,
  `dest:finish` on both stacks (`test/upstream/pipe.test.js`).

One order was NOT moved by that work and stays as an allowance, not a new one:
in the compat handler that answers without reading a body, node reports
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

### 10. `req.pause()`/`req.read()` backpressure: resolved

**Fixed against node v26.14.0.** node's compat request subscribes to its own
'pause'/'resume' events and forwards them to `stream.pause()`/`stream.resume()`
(`internal/http2/compat.js:168,337-338`); the stream's `readStop()`/`readStart()`
is what stops credit for bytes the application has not taken. h2lean now does
the same in `lib/server/compat.js`: two module-level handlers subscribed once
in the request constructor, guarded by `_closed`/`destroyed`, call the
stream's `pause()`/`resume()`. Measured with a raw-socket client against both
live servers (`tools/probe-partial-credit.js`, pinned by
`test/compat-partial-credit.test.js`): `req.stream.isPaused()` is true in the
handler that just called `req.pause()` on both stacks and false again after
`req.resume()`; a paused request delivers no body events outside its explicit
`read()` calls, and stream credit is granted in chunks of at least a half-window.
Before the change the h2lean arm reported `isPaused() === false` at the pause
and kept pushing into the compat request's buffer until its high-water mark.
Credit granted before the pause still lets the peer finish the current window
(node sent 32768 more octets, h2lean 63488), so "no bytes arrive while paused"
is not node's behaviour and is not pinned.

**Remaining node values.** In that upload h2lean releases one connection
WINDOW_UPDATE of 63488 octets at the pause where node sends 32768, and node
grants three pairs after the first 1024-byte read where h2lean grants one.
Neither is per-`read()` accounting: both follow the session's read batching and
nghttp2's credit cadence (entry 21). The test pins only the shared floor -- a
half-window per grant -- rather than a count.

### 11. A caller that mutates its headers object after `respond()`: resolved

**Fixed against node v26.14.0.** node copies an object-form map into
`kSentHeaders` synchronously inside `respond()`: `prepareResponseHeaders()`
calls `prepareResponseHeadersObject()` and stores its null-prototype copy on the
stream (`internal/http2/core.js:2666-2671`, `2683-2712`), with `:status` resolved
to a number and the generated `date` already in it. A later write to the
caller's map is therefore invisible. An array takes the other branch: its raw
pairs are kept in `kRawHeaders` (`:2664-2665`) and folded into an object by the
getter on first read (`:2228-2256`), so a later write to the array *is*
visible.

h2lean now takes that snapshot inside `respond()` for the only form that can
change: an unfrozen object map. `Http2ServerStream.respond()` stores
`hdr.responseView()` in `_sentView` there instead of waiting for the getter. A
frozen map and an array keep the getter-time path: a frozen map cannot change,
and node folds arrays when the getter runs, so neither needs a copy, and the
response-block cache keeps keying on the frozen object's identity. Measured in
one session against live node and h2lean servers: `respond({ abc: 'one' })`
followed by `h.abc = 'TWO'; h.late = 'LATE'` gives `sentHeaders.abc === 'one'`
and `sentHeaders.late === undefined` on both stacks; an array mutated the same
way reports `'TWO'` / `'LATE'` on both; a frozen map resolves `:status` 404 and
reports `abc === 'one'` on both. All three views are null-prototype maps.
Pinned by `test/sent-headers-snapshot.test.js`.

**The option.** `createServer({ lazySentHeaders: true })` (also
`createSecureServer` and `performServerHandshake`) restores the old h2lean
behaviour: every form is folded into a view at the first getter read. The
default `false` is node parity. The eager copy is not free: paired h2load A/B
with 64 clients, 8 threads, ABBA rounds of 6 s and `--uniq` (so the response
map is unfrozen) measured 1.60-1.72 us/req CPU for the lazy arm against
1.87-1.97 us/req for the default arm, about +0.30 us/req (+18%), with GC
1.5-1.6% against 1.6-1.8%. The frozen path builds zero views per request:
an instrumented `hdr.responseView` counter over 5.05 M responses reported 0
calls, while the unfrozen arm built exactly one view per response.
`bench/matrix.sh` pairs show `plain-stream` (frozen) at 0.97-1.00 us/req for
the lazy arms and 1.03-1.04 us/req for the eager arms, against native
7.17-7.77 us/req — inside the native's own drift. `plain-compat`, whose map is
unfrozen, moves 4.39-4.60 us/req (lazy) to 4.98-5.00 us/req (eager), against
native 12.31-12.79 us/req across the same runs — the same cost as the
microbench.

**What stays different.** `sentHeaders` is a view object and never the
caller's object on either stack: `sent === headers` is false for every form.
node's object form is the copy made by `prepareResponseHeadersObject()`;
h2lean's frozen and array forms are built by `hdr.responseView()` at the
getter, and its eager form is the same builder run earlier. node's array
preparation also mutates the caller's array (`unshift(':status')` and
`push('date')`, `core.js:2732-2739`) while h2lean leaves it alone; that is a
difference in the caller's map, not in `sentHeaders`, and is not part of this
fix.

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

### 18. Options accepted but ignored: `headerHintTimeout`/`headerHintSize`

Not a divergence: node ignores these names too. A scan of every bundled JS
entry in node v26.14.0 (`process.binding('natives')`) found no `headerHint`
text, and `initializeOptions`/`validateSessionOptions` (internal/http2/core.js)
copy unknown fields into the private options bag without reading them. Measured
on a live node server sending eight `writeEarlyHints()` 103 blocks: the default
server and servers created with `{ headerHintTimeout: 1, headerHintSize: 1 }`,
with large values, and with wrong-typed or negative values all produced the
same eight `103`s and final `200`, with no creation-time refusal. h2lean also
accepts the names without acting on them, so there is no option-selected 1xx
flood guard on either stack to implement. `paddingStrategy` (0/1/2, with node's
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

After the parity fix the observable transcript of a peer disabling
`SETTINGS_ENABLE_CONNECT_PROTOCOL` matches node, including the deferred session
error and `rstCode` 2. The wire does not: h2lean sends HEADERS and DATA before
its GOAWAY and its debug string remains h2lean's own, while node sends no
HEADERS and one GOAWAY. The second GOAWAY this entry recorded (code 2 from
`destroy()`) is gone:
the refusal goes through `_fatal`, which entry 2's terminal-GOAWAY flag now
covers. Nothing else in the CONNECT path changed.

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
stream 5: ids [1, 3, 5], with no error and no GOAWAY (measured 4/4 rounds on
v26.12.1).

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

### 26. An ended response cutting off an unconsumed request body: resolved

**Scenario.** The server answers and ends the response while a large request body
is still arriving and no handler has read it yet. Pinned in
`test/upstream/large-file.test.js` (100,000,000-byte POST), `test/upstream/pipe.test.js`
(262,144 bytes piped) and the timeout pins in `test/unread-body-timeout.test.js`.

**Node, measured on a live v26.14.0 server in one session.** Delivers all
100,000,000 bytes to the server stream before `'end'`, writes all 262,144 piped
bytes with the stream's `'end'` after the response, and sends no RST_STREAM when
the peer eventually ends the request. On timeouts, the earlier note in this entry
was wrong: a body arriving slowly refreshes both timers and then produces ONE
server and ONE stream timeout when it goes quiet (measured 903 ms with a 300 ms
timeout on both); a reader that pauses past the deadline produces both at the
deadline (306 ms). Only a HEADERS-only request that never sends a body and is
auto-closed after the answer gives a server timeout alone (303 ms). A long
RESPONSE write paused by its reader still produces neither
(`test/upstream/timeout-large-write.test.js`).

**h2lean now matches every one of those facts.** The unread-request auto-close
re-checks the read state in its deferred turn, as node's `Http2Stream[kMaybeDestroy]`
does: a DATA frame in the same read batch as the answer makes the stream a reader,
so the read half stays open until the peer's END_STREAM or a reset. The stream's
`setTimeout()` is its own handle now (node's `setStreamTimeout` emits on the
stream, not on the session), with node's write-in-progress refresh on a body
parked on credit. Entry 10's credit guard and the `_heldCost()` ceiling are
unchanged; entry 4's graceful-close predicate still sees the live stream.

### 27. A reset or bodyless answer leaves a different half open: resolved

**All four shapes are fixed against node v26.14.0.** A3/A4 covered the two answer
shapes; A1/A2 below cover the two read-side shapes.

*Bodyless answers.* node's `respond()` calls `end()` for 204, 205 and 304
(`internal/http2/core.js`, `HTTP_STATUS_NO_CONTENT`/`RESET_CONTENT`/`NOT_MODIFIED`),
so the HEADERS carry END_STREAM and the stream ends without an application `end()`;
the same applies to a 304 started from a cancelled `statCheck`. Measured on a live
server with a raw-socket probe: HEADERS flags `0x5`, and server events
`['stream','finish','end','close']` with `destroyed === true` and `rstCode === 0`;
the client sees `['response','end','close']` with an empty body. h2lean now reads the
coerced `:status` from the prepared block before framing it and ends the local half
for those three statuses; the same probe reports the same flags and events. The pins
in `test/upstream/respond-no-data.test.js` and
`test/upstream/respond-file-304.test.js` now assert parity.

*Mid-body local close.* With a 1 MB body behind a 65535-octet window, `close(NO_ERROR)`
defers its RST_STREAM to `'finish'` and a following `destroy()` tears nghttp2's
handle down before that callback runs, so `submitRstStream()` submits nothing
(`closeStream`/`finishCloseStream`/`_destroy` in `internal/http2/core.js`).
Measured wire on both stacks: SETTINGS, ACK, HEADERS, then four DATA frames of
16384/16384/16384/16383 octets and no RST_STREAM; `close(8)` and a close before
`end()` still send RST_STREAM on both. h2lean now cancels the deferred reset when
`destroy()` wins that race. `test/upstream/server-close-destroy-queued-body.test.js`
asserts the node-measured wire.

*Peer reset before END_STREAM.* With a response started and no body parked on
credit, node surfaces a clean `RST_STREAM(NO_ERROR)` as `'aborted'`, `'finish'`,
`'end'`, `'close'` on the read side: `destroyed` is false at the first three and
`writableFinished` is true from `'finish'` on. A non-clean code or a body still
parked on credit keeps node's shorter `'aborted'`/`'close'` (or `'error'`)
teardown. h2lean now runs the clean case through both halves of its stream and
holds the public `destroyed` bit back until `'close'`. Measured on a live v26.14.0
server and pinned in `test/upstream/reset-aborts-readable-not-drained.test.js`
and the `'reset'` traces of `test/event-order.test.js`. This was entry 26's
read-half timing: the stream is released on the peer's END_STREAM or reset, not
when the answer is framed.

### 28. Load-dependent EPIPE on local teardown

**Scenario.** A session is destroyed from a stream handler under load; a client
socket is destroyed after close. Pinned in
`session-destroy-stream-handler.test.js` and `socket-proxy-destroy.test.js`.

**Node.** Under 40 rounds of 8-stream sessions it emits zero errors; after a
plain `session.destroy()` it reports no error and leaves `client.socket === undefined`.

**h2lean.** Under the same load it emits 2–10 client `EPIPE` errors, with the
count moving from round to round; a plain destroy can also report
`Error/EPIPE "write EPIPE"` where node reports nothing. The proxy half is fixed:
a saved proxy throws `ERR_HTTP2_SOCKET_UNBOUND` after close and `session.socket`
reads `undefined`, so `socket-proxy-destroy.test.js` agrees on every field.
The client side agrees on every other scenario.

**Fixed part of the former entry.** A numeric destroy code and a non-clean reset
code are both reported locally now, read off node's bundled source
(`internal/http2/core.js`: `destroy()` turns a non-zero numeric code into
`ERR_HTTP2_SESSION_ERROR` at 1631-1635, `emitClose()` emits error then close at
1181-1187, and stream `_destroy` synthesizes `ERR_HTTP2_STREAM_ERROR` for every
code but NO_ERROR and CANCEL at 2543-2547). A session destroyed with code 7 now
yields server `stream:error`, `stream:close`, `session:error`, `session:close`
with node's exact error snapshots and `rstCode` 7
(`propagate-session-destroy-code.test.js`); `stream.close(code)` yields one
`ERR_HTTP2_STREAM_ERROR` for each of PROTOCOL_ERROR, REFUSED_STREAM and
INTERNAL_ERROR and none for NO_ERROR or CANCEL (`server-rst-stream.test.js`);
a destroy with a pending write reports the same errors as node
(`session-destroy-pending-write.test.js`). Fatal-frame and inbound-refusal paths
keep their own specific errors instead of adding a synthesized one.

**Why the remainder stays open.** The EPIPE count depends on how many writes land
after a peer has torn its socket down, so no stable expectation can be asserted;
the test pins only the class of error, not how many there are. A scratch probe
also showed an `EBADF` session error when a close races a destroyed raw socket
(`socket-close.test.js`); it is a race and is not pinned.

### 29. Error classes, codes and messages

**Fixed against node v26.12.1.** Duplicate single-value fields and illegal
connection fields throw `TypeError` with node's codes and messages; an
out-of-range status throws `RangeError/ERR_HTTP2_STATUS_INVALID`;
`server.setTimeout()` with a missing callback throws
`TypeError/ERR_INVALID_ARG_TYPE`; a nested push reports node's
`Error/ERR_HTTP2_NESTED_PUSH` message; and `maxOutstandingSettings` bounds
pending SETTINGS on both halves. Session/stream/request `setTimeout` now
validates `msecs` with node's `getTimerDuration` rules and the callback with
`validateFunction`, in node's order (the raw delay is written to `.timeout`
before validation), and the client-side callback is registered as a
`once('timeout')` listener that actually fires. The large-write suppression in
`callTimeout()` is implemented on the server: a write parked on credit with
bytes sent since the last check refreshes the timer instead of firing it.
The fatal nghttp2 errors on both halves are now a JS `NghttpError` with node's
constructor name (`Error` as `name`), `code=ERR_HTTP2_ERROR`, measured `errno`
(-524 flow control, -903 bad magic, -505 other protocol fatals) and the shaped
`Error [ERR_HTTP2_ERROR]: ...` string; GOAWAY debug strings were corrected too.
Pins: `timeouts.test.js`, `timeout-large-write*.test.js`,
`util-nghttp2error.test.js`, `window-update-overflow.test.js`,
`server-http1-client.test.js`, `too-many-settings.test.js`.

**Remaining node value.** On a server-side pending-ACK storm the peer still
sees a socket `EPIPE` before its GOAWAY(INTERNAL_ERROR) is read, where node's
client reports session error 2.

**Why no fix (remaining item).** That peer-visible error is the shared teardown
race of entries 2 and 33; closing it means changing when the session drops its
pending frames, not the cap itself.

### 30. Header validation, connection fields and header views

**Fixed against node v26.12.1.** An outbound `connection` field is dropped with
node's `UnsupportedWarning` and the body is delivered; a bare `te: 'abc'` throws
`TypeError/ERR_HTTP2_INVALID_CONNECTION_HEADERS` and only `te: 'trailers'` is
accepted; `client.request()` accepts `:status`; `maxHeaderListPairs` and the
`maxHeaderSize` alias are enforced; the client sends request pseudos in the
caller's encounter order and an array-form `sentHeaders` keeps the caller's
string `:status`. Receive-side nghttp2 filtering is implemented on both halves:
control octets and DEL always drop a field, and leading/trailing SP or HTAB
drops it only while `strictFieldWhitespaceValidation` is on (only boolean
`false` relaxes). The CRLF-bearing `location` case therefore no longer reaches
the h2lean client, and the strict/relaxed transcripts agree on both stacks.
Pins: `server-set-header.test.js`, `util-headers-list.test.js`,
`too-many-headers.test.js`, `too-large-headers.test.js`, `response-splitting.test.js`,
`server-rfc-9113-client.test.js`, `server-rfc-9113-server.test.js`,
`raw-headers*.test.js`.

**Not established from a primary source.** The rules were read from node's
bundled JS option slot and byte-level live probes, not from nghttp2's C source
(it is not installed locally). Whitespace in field *names* and relaxed-mode
pseudo-header values were not measured, so no verdict is claimed there; the
`:protocol` hard-error check keeps both value edges regardless of the option.

### 31. Return values and option validation on the API surface

**Fixed against node v26.12.1.** `goaway()`, `ref()`/`unref()`, `destroy()` and
`additionalHeaders()` return `undefined` while live and throw
`ERR_HTTP2_INVALID_SESSION` after close where node does; `updateSettings()`
returns `undefined` and the server exposes no public `settings`; `goaway()`
validates all three arguments in node's order; a saved socket proxy throws
`ERR_HTTP2_SOCKET_UNBOUND` after close; `session.timeout` is a plain property.
The cleartext server now passes its options to `net.Server`, so
`allowHalfOpen: true` reaches the server and every accepted socket. Numeric
options are checked type-first: `unknownProtocolTimeout: new Date()` is
`TypeError/ERR_INVALID_ARG_TYPE`, not the old hand-rolled `RangeError`, and
`strictSingleValueFields: new Date()` reports node's `Received an instance of
Date` wording. Pins: `server-shutdown-*.test.js`, `update-settings.test.js`,
`session-unref.test.js`, `unbound-socket-proxy.test.js`,
`session-timeout-cleared-on-close*.test.js`, `server-startup.test.js`,
`createserver-options.test.js`.

**Remaining.** No value from the earlier list is still different: the
`server.timeout` property is now set to node's initial value and pinned by
`test/idle-timeout.test.js`.

### 32. Backpressure cadence and window state

**Scenario.** An unread peer, tiny window updates, a local window change and
unsolicited SETTINGS ACKs. Pinned in `stream-backpressure-unread-peer.test.js`,
`window-size.test.js`, `server-setLocalWindowSize.test.js`,
`settings-unsolicited-ack.test.js` and `backpressure.test.js`.

**Fixed.** `write()`'s verdict now includes node's `length < highWaterMark ||
length === 0` rule next to the credit stall, with a settable private
highWaterMark and the matching deferred `'drain'` (entry 20). `effectiveLocalWindowSize`
and the other window numbers already matched; the upstream comment's 33554432
is stale on the measured binary.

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
server close emits no `'goaway'`; a response started with `additionalHeaders()`
and then reset reaches the client as no informational event
(`server-rst-before-respond.test.js`); an oversized HEADERS frame produces a session
`ERR_HTTP2_ERROR / "Protocol error"` and `GOAWAY(last 0, code 6)` with the 20-byte
debug string `"too large frame size"`, and after a peer GOAWAY it produces no
session error or close, leaves the stream open and sends `GOAWAY(last 1, code 6)`
with the same debug bytes; a destroy with pending writes sends SETTINGS plus a
SETTINGS ACK and raises `ERR_HTTP2_SESSION_ERROR` for REFUSED_STREAM; a TCP abort
mid-file reports `ECONNRESET` on the stream.

**h2lean.** Opens those three streams; a graceful close emits two GOAWAYs (code
0, last 0); the cancelled `additionalHeaders()` answer reaches the client as a
`:status 123` `'headers'` event; the oversized frame produces
`ERR_HTTP2_SESSION_ERROR / "frame larger than our advertised max frame size"`
with 47-byte debug bytes (the last-stream id
and code agree), and after a peer GOAWAY it closes the session and the stream; a
destroy with pending writes sends only the initial SETTINGS and raises no error;
the aborted file send reports `:status 200` and closes without an error. Both
stacks write zero GOAWAYs in the pending-write shape — upstream's assertion of one
is stale on v26.12.1. The same-turn HEADERS discard is entry 6.

**Why no fix.** Recorded for a decision. The extra GOAWAY is the shared teardown
shape of entry 2; the other frames are the outbound-staging decision of entry 6.
Neither is a separate patch.

### 34. Object and state shapes visible through the public API

**Scenario.** `util.inspect` of a stream, the stream/session `state` snapshot,
the compat response's writable properties, the internal `'connect'` listener
count after `request()` and a pushed stream's `writableEnded`. Pinned in
`stream-client.test.js`, `session-stream-state.test.js`,
`res-writable-properties.test.js`, `request-remove-connect-listener.test.js` and
`server-push-stream-head.test.js`.

**Fixed by extending the shim (no Duplex base).** `util.inspect(stream)` names
the class `Http2Stream` and shows `state`, `readableState` and `writableState`;
the latter two are own data properties holding lightweight views (an
`Object.defineProperties` version cost 305 ns/stream and ~390 ns/req and was
replaced by plain assignment, OPTIMIZATION.md item 74). `request()` installs
one internal `once('connect')` listener per connecting batch, a HEAD push
reports `writableEnded === true` before `respond()`, and the compat response
exposes `writableObjectMode`, `writableLength` and the writable HWM knob
(entries 20/32). Note that `hasState` in `stream-client.test.js` matches the
nested session field: h2lean's own `state` is a prototype getter, so that part
of the assertion is weaker than node's own stream shape.

**Remaining node values.** The server `state` value is 2 and the dynamic-table
sizes are 57/65; h2lean reports 6 and 0/0 (all fields are numbers on both, so
only the values are pinned as different).

**Why no fix.** Those values are internal bookkeeping whose types, not values,
are the compatibility target. Hard-coding node's constants would be a fake
rather than behaviour.

### 35. Options accepted but not acted on

**Scenario.** The RFC 9113 whitespace option and the priority events. Pinned in
`server-rfc-9113-client.test.js`, `server-rfc-9113-server.test.js` and
`priority-event.test.js`.

**Node.** `strict`/`relaxed` changes which whitespace-bearing fields reach the
application (strict drops them on the client, relaxed exposes six on the
server). Neither the server nor the client emits priority events on the
measured binary.

**h2lean.** The whitespace option is now acted on by both halves with the
measured rules of entry 30. No priority events either.

**Why no fix (remaining item).** The absence of priority events was measured
only on v26.12.1; no named version gate exists for an older major that might
emit them, so a test would pin a value it cannot justify across the supported
range. Adding events node does not emit would invent behaviour, not close a gap.

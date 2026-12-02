# AGENTS.md — instructions for coding agents working on h2lean

Read this file before changing anything. Sections 2 and 3 are not style advice: they are
the rules that decide whether a change here is accepted or thrown away. Sections 6–10 state
where the working detail lives; this file is the general map, not the archive.

## 1. What this project is

h2lean is a **pure-JS HTTP/2 library** whose public surface is `node:http2`. The goal is a
drop-in replacement for application code: `require('node:http2')` becomes `require('h2lean')`,
and the same handler code keeps working on a stack with no nghttp2 C inside it.

* Compatibility target is **surface level** — names, argument shapes, event orders,
  wire-visible frame sequences, `rstCode`/`goawayCode` numbers. It is *not* byte-identical
  output and *not* identical internal state objects. A gap that is understood and written
  down is worth more than a gap closed by inventing something node does not do.
* **Scope**: the server (`createServer` h2c, `createSecureServer` h2s, the `stream` API and
  the compat (`req, res`) API) is the original and complete target; the client (`connect`)
  supports both transports too — h2c over `net` and h2s over `tls.connect` with the same
  ALPN rules as node (pinned by `test/client/client-tls.test.js`). `performServerHandshake`
  is implemented — a server session over a socket the caller already holds, with no server
  object (`test/server-handshake.test.js`). Server push is implemented on both sides:
  `stream.pushStream()` / `stream.pushAllowed` on the server, PUSH_PROMISE reception with
  session `'stream'` and pushed-stream `'push'` events on the client
  (`test/server-push.test.js`, `test/client/client-push.test.js`).
* **Zero runtime dependencies.** `package.json` has no `dependencies`; the library (`lib/`,
  `index.js`) must stay importable with nothing installed. Tests run on the built-in
  `node:test`. `devDependencies` are allowed, but only for out-of-band dev tooling the
  shipped library never requires — today `fast-xml-parser` (`tools/check-h2spec.js` reads
  h2spec's JUnit report), `uWebSockets.js` (a comparison arm in `bench/showcase/`) and
  `@passcod/faith` (a comparison arm in `bench/client/`), none used by the library. Do not
  add a dependency to the runtime path to solve something that is 30 lines of code.
  `lib/fast-timer.js` is a vendored byte-for-byte copy of undici's and must stay exactly
  as it is upstream.
* Measured against **node v26.12.1** (`engines: >=20`). Every "node does X" statement in
  this repository means that version unless the comment says otherwise.

## 2. Working rules

* Code, comments and identifiers stay English, because the whole code base is English.
  Analysis is welcome as a preamble to the change, never as a substitute for it.
* Confidentiality of the working environment. Nothing committed — code comments, commit
  messages, test fixtures, tool output checked in — may reveal *where* or *by whom* the work
  was done: no operating-system or hardware identifiers ("macOS", "Apple", a specific machine
  or username, an absolute home path), no copy of a user's prompt or chat instruction, and no
  development timestamps or relative-time narration ("today we found this is slow", "as of
  Nov 2026", "we initially measured on …"). State knowledge as fact — the version measured
  against, the RFC clause, the number and the case — not the calendar or the machine it came
  from. The one exception is `CHANGELOG.md`, whose Keep-a-Changelog release dating is part of
  its purpose; everything else carries no date and no host.
* Two claims are never accepted here without proof:
  1. **"it is faster"** — worthless unless measured in one session against the paired
     `node:http2` arm (§7). Report the number, the noise and the case, or report nothing.
  2. **"node behaves this way"** — worthless unless read out of node's own bundled source
     or measured off a live node server in the same session (§3). node's documentation has
     been wrong more than once (see the `PEER_DEFAULTS` comment in `lib/server/Http2ServerSession.js`:
     `doc/api/http2.md` quotes different numbers for `initialWindowSize` and
     `maxHeaderListSize` than the running binary reports).
* Keep the diff surgical: touch only what the request requires. Do not reformat, rename or
  "improve" adjacent code, and do not delete code you merely think is dead — say so in the
  reply instead. Exceptions must be paid for with a measurement.
* `npm test` and `npm run lint` belong to a change the way the commit does: run both after
  every significant edit and before the commit (§9). The tree lints clean, so a new error
  is part of the change that introduced it.
* If a task cannot be finished honestly (a guard no test can reach, a measurement inside
  noise), say that plainly in the report. An overclaimed result is worse than an
  unfinished one.

## 3. How to find out what node actually does

Do not guess, do not recall, do not read the docs. Use, in this order:

1. **Read node's own JS source.** The internal modules are in the binary:
   `node -e 'process.stdout.write(process.binding("natives")["internal/http2/core"])'`,
   or `--expose-internals` plus `require('node:internal/http2/core')`. Note that
   `require('node:module').builtinModules` does **not** list the internal entries.
2. **Measure a live server.** Start `node:http2` on a port, speak to it, print what
   arrives. That is what `tools/probe-wire.js` (frame by frame over a raw socket),
   `tools/probe-events.js` / `tools/probe-session-events.js` (event order per turn of the
   loop) exist for, and what `test/diff-harness.js` automates inside the suite.
3. **Remember that a JS-layer search proves nothing about the C layer.** The rapid-reset
   budget, the SETTINGS-entry cap, the CONTINUATION cap and pseudo-header validation are
   all inside bundled nghttp2, not in `internal/http2/core.js`. A `grep` over node's JS
   that finds no counter is a hint to read nghttp2 or to measure — not evidence node
   lacks the feature. A conclusion drawn from a JS-only grep is the mistake this rule
   exists to prevent.
4. **Cite from a primary source read in the same session.** An RFC clause or a CVE number
   in a comment must come from the nghttp2 file+function name or an authoritative CVE
   record (OSV/GHSA). If a clause cannot be verified, name the class of attack without a
   number rather than guessing one.

The reference implementation is nghttp2: when a codec or protocol rule is derived from the
RFC plus probing, state explicitly where and why it differs from upstream. Closer parity
is a legitimate reason to deviate, and then the deviation gets a measurement (the HPACK
encoder's insert-on-second-sighting rule in `lib/hpack.js` is the worked example).

## 4. Repository layout

```
index.js            public entry: createServer/createSecureServer/connect, settings
                    pack/unpack, constants re-exported from node:http2, notImplemented()
package.json        scripts: test (test:server, test:client), lint, spec, gen, bench:*
lib/
  server.js         front door for both transports; owns the listening socket, the session
                    set, and the decision whether the compat layer is instantiated.
                    Header comment = the connection-lifetime difference list.
  session.js        the HTTP/2 connection state machine (2700 lines): frame dispatch,
                    inbound validation, flow control, HPACK per connection, the outbound
                    staging buffer + queue, GOAWAY/close/destroy, idle timeout. Also the
                    constants the client session reuses. The core of the project.
  stream.js         Http2Stream equivalent: two halves, credit release on consumption,
                    close/destroy semantics, the _endPending deferred-EOF machinery.
  compat.js         the (req, res) layer over a stream. Header comment = the deliberate
                    difference list.
  headers.js        outbound header validation + the frozen-object block cache.
  hpack.js          HPACK decoder/encoder (RFC 7541), dynamic table, eviction caches, and
                    the encoder's insertion policy (header comment = where it differs from
                    nghttp2 and why).
  hpack-data.js     GENERATED by tools/gen-hpack-data.js — never hand-edit.
  frames.js         frame constants and in-place (offset,len) header read/write.
  pieces.js         helpers over an array of buffer views: the octets of a frame that
                    arrived in pieces, read without copying them together.
  fast-timer.js     vendored byte-for-byte (undici).
  client.js         connect() entry for the client.
  client-session.js ClientHttp2Session equivalent: the client-side state machine; reuses
                    session.js for the settings/credit constants.
  client-stream.js  ClientHttp2Stream equivalent (a Duplex).
test/               node:test files, one area each; diff-harness.js is the shared tool;
                    test/client/ holds the client suite
bench/              benchmarks; matrix.sh is the standard one; *.js arms for A/B;
                    bench/micro/ holds the microbenches cited by OPTIMIZATION.md
tools/              probes, the mutation harness, the table generator, the h2spec runner
out/                local scratch and generated artifacts — gitignored, not a reference
```

Read the header comment of the file you are about to change. It usually already contains
the answer to "why is it like this" and the measurement that would be needed to change it.

## 5. The architecture in the handful of facts you need before editing

* **A frame is never an object.** `frames.js` exposes `readHeader/writeHeader` operating on
  a caller-provided buffer and publishes results into module-level slots (`FH_LEN`,
  `FH_TYPE`, …). One allocation avoided per frame is the point.
* **One output staging buffer per connection, plus a reference queue.** Every frame
  produced while draining one socket read is serialised into the staging buffer and
  leaves corked in one batch; an owned body ≥ `BODY_MIN` travels by reference instead
  (OPTIMIZATION.md item 15). Flow-control credits coalesce over the same batch. The
  batch is bounded by `MAX_OUT_BATCH`.
* **The three caches, and what invalidates each.** (a) the response-block cache in
  `headers.js` is keyed by the *identity* of the caller's headers object and only holds
  bytes for `Object.isFrozen()` objects — sealed is not enough, a sealed object can still
  be reassigned — and it lives on the session because the HPACK dynamic table is
  per-connection; (b) the inbound shape cache in `session.js` (`MAX_SHAPES`) maps a header
  block hash to the key array used to build the object; (c) `VALID_NAMES` in `headers.js`.
  Any change to HPACK insertion, table size or the block cache must re-check all three.
* **Issued buffers stay valid.** A chunk handed to the application is either a view of the
  buffer node read off the socket or a buffer built for that frame alone; neither is ever
  recycled underneath the app. A frame that arrives in pieces is kept as the views it
  arrived in (`lib/pieces.js`) — the session holds no buffer per connection for it, and a
  frame that has to be decoded is put in a buffer of its own, never a reused one.
* **Read-side ownership.** When the local side ends a stream that nobody read, the owed
  EOF is replayed (`_endPending`) *before* `close` is emitted, and `close` requires both
  halves done. Checking only one half is how streams get leaked.
* **The compat layer is lazy:** `req`/`res` objects are instantiated only once something
  listens for `'request'`, because a `'stream'` handler must not pay for two objects per
  request. Its handlers are **called, not subscribed** — one dispatch function
  (`lib/server/Http2ServerStream.js`, `emit()`), no EventEmitter subscriptions on the stream except
  `'error'`, and the dispatch runs *before* the event reaches the emitter, which is the
  order the subscriptions had.
* **`_dispatch()` returns `this._open`**, which is what stops the read batch at the frame
  that destroyed the session. Several "unreachable guard" questions resolve at that line.

## 6. Testing

`npm test` runs the server suite and `test/client/`; the timeout in the script is
load-bearing, and the suite is differential by design — `test/diff-harness.js` runs the
same application script against `node:http2` and against h2lean and compares the
transcripts. Pin node's *measured* value, not h2lean's behaviour. The full rules — the
timeout, the test-count expectation, the known fragility classes (deadline vs terminal
frame, the `date` header, the nghttp2 destructor abort, the GOAWAY-echo race), and the
external gates (`npm run spec`, `test/interop-external.test.js`) — are in
`CONTRIBUTING.md` §1-2. Run `node tools/mutate-guards.js --check` after any edit that
moves a guarded line (CONTRIBUTING.md §3).

## 7. Performance work

Every optimisation is measured or it is not an optimisation. The unit of proof is the
paired matrix — `GC=1 sh bench/matrix.sh <label>`, every h2lean case against the *same*
case on `node:http2`, both arms re-measured in one session, ABBA interleaving with ≥3
rounds, `cpuPerReq` as the metric, drift judged per case, both arms verified to do the
same work (READBODY on uploads). Micro-effects are measured at the granularity where
they act (`bench/*.js` microbenches), with identical call shapes on both arms; attribution
goes by profiles and calibrated component probes, never by arithmetic or cross-language
profile diffs. Details and worked traps: `CONTRIBUTING.md` §3.

**All measured performance knowledge lives in `OPTIMIZATION.md` as numbered items** —
techniques that earned their place and things that were measured and rejected. Cite the
item number from code comments instead of repeating the narrative. Do not re-litigate a
rejected item without new evidence. The current measured position versus node is recorded
in `CHANGELOG.md` (paired ratios only; re-measure both arms before writing new ones).

## 8. Security

h2lean terminates **untrusted bytes from the internet**. Two bug classes: translation desync
(request smuggling, CVE-2020-8287) and per-frame DoS (rapid-reset CVE-2023-44487,
CVE-2020-11080, CVE-2024-28182). Every limit was read off nghttp2 or measured against live
`node:http2`, never invented.

See **`SECURITY.md`** for the complete limits table, input-validation rules, TLS behaviour,
operational deployment notes, known gaps, and reporting procedure. A change that moves a
limit must be reflected in both files.

## 9. Commits

Commit after each logically significant change (§6 says how to verify; §4 of
`CONTRIBUTING.md` covers lint mechanics, CHANGELOG conventions, version bumps, and
multi-version verification). Message: `type: imperative summary` (
`feat:` / `fix:` / `perf:` / `test:` / `docs:` / `refactor:` / `chore:`), subject ≤ 72 chars;
body explains why and includes the measurement or source that justified the change.

## 10. Open problems and known divergences (do not "fix" blind; they need a decision)

One line each; the measurements, the tried fixes and the standing instruction live in
`CONTRIBUTING.md` §5. None of these is a to-do list.

* **Graceful close: who is allowed to finish it.** The predicates differ (h2lean counts
  owed write callbacks; node drains nghttp2 first) and three fixes were tried and measured
  red. A decision, not an oversight — pinned by `test/goaway.test.js`.
* **An `end()` with no body on a stream that never responded.** node puts nothing on the
  wire; h2lean answers `200` with an empty `DATA/ES`. KNOWN DIVERGENCE in
  `test/response-start.test.js`.
* **An answer queued in the same read batch as a refusal** goes out here and is discarded
  by node; the codes agree, only whether a HEADERS reaches the peer differs. KNOWN
  DIVERGENCE in `test/inbound-limits.test.js`; it explains the two h2lean-only
  `npm run spec` arms (http2/8.1.2.6). The **destroy** side is the same decision: a
  response started and destroyed in the same turn of the loop reaches the peer here,
  where node's queued HEADERS are discarded and only `RST_STREAM` goes out — the trigger
  is the turn, not an empty `write()`. The discard is node 26's norm and the older majors
  send the queued response, but either verdict has been seen under load (node 22
  discarded the `write("")` shape in CI, node 26 answered a refusal-batch shape once), so
  the test pins the rule — the reset of a started response with `headersSent` true — plus
  h2lean's exact wire, not node's transcript. KNOWN DIVERGENCE in
  `test/response-start.test.js`, measured by `tools/probe-zero-write.js`.
* **The h2spec arms both stacks fail are not ours to fix — do not bend the code to the
  tool.** They check RFC 7540 wording RFC 9113 changed or dropped. Encoded in the
  `DOCUMENTED` map in `tools/check-h2spec.js`; add a §5 write-up before adding a key.
* **h2spec's `http2/5.1` half-closed(remote) arms are a segmentation race** on both
  stacks, not a verdict; one read vs two decides it.
* **Which of two broken rules a header frame reports** (over-sized undecodable
  CONTINUATION: `COMPRESSION_ERROR` on node vs `FRAME_SIZE_ERROR` here). KNOWN
  DIVERGENCE beside the parity case in `test/inbound-limits.test.js`.
* **Teardown event order** for a request nobody read: all events fire, the order within
  the teardown turn differs; tolerated by exactly two allowances in
  `test/event-order.test.js`.
* **Which guard refuses a second `sendTrailers()` in the turn of the first**:
  `ERR_HTTP2_TRAILERS_ALREADY_SENT` on node, `ERR_HTTP2_INVALID_STREAM` here, because node
  defers the trailer submit to a `setImmediate` and h2lean frames it in the call. The call
  is refused by both, and after `'close'` both report the same code. KNOWN DIVERGENCE in
  `test/upstream/trailers.test.js`.
* `req.pause()`/`req.read()` do not slow the peer down: stream credit is released as the
  buffered body is consumed and connection credit in half-window steps, not per `read()`.
  Documented in `lib/server/compat.js`; closing it would need partial credit accounting.
* **A refused server push** ends with node throwing `ERR_HTTP2_INVALID_STREAM` on
  `respond()` and reporting the push request in `sentHeaders`, while h2lean accepts the
  call and reports the response. The wire and the HPACK table agree; node's own verdict
  races with the reset, so this is documented in `CONTRIBUTING.md` §5, not pinned.

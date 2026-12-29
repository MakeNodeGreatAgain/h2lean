# CONTRIBUTING.md — contributor guide for h2lean

The rules that decide whether a change is accepted live in `AGENTS.md`; read that file
first. This one carries the working detail behind its §6-§10: how to run and write tests,
how measurement works here, the lint mechanics and the commit/CHANGELOG conventions.
The full write-up of every known divergence lives in `DIVERGENCES.md`; `OPTIMIZATION.md`
carries the numbered performance knowledge; `SECURITY.md` is the outward-facing threat model.

## 1. Running and extending the test suite

* `npm test` = server suite + client suite
  (`node --test --test-timeout=120000 test/*.test.js test/upstream/*.test.js &&
  node --test --test-timeout=120000
  test/client/*.test.js`). Both suites are passed as unquoted globs, not as a
  directory: node 22's runner fails a directory argument with MODULE_NOT_FOUND while
  node 20's does not expand runner-side globs, so the shell has to do it.
  **The timeout is load-bearing**: without it, a test waiting for a response that a newly
  added correct refusal never sends hangs the whole suite silently instead of failing.
  Keep it when invoking `node --test` by hand (the local convention is
  `--test-timeout=20000` for a faster signal). It is 120 s, not 60: on node 20/22 the
  broken http2 `server.close()` (nodejs/node#57611, never backported) costs the deadline
  path ~1 s per GOAWAY shape in the differential files, and `test/inbound-limits.test.js`
  alone runs ~73 s there. The guard property is unchanged -- a hung test still fails, a
  minute later.
* Expect the test count to grow; a change that reduces it needs a reason in the commit
  message.
* **The suite is pinned to v26.15.0 but runs green on the engines floor (20) and up.** A
  handful of verdicts changed between node 20 and 26; `test/node-version.js` exports
  `NODE_MAJOR` and a named gate per measured boundary (seven at >=24, the server stream
  `writableHighWaterMark` at >=22, the same-turn respond+destroy HEADERS discard at >=26).
  Where h2lean deliberately follows 26 and an older node differs, the gate either skips the
  case (with the boundary as the skip reason) or gates only the node-side expectation while
  h2lean's own stays fixed — never bend h2lean to an old verdict (AGENTS.md §1). Each
  boundary was read off the 20.19.5 / 22.21.1 / 24.22.3 / 26.12.1 binaries' bundled
  `internal/http2` source or a live probe, not recalled; adding a gate means measuring the
  boundary on every affected major first (§3).
* The suite is differential by design. Most files run the *same* application script
  against `node:http2` and against h2lean via `test/diff-harness.js` (`probe()`,
  `listen()`, `connect()`, `request()`) and compare what both sides recorded. When adding
  a test, prefer asserting node's measured value over asserting h2lean's own behaviour —
  a pinned string like `'stream,goaway:0/0,goaway:0/0'` with a comment saying it was read
  off node is the standard.
* node's own suite is a scenario source. The `test/parallel/test-http2-*.js` files in the
  node repository exercise the exact corners a drop-in replacement has to match; read them
  at a pinned revision (`https://raw.githubusercontent.com/nodejs/node/<sha>/test/parallel/…`).
  `test-http2-perform-server-handshake.js` — a `stream.duplexPair()` round trip and the
  double-bind refusal — is the worked example behind `test/server-handshake.test.js`. Mine
  them for *scenarios*, not for assertions to copy: they `require('../common')` and node
  internals, and some pin behaviour that has since changed. Re-express each scenario as a
  differential case and verify the expected value against the running v26.15.0 binary first
  (AGENTS.md §3) — a node test is a hint about what to measure, never the measurement itself.
* Ports of node's own tests live in `test/upstream/`, one file per upstream
  `test-http2-*.js` (`test/upstream/<slug>.test.js`). The header comment of each file names
  the upstream source it ports, so a reader can diff the scenario against the original.
  Everything else in `test/` is written for h2lean's own behaviour and does not belong
  there. `npm test` runs the folder as part of the server suite.
* **Every divergence found while porting must be written down in `DIVERGENCES.md`** with
  the scenario, the measured node and h2lean behaviour, and the reason it is not
  implemented — including the standing decision or the measurement that would justify
  changing it. A `KNOWN DIVERGENCE` label in a test is the pin for the transcript, not
  the explanation: it is not a substitute for the entry. Conversely, when a gap is
  fixed, remove its entry in the same change. An entry carries no date or host
  (AGENTS.md §2).
* A late `'error'` event on a stream after the test body finished fails the file silently.
  Stress tests must destroy their clients and clear their timers.

## 2. Known fragility classes — read before believing a regression

* **Deadline vs terminal frame.** A raw-socket transcript reader must resolve **on its
  terminal frame**, not only on a deadline. `test/inbound-limits.test.js` resolved on the
  deadline alone and flaked: reading a 1.5 MB literal can take longer than any comfortable
  deadline, so the `GOAWAY(COMPRESSION_ERROR)` the server had already sent was reported as
  `nothing` — a slow read mistaken for silence. A `GOAWAY` ends the connection, so nothing
  can follow it: resolving on arrival makes the fatal cases independent of payload size.
* **Batching-dependent verdicts.** A raw client that resolves its transcript on a
  deadline must not assert on a verdict that lives or dies with the peer's write
  batching. The message-framing rules of AGENTS.md §8/B2 are only visible to nghttp2 once
  the application has read, and an answer queued in the same read batch as a refusal was
  once such a race: node discarded it most of the time, but under full-suite load it
  answered once. Both stacks now discard it at refuse/destroy time
  (`test/inbound-limits.test.js`, `test/response-start.test.js`), so those pins assert
  the refusal verdict; the per-major wires stay only as norms in the failure message.
  Assert the verdict frame (the rule), not the whole transcript, and write the measured
  frequency next to any relaxed assertion that remains.
* **Timing tests use sub-second values** (`< 1000 ms`) unless they deliberately test the
  shared FastTimer path: delays ≥ 1000 ms ride a 499 ms clock with ±500 ms accuracy, so a
  strict assertion against wall clock will flake.
* **Generated wall-clock values.** Never compare the `date` header between two servers in
  one probe — the samples straddle a second boundary. Compare presence and format on one
  side and keep it out of the deep-equal.
* **A file-level failure with no assertion output** is a different bug class from a failed
  assertion: a leaked ref'd interval/handle keeps the child alive, an un-awaited
  `server.close()` or a `listen()` that never binds makes the file stop reporting
  entirely. Fix the harness (`t.after()`, `server.once('error', reject)`, a bounded
  teardown) before believing a regression. Racing `server.close()` is not enough on its
  own: the callback settling does not release the listening handle, and the file still
  cannot exit. `diff-harness.js`'s `closeServer()` therefore escalates on its deadline —
  destroy the live sessions, ask the server to close again, then `unref()` it — so a
  broken liveness guard produces failures instead of silence.
* **node's own C++ can abort a differential file**: `Assertion failed:
  (current_nghttp2_memory_) == (0)` in `node::http2::Http2Session::~Http2Session()`
  (`../src/node_http2.cc`), reached from a scavenge that collects a native session whose
  nghttp2 object still holds memory. It kills the file process, so the symptom is a
  **test count below the known total** with one `✖ test/<file>.test.js` and no failing
  test inside it. It is GC-timing dependent and may not reproduce — re-run before
  investigating — and it is not h2lean's bug: the native arm is the one being collected.
  Do not chase it as a regression; check `ℹ tests` against the expected number.
* **A peer's answer to our GOAWAY is a race on both stacks**, not a property of either:
  node's session is destroyed when its graceful close completes (`internal/http2/core.js`:
  `handle.ongracefulclosecomplete` → `kMaybeDestroy`), h2lean's when the GOAWAY is written
  (`lib/server/Http2ServerSession.js`: `close()` → `_maybeFinishClose()`), and the answer is read only if it
  lands in the window between. Measured with `tools/probe-goaway-echo.js`: node's outcome
  moves with the load — 40 of 40 rounds on an idle machine, 26 of 40 and 29 of 30 in two
  loaded runs — while h2lean reported the echo in every round of every run. So
  `test/event-order.test.js` drops that event outside its `'goaway'` scenario — the one
  where the event is the subject. Do not "restore" the strict comparison: the failure it
  produces is the clock's, not a divergence.
* Two checks depend on binaries this repository does not control, and both **skip**
  rather than fail when the tool is missing — which means a green `npm test` says nothing
  about them:
  * `test/interop-external.test.js` drives `nghttp` and `curl` — clients on their own
    nghttp2 build, written without knowledge of h2lean — against an h2lean server. The
    differential suite cannot answer this question: every test in it compares h2lean with
    node, so anything the two agree on is accepted no matter how many other
    implementations reject it.
  * `npm run spec` (`tools/check-h2spec.js`) runs h2spec, the RFC 7540/7541 conformance
    set, against node and h2lean on the same application script and prints the three-way
    split. It exists because the tool is not node: a check only h2lean fails is a bug
    here, while a check both fail is node's own deviation (or RFC 7540 wording RFC 9113
    changed), and parity says leave that alone. Run it after any change to the inbound or
    outbound frame path, on a machine that has the tool. **The middle bucket is not a
    to-do list**: every arm that sits in it is written up in `DIVERGENCES.md` with the RFC
    clause that settles it, and the standing instruction there is to leave the code alone —
    h2spec 2.6.0 checks RFC 7540's wording on three of them and a rule RFC 9113 dropped on
    the fourth, so bending the code to the tool would break the RFC and diverge from node at
    the same time. The four `http2/5.1 closed:` DATA/HEADERS arms and `http2/5.3.1`
    PRIORITY-self-dependency are `DIVERGENCES.md`'s documented divergences and are
    carved out of the bug count by the `DOCUMENTED` map in the tool: they print
    under their own "documented
    divergence" heading (still visible, never hidden) and cannot turn `npm run spec` red
    on their own.
  * The JUnit report h2spec writes (`-j`) marks a failed **protocol** check as an
    `<error>` child, not a `<failure>` one; only the `generic/` and `hpack/` sections
    reach the code path that emits `<failure>`. Counting the latter alone reads a red run
    as clean: measured on 2.6.0, the console said 22 of 146 for h2lean and the
    `<failure>`-only parse said 0 of 146. `failures()` reads the report with
    `fast-xml-parser` (the tool's one devDependency), counts both tags, keys each check by
    its `package=` + `classname=` (the testsuite owns `name=`), and cross-checks the total
    against h2spec's own `N tests, ... , M failed` line, so a report shape change
    surfaces as a `DISAGREEMENT` rather than as a pass.
* A check that drives an **external client against a server running in the same process**
  must spawn the client asynchronously. A blocking `spawnSync` freezes the event loop the
  server needs to answer, the client then times out, and the failure looks exactly like a
  protocol bug — the tool that hangs at 0% CPU is starving its own target, not being
  ignored by it. It is easy to write by accident; both external gates here use an async
  spawn with a kill timer.

## 3. Performance work

The convention in one paragraph: the paired matrix is the unit of proof; every claim in
`OPTIMIZATION.md` is itemised with its benchmark. The mechanics:

* **Both end-to-end matrices are run before and after any change that could plausibly
  move performance** — `npm run bench:showcase` for the server, `npm run bench:client`
  for the client. "Before" is the tree the change starts from, measured in the same
  session as "after"; a number stored in a file is not a before. The obligation does not
  depend on the change being *meant* as an optimisation: a hot-path refactor, a new
  cache, a moved allocation, a re-ordered emit or a validation change all qualify, and a
  correctness fix qualifies too — that is where the regression hides. Report both arms of
  every pair per case with their spread, and write "inside noise" down the same way as a
  win. The granularity rule below decides what *proves* an effect (a per-line change is
  proven per line); these two matrices are what *gates* the change, because they are the
  only measurement that looks at the paths a microbench does not model — the client for a
  server-side edit, the stream arm for a compat one, the large-body cases for a small-body
  change. A change that makes one arm faster and the other slower is not an optimisation;
  it is a trade that has to be written up with both numbers before it is committed.
* `GC=1 sh bench/matrix.sh <label>` writes `/tmp/mx-<label>/<case>.txt`. Every h2lean case
  is paired with the *same* case on `node:http2`. The native arm is the drift sensor:
  identical untouched native code moves 8–13% between runs, and per case it can move far
  more (the native 256 KB download arm has swung +32% while the small-GET pairs stayed
  flat). Therefore: never compare a new number against a stored baseline — re-measure
  both arms in one session; judge drift **per case**; if intra-arm spread exceeds the
  between-arm difference, report "inside noise", not a win; `cpuPerReq` is the metric
  (measured inside the server process), raw req/s depends on whatever else is running.
* **Verify both arms do the same work.** For uploads the handler must consume the body on
  both sides (`bench/h2load.js` sets `READBODY=1` whenever `--body>0`); otherwise node
  answers and resets the unread half (~38% of its CPU) and the numbers invert.
* **Swap arms by interleaving within one session** — ABBA, ≥3 rounds, using saved copies
  of the changed file. Alternating ABAB is not enough: the first arm of each pair
  systematically wins. Whole-server A/B also runs as `PRELOAD=bench/<arm>.js node
  bench/h2load.js …` with arms like `bench/no-table.js`, `bench/no-validate.js`,
  `bench/no-date.js` patching a prototype. Bench flags are **argv options**
  (`--server=native`), not environment variables — passing them as env silently runs the
  same arm twice.
* **Measure at the granularity where the effect acts.** A 100 ns header effect does not
  survive `cpuPerReq`; use the microbenches (`bench/validate-cost.js`,
  `bench/hpack-churn.js`, `bench/rst-cost.js`, `bench/toobject-cost.js`,
  `bench/header-validate.js`, `bench/timers.js`, and the cited archive in
  `bench/micro/`). Both arms of a microbench must have an identical *call shape* — a
  method reached with `.call(receiver, …)` versus a standalone helper reading a captured
  object gets different inlining, and that alone can produce a negative result.
* **Sub-nanosecond dispatch differences need a control arm.** `bench/micro/flat-vs-extends.js`
  generates the flat variant from the current `extends` tree at run time, compares the
  two in fresh child processes in ABBA order, brackets every measurement with a control
  call taken before and after it, and reduces per-block ratios with a median/MAD
  rejection. Its "own" arm is installed directly on the instance by the harness, so it
  sits at the same depth in both trees and must read 1.00 in both: if it moves, the host
  is noisy and the run must be repeated on a quieter machine. To run the same harness
  elsewhere, pass two prepared roots:
  `node bench/micro/flat-vs-extends.js /path/to/extends /path/to/flat`.
* **Attribute with profiles, not arithmetic.** `GC=1` perf_hooks counters and
  `--cpu-prof` (`bench/prof-h2.js` runs server and client in separate processes so a
  profile contains only server work; `bench/summarize-profile.js` and
  `tools/cpuprofile-report.js` read them). `busy > 100%` is the signature of parallel V8
  GC threads from allocation churn. Never diff profiles **across** a JS and a C++
  implementation of the same protocol — the C++ core is invisible to the sampler. Profiles
  captured before a structural fix are invalid for anything afterwards.
* **Before benchmarking, check for competing work.** `pgrep -fl "node tools/"` for stray
  probe processes still running; anything else on the host moves absolute req/s by more
  than most effects here, which is why only the paired ratio is a result.
* **Guard removal is tested by mutation, not by review.**
  `node tools/mutate-guards.js` rewrites each of the 86 anchors in place, runs the whole
  suite, and restores the file; `--check` verifies that every anchor still matches its
  source and is unique, **exits 1 when one does not**, and refuses a sweep over a tree
  that does not fit the list. An anchor the suite does not catch means the guard has no
  test — or that the guard is unreachable dead code, in which case delete the guard and
  pin the invariant upstream instead of writing a vacuous one. Eight anchors are reported
  MISSED today. Three have their reason written next to them: all three are live guards
  whose shape the peer or the scheduler refuses to pin (`DIVERGENCES.md`'s FIN-vs-`destroy()`
  race, an event that always re-runs a check, a rule node itself reports two ways). The other five
  do not — the `_dispatch()` return that stops the read batch at the frame that destroyed
  the session, and the four `Buffer.from()` copies that keep a PING payload, a pong and
  two GOAWAY debug payloads valid after the frame that carried them is gone — and they are
  a test gap, not a scheduling problem: re-measured one by one at `HEAD`, on the source
  the anchors were recorded against, they are MISSED there too. The refused-history push
  this set used to carry as a fourth MISSED is caught now: it stopped being redundant the
  moment 5.1.1 was added, because a `HEADERS` on a never-seen lower id became a connection
  error and only the `_refused` record tells a refused stream's in-flight `DATA` apart
  from it. Useful switches: `FILES=test/x.test.js` narrows the run to one file (5 s
  instead of 25 s, and the way to bisect an anchor that hangs the suite), and an index
  list (`node tools/mutate-guards.js 4 20`) re-runs only the anchors you changed. A run
  whose summary line never arrives is HUNG **unless** it had already printed failures:
  `--test-force-exit` is passed to the child because a liveness mutation can leave most
  test files unable to exit — measured on anchor 20, `server.close()` that never gives its
  port back reached the cap with 24 failures in the output and not one of them reported.
  Terminate a run with **SIGTERM/SIGINT, never `kill -9`**: the restore lives in a signal
  handler and `finally`, and residue left in `lib/` reads as a phantom regression.
  Signals are serviced only once the current `spawnSync` returns, so a run looks
  unresponsive for up to the suite's 240 s; the single-instance lock in
  `tools/.mutate-guards.lock` exists because a second run's "restore" writes the first
  one's mutation back as the original. After ANY forced stop: `git status --short lib`,
  then `node tools/mutate-guards.js --check`.

## 4. Lint, commits and CHANGELOG

* `npm run lint` runs after every significant code change, on the same schedule as a
  commit — it is not a release-time check. ESLint 10 with the flat config at
  `eslint.config.js` (`@eslint/js` recommended plus the error-prevention and formatting
  rules this protocol code needs), over `lib/`, `test/`, `bench/`, `tools/` and `index.js`
  — the whole repository, not just the shipped library, because a probe that lies is as
  expensive as a bug in `lib/`. The tree is clean as of this writing; keep it that way,
  and settle a new error rather than re-explaining it. The binary is dev tooling and not
  a runtime dependency — this repository runs the global `eslint` (or `npx eslint@10`);
  `@eslint/js` in `devDependencies` is what `eslint.config.js` itself requires.
  * `--fix` may not reach what the config ignores: `lib/fast-timer.js` is vendored
    byte-for-byte, so its upstream formatting is part of the vendoring, and `out/` and
    `profs*/` are generated scratch.
  * `--fix` over `lib/` also rewrites the compact one-line guards
    (`if (bad) { this._fatal(C, '…'); return; }`) that `tools/mutate-guards.js` quotes
    verbatim, so the sweep is followed by `node tools/mutate-guards.js --check` (it exits
    1 on a mismatch) and by re-recording every anchor that no longer matches its source —
    the harness refuses to mutate a tree that does not fit the list. Measured on the first
    such sweep here: 29 of the 86 anchors went BAD with the suite still green, which is
    the silent part of the cost of `curly: 'all'`. Re-record by turning the *condition*
    off and leaving the guard's body in place, exactly the shape the list already uses;
    the whole line plus its block is quoted so the anchor stays unique.
  * A rule is disabled only in the narrowest scope that is true, with the reason written
    in the config next to it: `no-shadow` is off for test files (a differential test pairs
    a server handler's `(req, res)` with the client's response of the same name, and both
    names are the API's), `no-new-func` is off for `bench/` (the code-generated builder is
    the arm under measurement, AGENTS.md §7), `no-console` is off where the script's
    output *is* the result. `lib/` keeps all of them on.
  * An override block's `files` list is part of the rule: a `**/*.js` entry turns a "for
    test files" block into a global one, and every rule the block turns off is off
    everywhere.
  * An unused parameter that carries a signature keeps its position under `_`
    (`(code, _last)`); dropping it would delete the shape the reader is checking against.
  * Never answer a finding by weakening what `lib/` guards, by reordering a hot path, or
    by turning a rule off repository-wide.
* Measurement narratives live in `OPTIMIZATION.md` (numbered items), not in `lib/`. An
  in-code comment says what the code does and cites the item (`OPTIMIZATION.md item 13`);
  it does not repeat the numbers, the probe paths or the rejected alternatives — that
  knowledge is written down once, centrally, and a second copy in `lib/` goes stale the
  moment the item is re-measured. What stays in `lib/`: the mechanism a reader needs next
  to the code, RFC/§ anchors, and the file-header difference lists (`AGENTS.md` §2, §4).
* An `OPTIMIZATION.md` item states the *general technique* and why it wins — not a log of
  what was changed where. A title like "precompute in the constructor what the constructor
  alone determines" or "a loop whose bound is provably ≤ 1 is an `if`" teaches a reader to
  recognise the technique at a new site; "_defaultOrigin was added to the client" does not.
  The concrete change, its file and its version belong to the CHANGELOG entry; the item
  cites one worked instance for the numbers and the bench path, and names the boundary
  conditions (what must be true elsewhere for the technique to be sound).
* A probe or microbench a committed file cites must itself be committed: microbenches
  under `bench/micro/`, wire and session probes under `tools/` — both directories are
  linted and on GitHub. `out/` is gitignored scratch, so an `out/` path in
  `OPTIMIZATION.md`, `SECURITY.md`, a test comment or a `lib/` comment dangles for every
  reader who is not the author; new measurements land in the committed directories, and
  the citations that predate this rule move when the file that carries them is next
  touched.
* The repository is on GitHub (`origin`, branch `main`). One commit per completed change,
  made as soon as the change is verified (see `AGENTS.md` §9 for what "verified" means);
  do not batch unrelated work. Message: `type: imperative summary` (`feat:`, `fix:`,
  `perf:`, `test:`, `docs:`, `chore:`, `bench:`), subject ≤ 72 chars. The body explains
  **why**, not what — the diff shows what. Include the measurement that justified a
  performance claim and the node source or probe that justified a parity claim.
  * A performance measurement lives in its `OPTIMIZATION.md` item, not in the
    message: write the item in the same commit and cite it — the body carries no
    measurement numbers of its own.
  * Do not restate the diff in the body: touched files, section names, version numbers,
    badges, lock fields and release/version-bump bookkeeping are visible in the diff and
    have no place in the message. Do not repeat what a cited document already says — a
    citation to `OPTIMIZATION.md item 99`, `DIVERGENCES.md 54` or `CHANGELOG.md` replaces
    the paragraph retelling it. Internal process notes ("the probe is committed", "no CI
    change needed", "no behavior change") are not part of the justification either. Keep
    the reason, the number that supports it and one verification line.
* **Verified before a commit means the suite green on 22, 24 and 26, not only on the
  development major.** A single-version run cannot see the class of regression that lives
  in the gaps between majors — the broken http2 `server.close()` on 20/22 (#57611), the
  synchronous-throw request on those lines versus the deferred error on 24+
  (`test/node-version.js`), a client session that only self-closes on 24+ and keeps its
  socket open below. The CI matrix runs exactly the pinned binaries, 22.24.0 / 24.24.0 /
  26.15.0 — `setup-node` must not be handed a bare major: it resolves to the patch cached
  in the runner image, and an older patch can carry bundled verdicts the pins do not hold
  on (measured: 22.23.5 / 24.22.3 / 26.13.1 never submit the deferred RST_STREAM, and
  24.22.3 answers COMPRESSION_ERROR where the gate expects FRAME_SIZE_ERROR). A suite
  re-pin bumps the workflow matrix in the same commit. A change that is green there and
  red here wastes the round trip, and a hang costs the CI suite two minutes per affected
  file.
* `CHANGELOG.md` is the user-facing history, reverse chronological, Keep-a-Changelog
  style:
  * entries are drafted under `## [Unreleased]`, and **the commit that adds one also cuts
    it into a release**: rename the heading to `## [X.Y.Z] - <date>` and bump
    `package.json`, version badge in README.md plus both version fields in `package-lock.json` (the top-level one and
    `packages[""]`). The bump is not a separate later step and not conditional on some
    other release event — an entry committed without it is an unfinished change
    (`AGENTS.md` §9). Version by what the change adds, not by its commit prefix: a new
    public function, option, event or constant → **minor** (`reuseBuffers` and
    `stagingPool` were minors); a fix, a parity change, a performance change or an
    internal cleanup in shipped code → **patch**, whether or not public surface is
    added; a removed or renamed export or a changed default → **major**;
  * sections `Added` / `Changed` / `Fixed` / `Measured`;
  * record anything observable from outside: new API surface, changed event order, changed
    limit, changed wire behaviour, a performance result **with its paired numbers and its
    noise**. A performance change is recorded even when it adds no public surface and no
    wire shape changes — including when the measured CPU difference is inside the noise;
    `AGENTS.md` §2 still governs whether a speed claim may be made.
  * every change to shipped code (`lib/`, `index.js`) is released: a dead-code removal or a
    refactor with no observable effect is a patch, not a non-event. No bump and no entry go
    to work confined to `test/`, `bench/`, `tools/`, documentation or generated artifacts —
    that stays in the commit message only.
* Do not commit generated artifacts: `out/`, `profs*/`, `*.cpuprofile`, `.DS_Store`.
  `lib/hpack-data.js` is generated but is committed on purpose — it is the table the
  encoder/decoder needs at require time and regenerating it needs the tools.
  `package-lock.json` is committed (reproducible dev-dep installs); `node_modules/` is
  not.

## 5. Known divergences — see `DIVERGENCES.md`

The full write-up of every open problem and known divergence has moved to
`DIVERGENCES.md`: the scenario, node's measured behaviour, h2lean's behaviour
and the reason it is not implemented. That file is a decision record, not a
to-do list; do not "fix" anything in it blind. This section is only a pointer
and carries no divergence text of its own.

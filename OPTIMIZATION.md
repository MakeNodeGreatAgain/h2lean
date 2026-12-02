# OPTIMIZATION.md — the measured performance knowledge of h2lean

One numbered item = one claim. Every claim here was measured in this repository; the
benchmark that produced it is named next to it, and the noise that could bury it is
stated with the number. Code comments in `lib/` may cite an item by its number
("OPTIMIZATION.md, п. 13" is written in code as "OPTIMIZATION.md item 13") instead of
repeating the measurement narrative. When a comment and this file disagree, the comment
carries the local reason and this file carries the number — re-measure before editing
either. New knowledge is appended with the next free number, wherever the sequence
currently ends: code comments cite items by number, so an existing number is never
reassigned and never renumbered.

The rules that decide whether a change is accepted at all ("it is faster" is worthless
unless paired and measured in one session, ABBA ≥3 rounds, `cpuPerReq` as the metric)
live in `AGENTS.md` §7; this file is the result side of that convention, not the process
side.

## A. Where the CPU actually goes

1. **Raw req/s is not a result; `cpuPerReq` (µs/req, measured inside the server
   process) is.** Identical untouched native code moves 8–13% between runs, and a single
   case can move far more (the native 256 KB download arm has swung +32% while the
   small-GET pairs stayed flat). Judge drift per case; if the intra-arm spread exceeds
   the between-arm difference, the result is "inside noise". The full convention, the
   ABBA rule and the `GC=1 bench/matrix.sh` harness: `AGENTS.md` §7.
2. **CPU profiles cannot attribute cost across the JS/C++ boundary.** Diffing an h2lean
   profile against a `node:http2` one compares a JS stack with an invisible nghttp2 core —
   the sampler cannot see the C++ side, so the diff is fiction. Within one implementation,
   `busy > 100%` is the signature of parallel V8 GC threads from allocation churn; a
   profile captured before a structural fix is invalid for anything afterwards
   (`bench/prof-h2.js`, `bench/summarize-profile.js`, `tools/cpuprofile-report.js`).
3. **Measure a component's share before removing its abstraction.** Calibrated
   `process.hrtime.bigint()` wrappers on prototype methods, installed in A/B rounds
   inside one process (subtract the measured no-op wrapper cost, exclude nested timers),
   answer "is this class too heavy" better than any profile: a "heavy-looking" abstraction
   can account for ~2.5% of CPU while the real cost sits in parsing and kernel-read
   machinery the sampler never sees. Never infer syscall counts from a method's call
   count — most calls can be early returns.

## B. Techniques that earned their place

4. **Null-prototype header maps are built with `Object.setPrototypeOf({}, null)`, not
   with `{ __proto__: null }` or `Object.create(null)`.** The latter two are
   dictionary-mode: on the real `_toObject`, 216 ns to build against 148 ns, and 350 ns
   to read back against 199 ns (`bench/micro/toobject-real.js`; the semantic equivalence
   — null prototype, enumeration order, freeze behaviour — is checked by
   `bench/micro/nullproto-semantics.js`). The exception: **a map that stays empty keeps
   the literal** — an empty fast map costs 59 ns to make against the literal's 20 ns
   (`bench/micro/nullproto-alloc.js`), which is why `res._trailers` in `lib/compat.js`
   is a literal and `res._headers` is not. A peer-driven fast map hangs on the
   process-wide transition tree; that risk is bounded and re-checked per `AGENTS.md` §8.
5. **The compat layer's handlers are called, not subscribed.** One dispatch function in
   `lib/stream.js` (`emit()`) instead of EventEmitter subscriptions: ten subscriptions
   cost 264 ns per request in `EventEmitter._addListener` alone; the dispatch costs one
   call per event and runs before the emitter, which is the order the subscriptions had
   (`lib/compat.js` header, `lib/stream.js`).
6. **Cache at the right granularity: the whole encoded block, keyed by object identity.**
   Encoding one field line costs a key string plus a Map lookup (~100 ns each); encoding
   the block once and memcpy-ing it costs ~26 ns per response (`lib/headers.js` header).
   Sound only for `Object.isFrozen()` callers' objects — sealed is not enough — and the
   cache lives on the session because the HPACK dynamic table is per-connection.
7. **A bounded set cache of validated field names beats the token regex.** 7.4 ns
   (`Set.has`) against 21.0 ns per field line (`bench/header-validate.js`); the adversarial
   shape — a new name every call — costs 122.9 ns against 40.9 ns for regex-only, accepted
   as the price of the 1024-entry bound (`VALID_NAMES_MAX`, `AGENTS.md` §8). Rejected
   containers: `Array.includes` 15.2 ns, null-proto object 33.1 ns.
8. **Name normalisation: Map cache over `trim().toLowerCase()`.** 8.98 ns against
   19.5 ns per call (`bench/micro/norm-cache.js`). The insert into a growing Map is the
   expensive part — 195 ns for a name built per request against 17 ns for the
   normalisation alone — which is why the cache is bounded and names are interned.
9. **The `date` header is an invalidate-only cache, not a timer-driven one.** Cached
   string plus a one-shot unref'd timer that only invalidates: 4.4 ns per response against
   35.7 ns for the `Date.now()` comparison, and one 409 ns `toUTCString()` per second
   instead of per millisecond (`bench/header-validate.js`). `setInterval` measured
   identically fast (4.2 ns) and was rejected: it fires on an idle server and goes stale
   under a blocked loop. The shape is node's own internal/http `utcCache`/`resetCache`,
   read from the binary.
10. **A `Set` lookup is already the fastest container at five names — the operation
    shape decides, not the container size.** `Set.has` 9.3 ns against `Array.includes`
    9.7 ns against object 11.8 ns (`bench/header-validate.js`). The earlier "Array beats
    Set at small N" result (`bench/queue-shape.js`) is about appends and indexed reads; a
    Set has no index, so it does not transfer to lookups.
11. **HPACK encoder: insert on the second sighting, no name-based never-index list,
    two-level byte caches, reinsert stop.** All four decided on `bench/hpack-churn.js`,
    not on preference, against nghttp2 `lib/nghttp2_hd.c` v1.70.0 (`lib/hpack.js` header).
    Key numbers: a composite `name\0value` cache key costs 25 ns to build plus 70 ns to
    hash per field line against 7 ns for the two-level lookups
    (`bench/micro/hdr-path.js`); a cold unique line costs ~83 ns in the seen-once check
    (`bench/micro/uniq-variants.js`), which is what `ONCE_PER_NAME = 64` bounds; a working
    set that overflows the table spends 1343 ns encoding one block — 30× the no-table
    cost — which is what `REINSERT_MAX` stops. Insert-on-second-sighting costs one extra
    warm-up response and reaches node's own steady-state 5 octets per request
    (`bench/hpack-churn.js`). Copying nghttp2's name-based never-index list measured
    worse on both axes (item 27).
12. **Uncached literal forms are written straight into the destination buffer.** The
    first sighting of a pair and its insertion were built in their own buffer and copied;
    removing that buffer took `hdr.block()` with a fresh value from 1034 ns to 754 ns
    (−27%), end-to-end 3.08 → 2.69 µs/req (stream-uniq) and 4.62 → 4.42 (compat-uniq),
    wire bytes proven identical (`lib/hpack.js`, `bench/hpack-churn.js`). The same
    reasoning killed the "many small buffers" premise: the encoder allocates 0.00 buffers
    per response in both shapes. It extends to the string forms: `Buffer.from(s, 'latin1')`
    measured 106 ns for 38 characters and allocates a buffer per string, so the encoder
    Huffman-codes straight from the string instead of through a scratch buffer
    (`bench/micro/hdr-path2.js`); and the byte copy into the destination is `dst.set()`,
    not `dst.copy()` — 12.2 ns against 18.8 for the twelve octets of a field line
    (`bench/micro/copy-set.js`).
13. **Decoder: small latin1 literals are cased inline.** ≤ 4-octets literals go through a
    switch instead of `Buffer.toString`: worth ~45 ns each inside the decode loop
    (728 ns faster on the path); the eight-case version measured 6% SLOWER on a real
    block, so the switch stops at four (`lib/hpack.js`). Re-measured on node v26.12.1:
    the raw win itself extends well past four -- switch8 is −60..−65% at 5–8 octets
    (`bench/micro/probe-latin1-concat.js`) -- but widening the switch reproduces the
    old cost on the blocks it does not help (short literals +3..5%, 9–12 +5%). The
    shape that keeps both: the switch stays at four and the default chunks anything
    up to 12 octets into 4+4(+4) fromCharCode halves (`latin1()` in `lib/hpack.js`).
    Block-level ABBA, min of 4 rounds (`bench/micro/probe-latin1-block.js`): 5–8-octet
    values −25%, 9–12 −13%, Huffman-decoded 5–8 −15%, decoded 9–12 −6%, realistic long
    values −11% (stable across sessions, mechanism not attributed), all-short block
    level. The 8-case switch and a loop-chunked variant (up to 12) lose to it on every
    block, so the eight-case verdict stands; the concat of a JS and a native half
    (`latin1(4) + toString`) measured +11..25% everywhere and was rejected.
14. **A HPACK size update reserves its length in the block buffer instead of
    `Buffer.concat`.** The old concat was a second allocation plus a second copy of the
    whole block per request; reserving costs one memcpy of the update: 350 ns against
    486 ns for an eight-field block whose table shrank, 320 ns on the steady-state no-update
    branch (`bench/micro/probe-sizeupdate.js`, `lib/client-session.js`).
15. **Outbound: hybrid staging buffer + reference queue for owned payloads ≥ `BODY_MIN`
    (4 KiB), shipped 1 Nov 2026.** The rule that survived: a payload travels by reference
    only when the session owns the memory (explicit 5th `owned` argument of `_frame()`)
    and it is ≥ `BODY_MIN`; headers and control frames are copied into the per-batch
    staging buffer. The threshold itself is a measured break-even on a 256 KB response:
    below 4 KB the extra chunk in the writev batch costs more than the memcpy, and one
    frame at the default maxFrameSize (16 384) is comfortably above it either way.
    Measured (3 interleaved rounds): the pure reference queue saved 13%
    on a 32 KB download but cost +20% on a 512 B GET (1.05 → 1.25 µs/req) and +6% on TLS
    upload — node's write path charges ~150–200 ns per chunk, and the staging buffer turns
    a batch into ONE chunk (65 chunks → 1 under the benchmark's client shape: 2.63 →
    2.86 µs/req the other way). The +20% GET cost belongs to the rejected pure reference
    queue, not to what shipped: the hybrid keeps a GET batch single-chunk (staged) and
    re-measured equal to pre-item-15 on GET (out/writev-small-concat.js, node v26.12.1:
    2-chunk 64B+520B batch — writev 1122 ns, concat 1065, staged 1026; 17 x 64B —
    writev 2303, concat 1603, staged 1553; corked writev is the per-chunk charge, concat
    pays the same memcpys plus an allocation, staging is cheapest — which is the rule).
    Correctness invariants: a committed buffer is never
    written into again; one batch in flight; `MAX_OUT_BATCH` bounds the queue (it came
    from a measured 16 MB/session blow-up, `bench/outstat.js`).
16. **A single-chunk batch is written without cork.** `cork`/`uncork` adds a round trip
    through the stream's own buffer: +5% `cpuPerReq` on GET, measured twice (server path
    `lib/session.js` `_flush`, same rule in `lib/client-session.js`).
17. **A frame is never an object.** `lib/frames.js` reads/writes the 9-octet header
    in place on a caller-provided buffer and publishes results into module-level slots
    (`FH_LEN`, `FH_TYPE`, …): one allocation avoided per frame, and the read path hands
    out views of the socket chunk (`lib/pieces.js` keeps a fragmented frame as the views
    it arrived in) instead of assembling a copy.
18. **Slice copies use `allocUnsafe(len)` + `copy()`, not `Buffer.from(view)`.**
    `Buffer.from(view)` always allocates a standalone backing store; `allocUnsafe` below
    `poolSize >>> 1` takes the shared 65 600-byte pool. Measured on node v26.12.1, 5e6
    iterations, medians of 3 runs (`bench/micro/subarray-copy-bench.js`): 9 B 92.9 →
    53.8 ns, 36 B 84.6 → 58.4, 180 B 87.4 → 64.4. This is what the last commit of
    §history (HEAD) wired into the PING/GOAWAY payload copies.
19. **Held bytes are tracked by an incremental counter, not by walking `stream._queued`
    at accept time.** A profile of the 1 KB download case put 59% of the whole server's
    CPU inside a per-stream scan (`lib/session.js` `_releaseAll`); scanning every stream
    on each connection-level WINDOW_UPDATE is quadratic under a large response body. The
    same shape holds on the client's credit path: visiting every open stream per pass
    measured 7.4 µs/req on a 256 kB download (`bench/client`, `_creditRecv`), which is
    why `lib/client-session.js` keeps a `_debt` list of the streams that took DATA.
20. **The rapid-reset bucket samples the clock only when the token balance is empty.**
    `Date.now()` measured 32.3 of the 37.8 ns the per-frame branch would cost
    (`bench/rst-cost.js`); deferring is exactly equivalent because the balance only
    decreases between samples. Both arms of that microbench must keep an identical call
    shape — a method via `.call(receiver, …)` versus a standalone helper gets different
    inlining, and that alone can read as a negative cost.
21. **Idle timeouts ride the shared FastTimer clock, not one `setTimeout` per
    connection.** `bench/timers.js` measures the per-timer cost (arm/refresh/clear) and
    the number of timer resources held for N connections; the refresh path matters most
    because `Http2Session` refreshes on every socket read. Caveat: delays ≥ 1000 ms ride
    a 499 ms clock with ±500 ms accuracy — timing tests stay sub-second (`AGENTS.md` §6).
22. **`shareHeaders: true` is an opt-in that hands the application a frozen shared
    headers object for byte-identical request blocks.** Removes the ~200 ns object
    construction per repeating request: −28% CPU on repeating blocks (1.70 → 1.22 µs/req),
    **+7% on varying ones** — production traffic (trace-id per request) sits in the second
    column, so the default is off and the flag is a user decision that breaks node's
    mutability contract (`lib/session.js`).
32. **Flow-control credit is released in half-window steps, not per DATA frame.** An
    eager one-frame-per-DATA cadence on a 256 kB download cost the h2lean client ~45 µs/req
    over node's own — 16 WINDOW_UPDATE pairs per response instead of the ~8 half-window
    steps the bytes actually span; the half-window cadence itself was read off node's
    nghttp2 (`tools/probe-conn-credit.js`; `lib/session.js` `_creditConnection`,
    `lib/client-session.js` `_creditRecv`).
33. **A one-character test reads the code point, not the character.** `key.charCodeAt(0)`
    against `key[0] === ':'`: indexing boxes a fresh one-char string on every call, and
    measured over 5M calls on the pseudo-header line the code-point read is the cheaper
    spelling on both the match case and the fall-through one
    (`bench/micro/probe-micro2.js`, `lib/client-session.js`).
34. **The outbound batch ceiling is 256 KiB, and it is what decides writev economics on
    downloads.** The ceiling bounds `_outLen`, so at 128 KiB a 256 KB response leaves in
    two writev calls with a park/resume round-trip between them (instrumented on the
    down256k matrix shape: 1.55 writev calls per request, the largest batch 128 KiB +
    HEADERS); at 256 KiB it leaves in one (0.96 calls/request, one ~254 KB batch,
    `out/native-writecount.js`). Paired ABBA in one session (`out/batch-ab.sh`, 64
    clients x 8 threads, 8 s, constant flipped between runs and restored), arm ranges
    non-overlapping: 40.15–42.25 µs/req at 128 KiB against 36.22–39.06 at 256 KiB
    (median 40.4 → 37.6, −7%), throughput 23.4–25.5k → 25.9–28.4k req/s; the GET control
    is unchanged (1.10–1.18 µs/req on both ceilings — its batch is single-chunk and
    never reaches the ceiling). The price is the worst case against a peer that stops
    reading: bytes held double, 128 → 256 KiB per session (SECURITY.md table). Against
    node:http2 on the same shape in the same session the 256 KiB arm measured
    35.44–38.21 µs/req against node's 39.63–43.47 — the former 1.12× deficit is gone,
    with node's own drift on this case spanning 33.2–43.5 across sessions.
35. **Short raw literal strings are written from `charCodeAt`, not `Buffer#write`**
    (`latin1Into()` in `lib/hpack.js`, the encode-side mirror of item 13). `Buffer#write`
    is one call into C++ with ~16–19 ns of fixed cost; the element writes are ~1.3 ns
    per code unit, so the loop wins up to ~16 code units on a flat one-byte string
    (−22% at four, −13% at eight, level at sixteen) and loses past it — flat one-byte
    ~1.3 ns/unit, two-byte ~2.6, a rope ~2.1, crossover ~16 for all three, so the
    threshold `RAW_WRITE_MAX = 16` has no regression zone. Measured per representation
    (`bench/micro/probe-str-write.js`) and at the literalInto granularity on the raw
    (non-Huffman) branch, where the win is −13% at eight code units and the two arms
    are byte-identical on the wire
    (`bench/micro/probe-hpack-str-enc.js`, `lib/hpack.js`).
36. **The strict-single-value duplicate check rides `_addField`'s one loop**, against a
    per-session scratch array cleared per request — not a second pass over the flat
    list with a `Set`: 451/453 → 399/407 ns per `request()` on an 8-field object with
    two single-value fields, the check's own cost ~128 → ~76 ns, and the strict-off
    arm unchanged (319/326 vs 323/332 ns — noise; `bench/micro/req-singles.js`).
    node's `buildNgHeaderString` runs the same check inline in its one pass with
    `includes` over a lazily-grown array, so the merged shape is node's shape too,
    and the residual cost is the per-field `SINGLE_VALUE_FIELDS.has()` lookup the
    rule itself requires. The `DEFAULT_METHOD` hoist and the one-use closure removal
    made in the same pass measured nothing — V8 interns string literals and a closure
    is one allocation — they are readability only.
37. **The same scratch-array shape in `parse()` (lib/headers.js), kept for shape
    parity, not speed.** The client's item-36 win does not transfer: request() had a
    second pass over the flat list to remove, and `parse()` never did — its check
    already rode the one loop, so the only thing the Set→array swap removes is the
    per-call `new Set()` — and a fresh `Set` costs what the scratch clear costs
    (22 vs 23 ns, `bench/micro/parse-singles-parts.js`; has/add vs indexOf/push on
    two names differ by ~5 ns, also there). At the granularity `parse()` acts on the
    whole thing is inside the noise: 431–437 → 437–446 ns per 8-field response with
    strict on, 369–387 → 371–380 ns with strict off
    (`bench/micro/parse-singles.js`). Kept because it is node's own
    `buildNgHeaderString` shape and the one `request()` carries — three readers of
    one rule now agree — at a measured cost of nothing. The same pass rebuilt
    `parse()`'s never-index list without the `.map()` intermediate array and its
    closure (`neverSet.map(lowerName)` → a plain insert loop): also measured
    inside the noise at `parse()` granularity — the sensitive arm moved 88–114 →
    79–106 ns against the strict-on arm — and kept for the two fewer allocations
    per sensitive response (`bench/micro/parse-singles.js`, sensitive arms). The
    list itself is only built when a caller passes `sensitive`; a response without
    one pays nothing.
38. **`arr.length = 0` is the identity idiom, not the fast one — `arr = []` measures
    faster.** The claim that keeping the array alive reuses its allocation and saves
    the GC does not hold on V8: `length = 0` right-trims the backing store, so the next
    fill re-grows it from scratch — the store costs more than the young-generation bump
    allocation it saves. Measured with GC counting via PerformanceObserver, which needs
    a yield to the event loop before the counts are read or it reports zero
    (`bench/micro/clear-array.js`, node v26.12.1, two runs): clear-then-fill at k=2 is
    36 ns against 23 ns for a fresh array per op, and the fresh arm's extra garbage
    costs ~1.5 ns/op in extra scavenges — net a fresh array wins by ~13 ns; k=64 and
    k=4096 are worse on BOTH metrics for `length = 0` (207 vs 140 ns, 2971 vs 1523 GCs;
    12.6 vs 11.1 µs, 2162 vs 1028 GCs). The four clears whose arrays nobody else holds
    (the singles scratch in headers.js, `_singlesSeen` and `_outboundQueue`, `_ended`)
    are therefore reassigned, not length-cleared; the two that cannot be are hpack's
    decode `out` — caller-owned and refilled by reference, reassignment inside decode
    would leave the caller on the stale array — and `fast-timer.js`, vendored.
39. **Preallocation with a cursor beats both push shapes, holey reads included.**
    `new Array(n)` plus `arr[c++] = v` with the cursor reset per use writes without
    growth and never allocates; the cost is the array staying HOLEY_ELEMENTS forever,
    so every read carries a hole check. Measured as a whole fill-then-read cycle
    (`bench/micro/prealloc.js`, node v26.12.1): at k=4 the cursor arm is 10 ns against
    22 ns for a fresh push array and 42 ns for the length=0 refill, at k=20 41/69/105,
    at k=64 124/179/554, at k=4096 8.2/13.8/35.3 µs — and the cursor arm counts zero
    GC collections at every size. Taken in 0.2.5 as `FlatList` (lib/flat-list.js):
    `count` travels next to the backing array; hpack's decode/decodePieces fill the
    FlatList through `out.push()`, which keeps `count` in lockstep and doubles as
    the overflow detector at the exact write that grows the store, while the
    plain-array contract for the test call sites keeps the local cursor and
    `out.length = n`; the consumers read the valid length once into `fcount` — the
    shape cache stores a `slice(0, fcount)` copy exactly as it stored one before.
    Integrated cost measured (`bench/micro/probe-decode-flat.js`, node v26.12.1):
    one warm decoder re-decoding the same 201-octet, 8-line block, ABBA ×5 — the
    arms are at parity within session drift (FlatList 2885-2922 ns/decode against
    2911-2952 for the reused plain array; an earlier shape measured a consistent
    ~20 ns (~0.7%) edge that no longer reproduced on re-runs) — so the decode-level
    edge is nil; the win is structural (no right-trimmed refill per block). The
    instance is module-level (`const FLAT = new FlatList(64)` at each session
    module's top level): a block's fill and its consumption are synchronous inside
    one `_processBlock` call, and nothing on that path can reenter frame
    processing, so no two fills can interleave — and the per-session scratch's
    cost leaves with it (measured, `bench/micro/probe-flat-shared.js`, node
    v26.12.1: 100k retained instances = 59.5 MiB, ~624 octets each). A fill past
    the capacity schedules an end-of-turn shrink (`push()` → `grown()`: one
    `setImmediate`, then the store is rebuilt at the preallocation), so one
    oversized block cannot pin its size for the process lifetime. At the
    container's own granularity (`bench/micro/probe-flat-proxy.js`, node v26.12.1,
    ABBA ×5): the push fill costs 28 ns per 8-line fill+read cycle against 21-24
    for a plain array with the inline check — ~0.4 ns per pushed item, invisible
    at the integrated level. The intermediate cursor+`end(n)` tail measured 22-25
    against 21-27 — parity with the inline check (`end()` alone ~2 ns/call) — and
    was replaced by the push mechanism for the class shape (three methods, all
    used; no per-block tail), not for speed. A `Proxy` set trap to detect the
    overflow per write was measured and rejected in the same probe: ~2100 ns/block
    — ~100×, every store and every consumer read crossing the trap machinery, to
    save one never-taken comparison per block.
40. **Buffer.poolSize: pooled allocation is 2-3× cheaper at the threshold, but a
    live slice pins the whole pool.** node pools an allocUnsafe only when
    `size < poolSize >>> 1` (node/lib/buffer.js allocate()), so at the default 8192
    everything at or above 4096 octets is a direct external allocation. Measured
    (`bench/micro/pool-size.js`, node v26.12.1): a 4096-octet alloc-and-drop is
    306 ns and 359 GCs at poolSize 8192 against 104 ns and 264 GCs at 32768; an
    8192-octet one is 220 ns at the default against 109 ns at 65536. The price is
    retention: every pooled slice is a view into ONE pool ArrayBuffer, and holding a
    single 100-octet slice pins all 8192 (or 65536) octets against a full gc —
    measured as process.memoryUsage().arrayBuffers. h2lean's per-frame allocUnsafe
    calls are all far below the default threshold and its big buffers (the staging
    scratch, the header buffer) are per-connection, allocated once — so a larger
    poolSize buys the request path nothing and risks retention through response
    chunks; left at the default.

56. **`f.copyInto` dispatches a copy on its length; the hot copies are 3, 4 and 11
    octets.** Item 55 dismissed the loop-versus-`copy` gap by assuming the per-request
    copies are header blocks of tens of octets, the crossover zone. That assumption was
    wrong and the histogram says so (`tools/probe-copy-sites.js`, 4000 small GETs, h2lean
    against itself, node v26.12.1): **3.00 `copy` calls per request** — 2 from
    `Http2Session._frame` at lengths **3** (the warmed HPACK block of the response) and
    **11** (a `hello world` body, under `BODY_MIN` so it is staged by copy), 1 from the
    client's `_frame` at length **4** (the `WINDOW_UPDATE` credit) — and everything else
    under 0.01/req. The inbound header block contributes nothing: a HEADERS frame that
    arrived whole inside one read is decoded out of the views it came in, so `_appendHdr`
    runs only for CONTINUATION and split blocks. Every repeating size is therefore *below*
    the point where memmove overtakes stores.
    The per-call cost (`bench/micro/small-copy-idioms.js`, unaligned src offset, 7 ABBA
    rounds, medians): `unroll8` 12.1 ns, `loop8` 13.3, `src.copy(dst, 0, a, a + 8)` **26.0**;
    at four octets `loop4` 10.6 against `copy4` 26.7. Over the sweep where the sizes vary the
    two meet at ~32 (16: loop 17.9 against copy 22.8; 24: 22.7 against 27.3; 32: tie; 48:
    39.3 against 27.6), which is the threshold `copyInto` uses.
    Rejected in the same run, because they look cheaper and are not: a raw word copy
    `writeUInt32LE(readUInt32LE(a))` twice is 25.8 ns — no better than `copy`, since each
    call's own validation costs more than the four stores it replaces (the single-word `w4`
    is 15.1, still behind `loop4`); `writeBigUInt64LE(readBigUInt64LE(a))` is 65.1,
    dominated by boxing the BigInt. Endianness is irrelevant — read LE, write LE is a raw
    byte copy — the calls' validation is the whole difference.
    Applied at every copy whose range is exact (28 sites across `session.js`,
    `client-session.js`, `headers.js`, `pieces.js`, `stream.js`); `lib/frames.js` is the only
    place `copy` is still called directly, in the dispatcher's long branch. The bounds are the
    caller's job and are named in the helper: `copy` clamps a range running past the source,
    the stores do not, so the three sites that relied on truncation clamp explicitly instead
    (`Math.min(length, 8)` where a caller hands `ping()` fewer than eight octets).
    End to end, measured honestly: paired against the pre-dispatcher tree in one session
    (GC=1, 8 s, ABBA, `cpuPerReq`), `stream` 1.11→1.10 µs and `compat` 5.04→4.97 µs medians,
    i.e. **~1-2% lower with ~±4% intra-arm spread** — consistent in direction with the
    ~36 ns/req the per-call numbers predict, and inside noise, so this is not a throughput
    claim. The claim is the per-call one: three copies a request no longer pay a native
    call's validation, and above the threshold they still get memmove.

57. **A DATA frame that carries the whole body hands the socket the buffer, not a view of it.**
    `sendData()` and `_release()` sliced the application buffer on every frame, and when the first
    frame takes all of it the view describes exactly the buffer it came from — same pointer, same
    length, same backing store — so the object buys nothing and costs what a view costs (item 55:
    ~31 ns). One integer compare decides it, and `take === total` is only reachable at `off === 0`
    because `take` is bounded by `total - off`. The rule already existed in three other places —
    `lib/client-session.js`'s `_pending` loop, the file pump in `lib/stream.js`
    (`n === want ? buf : buf.subarray(0, n)`) and `lib/client-stream.js`'s `read()` — and these two
    server DATA sites were the remaining misses.
    Per frame (`bench/micro/data-full-view.js`, the site's own loop shape, 5 ABBA rounds, medians,
    node v26.12.1): **38.3 → 10.0 ns at 8, 32, 256, 1024, 8192 and 16384 octets — 28.2–28.4 ns
    saved, flat** — against 0.4–2.7 ns at 16385, 32768 and 65536, where every frame is a genuine
    slice. Those last three are the control rows: they show the compare is free when it cannot
    fire, which is what makes the first six worth reading.
    End to end, paired against the pre-skip tree in one session (GC=1, 8 s, ABBA with the arm order
    reversed in alternate rounds, `cpuPerReq` read inside the server): the two controls flat — a
    no-body GET 1.09 → 1.08 µs, a 32768-octet body that needs two frames 7.01 → 6.97 — and the
    single-frame sizes down: 11 octets 1.55 → 1.56 (flat), 1024 2.445 → 2.400 (−1.8%), 4096 2.705 →
    2.680, 8192 3.195 → 3.150, **16384 4.45 → 4.22 (n=20 per arm, ranges disjoint: 4.40–4.51 against
    4.18–4.30, server busy 92.7 → 90.1%)**. The band from 16000 up carries the largest effect (16000
    4.33 → 4.11, 16064 4.31 → 4.11) and it disappears at 17000 (4.77 → 4.79), where the body needs
    two frames and neither is whole — which is what ties the band to this line rather than to the
    size. Attribution stops short of explaining it: two profiled runs of the 16384 workload
    (`tools/cpuprofile-report.js`, ns/req) move the view constructor `FastBuffer` 101 → 72, exactly
    the ~29 ns the micro prices, and leave the sampled `writev` frame level (1940 → 1922), so the
    rest of that band is measured but unattributed. The technique stands on the per-frame number;
    the band is reported as a result, not as a mechanism.

58. **`Buffer.concat` keeps both of its lib sites: the manual dispatcher only wins below ~16
    octets per chunk.** concat has a floor of its own before any octet moves — argument
    validation, the total pass unless the length is handed in, one `copy` call per chunk with
    `copyImpl`'s JS-side validation (item 56) — so it looks like the losing arm exactly where the
    stores win, and that is worth checking rather than assuming. Measured
    (`bench/micro/concat-idioms.js`, 2- and 8-chunk shapes over 4..16384 octets per chunk, ABBA
    ×3, medians, node v26.12.1): `allocUnsafe + copyInto` wins at 4–8 octets per chunk (2 chunks:
    50 vs 64 ns at 4; 8 chunks: 87 vs 151 at 4, 125 vs 154 at 8) and loses from 16 up (8×16: 211
    vs 151; 8×32: 198 vs 155; 2×4096: 422 vs 401). Passing the known total saves concat's sum
    pass (~4 ns, stable across runs). Both lib sites sit outside the win zone: `pieceConcat`
    (`lib/pieces.js`) assembles an inbound header block that arrived in pieces — HPACK fragments
    of tens to hundreds of octets, at most `MAX_CONTINUATIONS` of them, decoded once per block —
    and `lib/client-stream.js`'s `read()` gather collects queue entries whose sizes are DATA
    frames. Both fire rarely and above 16 octets per part, so `Buffer.concat(list, total)` stays
    and this item changed no line. The 64 KiB-per-chunk rows swing with GC and are not quoted.

## C. Measured and rejected — do not re-litigate without new evidence

23. **SliderBuffer as an allocation arena, in every path considered.** Node 26
    already bump-allocates everything below 32 KiB from a shared 65 600-byte pool
    (`poolSize = 64 KiB`, cutoff `poolSize >>> 1`, read out of the running binary), so the
    arena's edge exists only at ≥ 16 KiB and vanishes inside the server's noise.
    Data-payload path: end-to-end A/B on the upload matrix was inside the noise (TLS 46.3
    vs 45.4 µs/req arena-behind, h2c 17.3 vs 18.9 arena-ahead, ±10% intra-arm).
    HPACK literals: at 48 B — the size a literal actually is — `getBuffer()` 39.8 ns vs
    `allocUnsafe` 37.3, whole literal 782 ns vs 779; a second micro-shape put them at
    28.9 vs 29.9, i.e. the small-size difference is noise. The right optimisation of that
    allocation was to remove it (item 12), not to pool it. The vendored file and
    `bench/alloc.js` were deleted on 8 Nov 2026 once this conclusion was written down;
    re-measure against node's pool before ever reintroducing an arena.
24. **Code-generated header-object builders** (`new Function` per shape): 229 ns against
    205 ns for the plain key-array loop and 235 ns for today's compare loop
    (`bench/toobject-cost.js`). Object creation sits at V8's floor; micro-variants are
    inside noise.
25. **Cloning a cached headers object** with spread (683 ns) or
    `Object.assign(Object.create(null), cached)` (795 ns): 3–4× slower than building it
    (`bench/toobject-cost.js`). The same verdict holds on the response side: a merged
    copy of `res._headers` per `respond()` cost 145 ns and one allocation and bought
    nothing, because the map is never frozen and the block cache cannot use it
    (`bench/micro/memo-cost.js`, removed from `lib/compat.js`).
26. **`NODE_OPTIONS=--max-semi-space-size=64` as a deployment lever**: 5.43 against
    4.66 µs/req — worse.
27. **Copying nghttp2's name-based never-index list** (`:path`, `etag`, `location`,
    `age`, `content-length`, `if-*`): 4 → 33 octets per block and ~2× the CPU — an ETag
    is per-resource, so indexing it is the whole point (`lib/hpack.js` header,
    `bench/hpack-churn.js`). Only the size half of the rule survives (nothing ≥ ¾ of the
    table is inserted).
28. **A pure outbound write queue in place of the hybrid** — see item 15 for the numbers;
    `Buffer.concat` before one write is the same memcpy plus an allocation, and `Set` as
    the queue container is 4–6× slower than `Array` for indexed reads
    (`bench/queue-shape.js`).
29. **A shared pool of outbound staging buffers.** The staging buffer is the only buffer
    a request still allocates (1 031 of the 1 050 octets; reuse takes the census from 2.05
    to 1.04 allocations/request, `tools/probe-alloc-count.js`), but the CPU does not move:
    −0.5% / −1.8% / +7.7% of `cpuPerReq` over three ABBA rounds — a spread wider than the
    effect — and the server's whole GC budget is 1.0–1.4% of its CPU (`bench/reuse-stage.js`).
30. **Bypassing the Node `Duplex` delivery on the client** with a direct `emit('data')`:
    objectively tested and failed — the terminal `'end'` is lost (`readableEnded` stays
    false), the benchmark shows up as n=0/Infinity rather than an assertion failure. The
    measured share did not justify the fight anyway: `push()` is ~4.4 µs/req = 2.5% of
    client CPU at 256 kB against a ~40 µs/req gap versus node. Client-side
    `WINDOW_UPDATE` batching into one `socket.write()` per read cycle was reverted after
    instrumentation recorded 0 executions of the branch under load — unexercised code
    paths rot silently and mislead later attribution.
31. **`Buffer.from(string)` vs `allocUnsafe + write` as an h2lean change.** External
    advice measured `Buffer.from` faster (54.0 vs 73.4 ns at 8 B; 384.2 vs 642.3 at 4 KB,
    `bench/micro/attack-costs.js`) — and it does not apply: the HPACK encoder writes
    strings straight into the caller's destination buffer (`dst.write(s, off, 'latin1')`),
    so adopting either intermediate form would be a measured regression. Check whether the
    code already writes into a destination before importing an allocator tip.
41. **Making the server `Http2Stream` a node-style `stream.Duplex` adds ~1.2–1.4 µs/req of
    intrinsic machinery — ×~1.5 on a small-body server baseline — measured, so it is not a
    free parity win.** node's `Http2Stream extends Stream.Duplex`; h2lean's server stream is
    a bare `EventEmitter` (`lib/stream.js`). `bench/micro/duplex-cost.js` measures the
    machinery with three arms so the comparison is apples-to-apples: `lean` (one EventEmitter,
    synchronous emit — today's design), `native` (one Duplex fed by `push(chunk)` directly —
    the same one-object shape, and exactly how node drives its stream, core.js `onData`), and
    `wrapper` (an EventEmitter pushed *into* a Duplex — an adapter hop, an upper bound). The
    intrinsic `native − lean` cost is ~1.4 µs/req at a 1-chunk body, ~1.7 µs at 16 KB, ~6.5 µs
    at 256 KB (128 `push`→nextTick→`read` round-trips). `wrapper` overstates it by ~0.5 µs of
    bridging listeners plus a second object — an earlier two-arm version of this probe read the
    floor as ~2.0 µs and that was the bridge, not the Duplex. The `wrapper` end-to-end
    (`duplex-server-ab.js` + `duplex-server-arm.js`) was an upper-bound proxy: +2.51 µs at a
    1 KB upload (2.86 → 5.37, ×1.88), +1.81 µs at 16 KB (9.22 → 11.03, ×1.20), ~0.5 µs of it
    the bridge. The true `native` server arm is now implemented and measured:
    `duplex-native-ab.js` + `duplex-native-arm.js` build a patched copy of `lib/` from
    `duplex-native-variant.patch` (`Http2Stream extends Duplex` in node's native shape —
    `push()` delivery, `_write`/`_final` response path; `git apply` refuses a tree the patch
    no longer fits, the mutate-guards rule). Three arms — lean EE / native Duplex /
    `node:http2` — four cases, ABCCBA ×3, one server process per arm self-reporting
    `process.cpuUsage()` (load in the parent), SINK/req verified equal. Server `cpuPerReq`
    medians (spread), lean → duplex: GET 0 B 2.192±0.150 → 3.383±0.225 (×1.54, +1.19 µs);
    GET 1 KB down 3.243±0.208 → 3.891±0.065 (×1.20, +0.65 µs); POST 1 KB up 2.758±0.100 →
    3.993±0.286 (×1.45, +1.24 µs); POST 16 KB up 9.130±0.181 → 9.535±1.211 (×1.04, +0.41 µs).
    Paired node arm: 7.117 / 10.617 / 8.704 / 14.685 (the node/lean ratio here, ×3.2 on small
    requests, is this harness's shape, not the standard matrix's — internally consistent,
    not comparable across harnesses). The native delta lands inside the micro's prediction
    and below the wrapper proxy: a per-frame profile attribution of the machinery reads
    lower (~0.2 µs) because it inlines into its callers — the total-CPU A/B is the honest
    price of the full cycle. Two documented simplifications in the variant, with bias
    directions: credit released on arrival instead of consumption (favours duplex — a
    production change would pay more), and `end()` split into `_write` + `_final(EMPTY/ES)`,
    one extra empty DATA frame per response (against it). The variant is a measurement
    vehicle, not a candidate: against the EE suite it fails 8 of 41 core tests (3 credit
    pins, 5 event-order pins) — no invariant breach, but the pins exist for a reason. A
    native base pays the construction on *every* stream, headers-only included, so the cost
    of the change is ≥ the intrinsic number, never zero for small responses. This is the
    paired measurement AGENTS.md §7 demands before the parity could be called cost-neutral;
    the client-side share was already item 30. Because the cost
    sits in the Duplex *machinery* (the two state objects plus the nextTick flow loop) and not
    in its *API*, the honest route to the parity is a method/getter shim over the existing
    stream, or a lazy wrap only when a Duplex-only entry point is first touched — not
    `extends Duplex`.
    The lazy-wrap route is recorded here as **plan B**, not rejected: `duplex-cost.js`'s
    `dormant`/`activated` arms measure it, and its delivery correctness over all five arms
    (content, order, end-after-data) was probed clean. The dormant path is exactly today's
    EventEmitter flow — the shim and plan B therefore cost the same per untouched stream,
    which is the number that matters for the server — while the activated path pays node's
    own Duplex machinery, i.e. parity by construction. Three obligations make it a fallback
    rather than the first choice: (1) listeners attached *before* activation live on the
    EventEmitter and go silent the moment delivery starts routing into the wrapped object —
    the fix is listener migration inside the activation call, and an `on('data')` attach
    must NOT be the activation trigger or the dormant path dies for every flowing consumer;
    (2) the writable half stays hand-rolled (respond-auto-start, write-after-end, cork,
    needDrain all live in `lib/stream.js`), so the wrapped object is really a lazy
    *Readable*, with its writable state overridden by the shim getters anyway; (3) the
    transition must hand over the buffered queue and the EOF bookkeeping — the same
    single-state-source property the getter shim keeps by construction. The right moment to
    switch is if measured fidelity of the shimmed read/push/encoding surface starts losing
    to node's own semantics: delegating that half to a real `Readable` then buys correctness
    for one object per activated stream.

42. **The client's Duplex base is worth −0.40 µs/req at 0 B (×0.868) end-to-end on a full
    hand-written replacement that passes the whole client suite — a real but bounded 2–13% win
    whose surface cost the shipped rewrite then paid instead of skipping (the closing
    paragraph carries the shipped gate).**
    `bench/micro/client-readable-cost.js` isolates the read-delivery machinery (no socket, HPACK
    or parse) with a `hand` arm (one EventEmitter, synchronous `emit('data')` — the server's
    design, `lib/stream.js` `_recvData`) against `duplex-data` (one `node:stream` Duplex fed by
    `push`, configured like `ClientHttp2Stream`: `allowHalfOpen`, `decodeStrings:false`,
    `_read(){}` — `lib/client-stream.js:47/:181/:223`). The Duplex arm uses node's own classes
    (v26.12.1), so `hand − duplex` is the intrinsic delta against NODE's mechanism, not a
    strawman. `cpuPerReq` medians (ABBA ×7): 1 KB/1 chunk 0.231 → 1.319 (+1.09 µs, ×5.7);
    16 KB/8 chunks 0.199 → 1.867 (+1.67, ×9.4); 256 KB/128 chunks 1.733 → 7.495 (+5.76, ×4.3).
    The scaling matches item 41's server prediction (~1.4 µs at 1 chunk, ~6.5 µs at 128 pushes)
    — the same two state objects plus the nextTick flow loop. The surfaces a hand-rolled client
    would have to rebuild, priced against `duplex-data`: `read()` +0.06–0.28 µs (cheap),
    `.pipe()` +3.9–5.9 µs, `for await` +13–22 µs (the async iterator's per-chunk
    promise/microtask). `bench/micro/client-readable-correctness.js` runs the same four consumers
    against node's Duplex and a hand-rolled readable: `'data'` works on both; `read()` and
    `for await` FAIL on the hand-rolled one (no `read` method, not async iterable); `.pipe()`
    fails on a bare EventEmitter and works only with `extends Stream` (the server's option A),
    which still leaves `read()`/`for await` broken. Two facts decide it: (a) the largest saving
    is on the flowing `'data'` mode — the client contract also needs `read()`/`for await`/pipe with
    error-forwarding and *consumer* backpressure (the Readable `highWaterMark` buffer, which the
    HTTP/2 wire windows do NOT provide: they gate the peer, not a slow consumer — the same
    limitation `lib/compat.js` documents for `req.pause()`); (b) node's `ClientHttp2Stream` is
    ALSO a Duplex, so h2lean's client is at PARITY here, not behind — hand-rolling is a
    speculative beat-node win on the flowing path, not a regression fix.
    The first gate AGENTS.md §7 demands was run on the *delivery path only* — a hand-rolled
    flowing read path (synchronous `emit('data')` when the consumer is already flowing, the
    server's `_recvData` shape applied to the client readable half) driven through the paired
    `bench/client` arms against the untouched Duplex client and node in one session (nghttpd,
    8×64 slots, ABBA ×3, median `cpuPerReq`, v26.12.1). The sync fast path was taken on every
    DATA delivery (670 788 of 670 788, zero push fallbacks), so the arm genuinely exercised
    what it changed. End-to-end it bought essentially nothing: 16 KiB 11.80 → 11.80 µs/req
    (−0.004, inside spread), 256 KiB 111.3 → 110.2 (+1.10 µs, ~1%). That answer is real for
    what the arm measured — but the arm measured only the delivery mechanism *on top of* the
    untouched Duplex base, and had no 0 B case: the base-class share item 41 priced on the
    server was asserted away, not measured. The gate's conclusion was therefore narrower than
    its wording.
    The hole is closed with item 41's experiment mirrored on the client:
    `bench/client/duplex-ee-client-stream.js` is a full ClientHttp2Stream variant —
    `extends Stream`, every Duplex behaviour re-implemented by hand (flowing delivery,
    `read()` with the whole-first-chunk fast path and slice splitting, pause/resume,
    `pipe()` over `Stream.prototype.pipe`, `setEncoding` through `StringDecoder` at the
    delivery sites, the destroy derivation, `_closeStream`/`_writableDone` teardown with the
    errored-destroy suppression of 'end' and 'finish', the empty-DATA drop the session's
    second `_onData(0)` needs, the EMPTY_CB park for a closeStream `end()` with no callback) —
    shipped as a patch over `lib/client-stream.js` into a copy under `out/` and driven by
    `bench/client/duplex-ee-ab.js`. Documented vehicle simplifications, each with a bias
    direction: no `[Symbol.asyncIterator]`/pipeline helpers, no cross-chunk byte merge, no
    `highWaterMark` arithmetic, `cork()`/`uncork()` counting stubs, writable backpressure by
    queue length, `once('data')` does not flip flowing, destroy deferred one tick by hand —
    so the measured ee/lean ratios are the *ceiling* of a real adoption, never its floor.
    The vehicle passes the entire client suite: `test/client/*.test.js` run against the
    patched copy report 76/76, zero accepted divergences (item 41's server vehicle needed 8).
    The gate (one session, conn=8 × streams=64, load 3600 ms, 3 rounds ABCCBA, medians
    µs/req, nghttpd fixture for the GET arms and an h2lean sink server for the POST arm,
    fail=0 everywhere, the POST arm verified to do the same work — 1024.0 octets/req served
    on every arm): GET 0 B — node 9.037±0.185, lean 3.029±0.249, ee 2.629±0.114 (ee/lean
    ×0.868, node/lean ×2.983); GET 16 KiB — 17.243±0.259 / 9.290±1.388 / 8.834±0.354
    (×0.951); GET 256 KiB — 104.044±2.779 / 102.322±2.444 / 100.316±2.058 (×0.980);
    POST 1 KiB up — 9.142±0.332 / 3.539±0.154 / 3.341±0.125 (×0.944). A second full run
    with the vehicle one revision earlier (before the teardown fixes and `setEncoding`,
    which touch destroy paths and one branch, nothing on the delivery hot path) measured
    ×0.861 / ×0.949 / ×0.968 / ×0.935 — every ratio inside the two runs' spreads. So the
    base-class share the first gate could not see: −0.400 µs/req at 0 B (−13%, ~+15% RPS at
    the same CPU — not the ~+48% the raw µs arithmetic promised, which priced the whole
    EventEmitter-vs-Duplex gap as recoverable and converted linearly), −0.46 µs at 16 KiB,
    −2.0 µs at 256 KiB, −0.20 µs at POST — the win decays with body size as the socket-read
    batch, HPACK decode and framing that drive `cpuPerReq` (item 30) take over. Every case
    improved and none regressed, yet the route stays closed for shipping: the vehicle skips
    exactly the surface the contract prices back (item 42's own micro: `for await` +13–22 µs
    and `pipe` +3.9–5.9 µs per chunk, plus the consumer backpressure no wire window
    provides), and a production-grade reimplementation of node's Duplex that re-adds them
    would give back more than a bounded 2–13% CPU spread on the flowing path justifies. The
    first gate's "the delivery path buys ~0" was the artifact; the honest statement is that
    the delivery path buys ~0 and the base class buys 2–13%, and both are smaller than the
    surface cost.
    The route was then taken anyway, with the surface cost paid rather than skipped: the
    vehicle's simplifications were eliminated one by one in a production rewrite of
    `lib/client-stream.js` onto the server's Stream shape (`extends Stream`, hand-written
    halves — the server's option A), carrying the whole measured surface: `read()` at node's
    fromList semantics with the empty-decode-to-null rule, the async iterator and the helper
    set, `pipe()` over `Stream.prototype.pipe` with unpipe tracking, `setEncoding`/
    `setDefaultEncoding` at the delivery sites, node's destroy derivation (`destroy()` runs
    its body inline the way internal/streams/destroy.js's constructed branch does, the
    error/close pair lands one nextTick behind, and the destroyer's AbortError invention on
    a not-finished readable turns a break into RST CANCEL with `error:ABORT_ERR`), the eos
    semantics at iterator start (the tracked error first, then premature close), and
    node's endReadableNT suppression of a queued 'end' behind an errored teardown
    (readable.js:2145, the kErrored mask). `test/client/client-stream-surface.test.js` pins
    the surface differentially — the same scenario on both stacks in one process, node's
    measured transcripts are the expectations. The shipped gate
    (`bench/client/shipped-gate.js`, the ee gate's fixtures and child with the ee arm gone,
    one session, conn=8 × streams=64, load 3600 ms, 3 rounds ABBA, medians µs/req, fail=0
    everywhere, the POST arm verified at 1023.9 uploaded octets/req on both arms) measures
    node/lean ×3.430 (0 B: node 9.157±0.132, lean 2.670±0.075), ×1.908 (16 KiB: 17.579±0.231
    / 9.215±0.341), ×1.018 (256 KiB: 104.168±1.930 / 102.356±3.037), ×2.628 (POST 1 KiB up:
    9.310±0.551 / 3.542±0.188). Against the vehicle's ceiling the shipped client lands at
    the ee numbers on 0 B (2.670 vs the vehicle's 2.629 µs/req) and at the Duplex's own
    numbers on the body cases (9.215 vs 9.290, 102.356 vs 102.322, 3.542 vs 3.539) — the
    rewrite bought the base-class win where it acts and gave nothing back where the payload
    work dominates.

43. **The Duplex-shim series costs untouched flows ≤2% (one case 3.4%) and made the upload
    matrix cases 3–14× faster — the item-41 decision holds end-to-end, not just in the micro.**
    The gate AGENTS.md §7 demands: the paired `GC=1 sh bench/matrix.sh` run against a detached
    worktree of the pre-shim tree (`1efa213`'s parent), ABBA layout (B/A/A/B per round, plus a
    repeat of each), 3 rounds = 6 samples per arm per case, both arms in one session. Medians
    `cpuPerReq` pre → post: GET/`stream` 1.21 → 1.23 µs (+1.7%), GET/compat 5.50 → 5.58 (+1.4%),
    TLS/`stream` 1.33 → 1.35 (+1.1%), down32k 7.00 → 7.24 (+3.4% — the sample ranges 6.96–7.13 vs
    7.14–7.29 do not overlap, so it is a real cost of ~0.24 µs, the series' one measured loss),
    down256k 35.75 → 35.36 (−1.1%). The native arms drifted −0.1…−0.6% across the whole sequence,
    so the session was clean. Uploads: up32k 20.09 → 6.25 (×3.2), up128k 90.55 → 6.27 (×14.4),
    TLS up32k 46.92 → 5.17 (×9.1), every A sample and B sample clustering tight around those
    medians. The win was verified to be the same work (§7's READBODY rule) two ways: a fixed-count
    h2load run (20 000 × 131 072 B, the bench's `resume()` shape with `'end'` as the witness)
    fired `end` 20 000/20 000 on BOTH trees — `end` only becomes observable after every octet has
    been consumed and credited — and the single-stream wire is at parity (2 vs 3 stream
    WINDOW_UPDATEs, 2 vs 2 connection-level per 128 KiB upload). Attribution stays at the level
    the evidence supports: it is NOT a frame-count change on one stream; under 2 048 concurrent
    bodies the pre-shim arm's residual CPU sits in the socket-write path (same-process CPU
    profile: `writeBuffer` ~a third of busy time vs negligible after) while the post-shim arm
    is 6× faster at the identical fixed load — i.e. the consumption pacing under concurrency
    changed, and the only path the series touched there is the read()/push() rebuild's flowing
    discard with origin-aware credit. `bench/micro/duplex-surface-cost.js` prices the surface at
    the granularity where it acts (300 B upload, same-process loopback, 3 rounds, µs/req wall):
    h2lean 36.1–40.2 across all five consumer shapes — `'data'`, pull, `for await`,
    `iterator()`, `toArray()` — against node's 53.7–59.3; the iterator-family shapes sit within
    ~2 µs of the event shape. Item 42's 13–22 µs `for await` price is per chunk pushed, not per
    request, which is why a one-chunk body does not show it. So the shim surface is free when
    untouched (within 1–2% on GET/compat/TLS), priced at ~0.24 µs on the 32 KB download case,
    and the async-iteration operators cost per chunk delivered.

44. **The compat `wantTrailers` machinery was the whole 0.5.0 regression; staging the
    empty-response END_STREAM inside the read batch claws back ~10% of the arm.** When the
    (req,res) layer grew node's always-on trailer machinery (every response asks for
    trailers and answers with what it recorded), the compat showcase arm fell from ~2.85 to
    ~5.94 µs/req. Attribution by difference on measurement-only patches (never shipped):
    bypassing the whole machinery (`_waitForTrailers = false` at end) lands at 2.94–2.96 —
    the pre-machinery floor, so the machinery IS the regression, not a side effect of the
    release's other changes; the profiles show how it dominates — the tick defers the
    END_STREAM frame past the socket-read drain, the deferred close then lands in the next
    turn, and at showcase concurrency the loop goes CPU-bound (86–88% busy against ~44% for
    the pre-machinery tree), inflating GC and writeBuffer across the board. The layer split
    at the granularity the patches act: the empty-map `hdr.block()` call plus the per-finish
    closure ~0.25 µs (removed in place: sendTrailers() skips `block()` for an empty map —
    nothing in it can fail validation — and `_scheduleFinish` ticks a named function);
    the guards plus node's `Object.assign` trailer copy ~0.55 µs (kept — node checks and
    records the same way); the deferred wire ~2.35 µs (the frame staged from the tick
    drain instead of the read batch, plus the microtask flush and the deferred close).
    The shipped change takes only the deferred wire: compat `end()` with no trailers
    recorded stages DATA/END_STREAM synchronously (`endWithStagedEnd`) while keeping
    `_waitForTrailers` set, so the tick still fires 'wantTrailers' and the close machinery
    still runs from it — only which socket batch the frame leaves in changes. sendTrailers
    sees `_esStaged` and skips the second staging; a trailer added in the same turn as
    `end()` recalls the staged frame (`_cutStagedES`, the stage-form cut of the pushStream
    mechanism) — node withholds END_STREAM until the tick and its `setTrailer` has no
    end() guard, so that shape must keep working. Excluded from the fast path: a body
    parked on window credit (the staged frame would outrun the queued DATA), a refused
    block, and any recorded trailer. Paired ABBA against the pre-change tree, 3 rounds, one
    session: compat 5.94/5.96/5.99 → 5.31/5.33/5.34 µs/req (medians 5.96 → 5.33), stream
    1.49–1.54 → 1.49–1.54 (neutral); node's arms in the same session: compat 10.45, stream
    7.41 — the compat ratio moves 0.57× → 0.51×. Parity is pinned, not asserted: the wire
    probes (empty, body, trailers, 100-continue) are frame-identical to node v26.12.1, the
    same-turn and later-turn `addTrailers` shapes are differential tests now
    (test/compat.test.js), and the peer-reset 'aborted' rule survives because
    `endWithStagedEnd` sets `_ending` the way `end()` does. What remains over the
    no-events floor (~2.4 µs) buys the event path itself — the wantTrailers tick, 'finish',
    the deferred close — which node parity requires; the next candidate layer (the guards
    and the copy) is node's own shape, and closing it would mean diverging, not optimizing.

45. **The stream arm's 0.5.0 regression is 0.9.0's per-request `finish` tick; fusing it
    into the close-delivery tick the same call already schedules claws back ~0.03 µs/req.**
    The `h2lean (stream)` showcase arm sat at 1.45–1.48 µs/req against the tree just before
    the 0.5.0 release (1.36–1.40) — ~8%, ten times the ≤2% item 43 had measured for the
    Duplex-shim series on the matrix. Attribution, all in one session per probe (absolute
    cpuPerReq drifts between sessions — the 0.5.0 anchor reads 1.33 in one window and 1.43 in
    another, so a cross-batch comparison is worth nothing): a five-tree round-robin (0.5.0,
    the pre-release tree, and three trees of the 0.5.0..0.9.0 span) put the step inside that
    span, not at its tail; the first pin, the commit that moved PUSH_PROMISE in front of the
    parent's END_STREAM, then FAILED the only probe that decides — its own parent against
    itself, paired back-to-back, 4 rounds: 1.47/1.48 vs 1.48/1.47, no step — the earlier
    "+0.10" was the batch the candidate happened to run in. Continuing the bisection through
    the span: the midpoint and everything up to the sensitiveHeaders pair measured clean, and
    the commit that implemented respondWithFD and the writable finish pair was guilty in every
    round (1.45–1.50 against the same-batch 1.36–1.41 floor), the two commits after it at its
    level — one commit, the `finish` pair. The mechanism is
    not the file paths (cold): `_endLocalSide` now calls `_scheduleFinish()` whenever every
    octet was accepted, and the body=0 GET shape lands exactly there — one extra
    `process.nextTick` + TickObject per request, since node's Writable semantics demand that
    'finish' and the `writableFinished` flip ride a tick ahead of the close events. A
    measurement-only bypass of that call (never shipped) lands at 1.39–1.44 against the
    floor's 1.35–1.41 and the unpatched 1.45–1.48: the tick is ~0.05 µs/req of the gap.
    The shipped change removes the tick, not the finish: when the same `_endLocalSide` call
    goes on to schedule a close-delivery tick — the graceful both-halves close, no trailers
    asked for, remote half already ended — the finish work rides at the HEAD of that tick
    (`_finishFuse`) instead of paying one of its own. The position is the same one finishNT
    had: the same drain, the same callback order (finish → end → close), and it runs before
    anything that tick flips — the session drop and `_closeDelivered` — so a 'finish'
    handler still sees the session and the same-turn `pushStream` window node keeps. The two
    shapes that must keep their own tick keep it: `_waitForTrailers` (node's measured order
    is 'finish' before 'wantTrailers') and the auto-close (finish's tick must precede
    `autoCloseNT`'s setImmediate, which is what node defers the RST off). A `_destroy` in
    the same turn as the fused `end()` replaces the consuming tick, so `_destroy` hands the
    finish back its own nextTick before scheduling its close ticks — not the hot path, and
    it preserves both the drain position and the post-destroy session view a finishNT
    scheduled at end() had. Paired in one session, 6 rotating rounds, floor/pre/fused:
    floor 1.38–1.43, pre 1.45–1.51, fused 1.41–1.46 — ~0.03 µs/req (≈2%) recovered of the
    ~0.05 the tick costs. The rest of what is left of the gap is NOT the finish path: the
    full bypass sits ~0.025 above the floor too, so that part lives in other changes of the
    0.5.0..0.9.0 span at or below the single-commit probe's noise floor and would need
    a per-commit re-measurement to name. The compat arm does not change (paired 4 rounds,
    one session: 5.26–5.50 vs 5.26–5.50 — its shape asks for trailers, so it keeps its own
    tick). Parity is the suite's, not a new claim: test/event-order.test.js, the both-shape
    upstream/respond-with-fd-finish.test.js (clean send: finish, then close with
    writableFinished true; abort: close alone with writableFinished false), test/pipe-parity
    and the push suites pass unmodified on node 22/24/26, and the fuse is anchored nowhere
    in tools/mutate-guards.js because it guards nothing — 87 anchors, bad=0.

46. **The compat `finish` fuse was measured and rejected; `bench/micro/tick-cost.js`
   prices what one tick is.** The stream-side fuse of item 45 cannot be repeated for
   the compat shape: its `end()` schedules the wantTrailers tick (compat always asks
   for trailers), so the finish work could in principle ride at that tick's head
   instead of paying a tick of its own. Implemented with the same head-consumption
   discipline (flag set in `_endLocalSide`, consumed before `_trailersReady` and the
   `wantTrailers` emit so node's measured order -- 'finish' precedes 'wantTrailers' --
   holds), parity green, but paired ABBA never paid for it. The first reading --
   +0.15 to +0.26 µs/req in 11 of 11 rounds -- was machine-load contamination: the
   server reported ~110% busy through those sessions, the oversubscription inflating
   the fused arm's cost far past what one TickObject could explain. On a machine
   serving nothing else, the same paired session reads pre 5.36--5.65 vs fused
   5.42--5.61 over 10 rounds with the arm order alternated both ways: +0.04 µs/req on
   average, 8 of 10 rounds in favor of the unfused tree, against the -0.03..-0.05 the
   removed TickObject should have bought. `--cpu-prof` on both trees shows no
   localized cost: the tick machinery itself shrinks exactly as predicted
   (pushAsyncContext+popAsyncContext ~73 -> ~53 ns/req) while the rest of the compat
   table wiggles a few ns/req with no sign -- a V8 optimization-state effect the
   profiler cannot attribute, not a mechanism. Verdict: the separate finish tick
   stays; the diff is recorded as the negative arm of item 45. The microbench written
   for the question prices the parts in isolation, 2 rounds on a quiet machine: a
   plain call 1--5 ns; one `process.nextTick` entry (schedule + TickObject + async
   context + drain slot) 88--113 ns; one entry whose body calls the work N times
   amortizes to ~2 ns/op -- the batch-many-callbacks-into-one-tick idea works
   mechanically and is exactly what the fuses do; `queueMicrotask` is 51--68 ns but
   fires in the wrong phase for event parity; `setImmediate` is 144--221 ns and also
   the wrong phase, so the standard advice against `nextTick` does not apply where
   event order is the contract. The isolated ~0.1 µs entry and the server-paired
   ~0.03--0.05 µs per fused tick measure different drain contexts; both are reported
   rather than reconciled.

47. **The batched tick pump (`lib/fast-tick.js`, `batchNextTick: true`) removes the
   per-request scheduler entry on the stream path; the default stays node's own
   `process.nextTick`.** The pump is one module instance for the whole process: every
   deferred callback a session schedules lands in a flat stride-2 `[fn, arg]` array and
   ONE real `process.nextTick` -- the pump -- drains the generation, so a busy server pays
   the scheduler entry (item 46's 88--113 ns isolated, ~0.03--0.05 µs server-paired
   marginal) once per event-loop turn instead of once per deferred callback. The double
   buffer reproduces node's tail-of-the-queue semantics: a callback scheduled while the
   pump drains lands in the next generation, and the next pump is queued at the FIRST
   re-entrant push -- which is why test/event-order.test.js and the whole suite pass
   under the pump (`H2LEAN_BATCH_TICKS=1` fills in for an undefined option, so the gate
   runs the tree either way). What the pump cannot reproduce, and the option documents,
   is the position of a FOREIGN tick (the application's own `process.nextTick` from
   inside an event handler) between two of ours -- node interleaves per entry, a pump
   generation runs as one queue entry -- and async-context propagation into the deferred
   callbacks (they run in the pump's context, not the schedule-time context, so an
   application reading AsyncLocalStorage there needs the default mode). An exception
   inside the pump drops the failed pair and carries the callbacks after it into the next
   generation; measured on the running binary, an exception escaping a tick aborts that
   turn's drain and the leftover ticks run at the next tick phase only if the event loop
   gets there (a pending tick queue alone does not start a turn, and without an
   uncaughtException handler the process dies), so the pump reproduces exactly that
   shape. Paired ABBA, same tree, showcase arms, cpuPerReq, both arm orders: stream arm
   body=0 native 1.20--1.24 vs pump 1.15--1.20 µs/req over 8 rounds -- -0.046 µs/req
   (-3.8%), 8 of 8 rounds; stream upload 32 KiB native 6.03--6.22 vs pump 5.96--6.10 over
   6 rounds -- -0.06 µs/req (~1%), 6 of 6 rounds; compat arm body=0 -- no gain: at the
   saturated shape (server busy 111--115%) native 5.49--5.64 vs pump 5.54--5.70 over 8
   rounds and a re-run at reduced client concurrency native 5.68--5.75 vs pump
   5.70--5.76, both spreads straddling zero (rps moves ~+2% toward the pump without a
   cpuPerReq counterpart). The stream arm pays one tick per request and recovers the
   item-46 marginal; the compat arm pays several, but at its saturation the saving is
   inside the noise band, so the pump ships as an option, not as a default.
   The queue and call shape of the schedule path is its own microbench
   (bench/micro/tick-queue-shape.js): the trim-after-drain array the pump first
   shipped (`length = 0`, item 38's re-grow trap) measured 27 ns/schedule against 12
   for a cursor write into a preallocated store at the 2-entries-per-turn size a quiet
   connection produces (re-run across sessions: 23 against 10), the class method layer
   over the flat cursor is free, and the literal FlatList API (one push() per item) is
   slower than the pair write at every size while its setImmediate shrink would rebuild
   a store that can already hold the next generation's entries -- so the pump keeps the
   cursor technique in its own class rather than requiring lib/flat-list.js. A raw
   call-shape probe prices a bound scheduler wrapper at ~7 ns/call against ~5 for a
   constructor closure (one call frame instead of two), so the scheduler is the
   closure. Server-level the shape change is within noise: paired rounds of the class
   tree against the shipped flat pump, both under the pump, one session, both arm
   orders -- stream body=0 mean -0.009 µs/req (median 0.00), upload 32 KiB mean 0.00
   (median -0.02), compat mean -0.06 µs/req at the saturated shape (median -0.03, one
   outlier round -0.34) -- the micro gain acts at the schedule path and does not
   surface at server busy 74%+. The pump's own paired win re-measured on the class
   tree against native, clean arms, one session: stream body=0 native 1.36--1.44 vs
   pump 1.29--1.33 µs/req, -0.095, 8 of 8 rounds; upload 32 KiB native 6.58--6.72 vs
   pump 6.45--6.55, -0.13, 8 of 8; compat at the saturated shape mean -0.018 median
   -0.035, straddling zero as before.

48. **The client's response and trailer objects are built at the first read, not at
   frame decode** (`lib/client-stream.js` getters over stored field lists; node keeps no
   response object on the stream at all -- core.js `emitStreamEvent` passes it through
   the events only -- so this closes the one per-response allocation h2lean had that
   node does not). The decode path stops at the field list: `_refuseHeaders` has vouched
   for it, `:status` is scanned off it for the 421 bookkeeping, and
   `ClientHttp2Stream` stores `_respFields`/`_trailerFields` beside a count and the
   sensitive flag. The object comes into being when a listener argument is emitted or
   the getter is read, whichever first, and is then cached on the stream -- identity is
   build-once, exactly what the eager path gave. A `listenerCount === 0` check gates
   the emit, the same called-not-subscribed rule the compat layer runs on; the 'push'
   argument on the session is built only when a `'stream'` listener exists, and a 1xx
   stays eager because `additionalHeaders` holds objects by contract. The field list
   the stream stores must outlive the decode -- the shape cache's scratch backing
   array is cleared in place by the next one -- so the cache-miss path copies the
   slice for the stream; on a shape hit the cache's own stable slice serves it and no
   extra copy is made. The getter also takes `responseHeaders`/`trailers` off
   `Object.keys(stream)` (prototype accessors now), which is closer to node, where they
   are not properties at all. Cost of the eager build, isolated
   (bench/micro/hdr-object-cost.js, `_toObject` + `neverNames` over a 6-field response
   list): 152 ns, of which the shape-hit lookup (hash + Map.get + block equals) is
   40 and `neverNames` 5. End to end, a constant-object probe (a monkeypatched
   `_toObject` returning a frozen singleton) bounds the win: -0.44 µs/req at body=0,
   6 of 6 paired rounds of the client harness. The shipped change, paired ABBA of the
   head tree against this one, cpuPerReq inside the client, both arm orders, 4+4:
   body=0 head 3.58--3.79 vs lazy 3.44--3.51 µs/req, mean -0.195, 8 of 8 pairs; 16 KiB
   head 11.45--12.11 vs lazy 11.21--11.81, mean -0.356, median -0.272, 7 of 8 pairs
   (one pair +0.15, inside the head arm's own spread). The real change recovers less
   than the bound because the lazy path still copies the field slice on a shape miss
   and pays the listener checks; the relative share shrinks with body size as the
   memcpy work grows around it.

49. **The compat request object is built at the first read, not at frame decode**
   (`lib/compat.js` `_materialize` over the field list the stream carries; node has
   nothing to port here on the stream path -- its request object is built
   unconditionally in `onSessionHeaders`, internal/http2/core.js:382, before the accept
   branch runs -- the lazy surface is h2lean's own compat instantiations). The accept
   path stops at the field list when no 'stream' listener exists: the stable slice
   travels on the stream (`_reqFields`; the shape cache's scratch backing array is
   cleared in place by the next decode, so the slice is the copy that survives), one
   walk collects `:method`, `:path` and `content-length` -- first copy of a repeated
   field, the way the single-value field lands in the object -- and `Http2ServerRequest`
   stores the list plus those three values. The object comes into being at the first
   `headers`/`rawHeaders`/getter/setter access and is then cached on the stream
   (build-once identity, as the eager path gave). `method`/`url` read the scanned
   values before the object exists and the object after, so a `set method`/`set url`
   write shows through every getter exactly as when the object was already there;
   `rawHeaders` slices an own memoized copy, because the list is also the build's
   source and an application mutation of `rawHeaders` must not corrupt it. Delivery
   turns on who is listening, not on whether an object was built -- shareHeaders builds
   the frozen shared object for a listenerless session too, and emitting into a
   listenerless session would drop the request the compat callback was meant to get.
   A session with 'stream' listeners keeps the eager object for the emit, and compat
   rides the server's 'stream' event behind the bridge -- the listener order node has,
   since node subscribes `onServerStream` on the server (core.js setupCompat) -- and
   arming the first 'stream' listener moves the sessions that were in direct delivery
   onto that chain, so the order is node's however the two registrations interleave.
   The arming itself is node's own mechanism: a `newListener` hook, which also makes
   `once()` count where the wrapped-`on` shape did not. End to end, paired ABBA of the
   showcase compat arm (the handler reads nothing from the request), head tree against
   this one, cpuPerReq inside the server, both arm orders, 4+4 rounds: body=0
   5.38--5.46 vs 5.21--5.25 µs/req, mean -0.195, 4 of 4 pairs; 16 KiB 8.30--8.65 vs
   8.17--8.44, mean -0.25, 4 of 4 pairs. The stream arm is the guard: its object is
   still built for the emit, and the scanned values become property reads off the
   object it was going to build anyway -- 1.37 vs 1.38 µs/req, inside each arm's own
   spread. shareHeaders keeps its eager frozen shared object (hits cost no build; the
   frozen contract is the point of the option).
50. **Bounded Set caches of the already-validated inbound strings replace the regex
   walk at accept time** (`lib/session.js` `VALID_METHODS` / `VALID_SCHEMES` /
   `VALID_AUTHORITIES` / `VALID_INBOUND_NAMES` over `_requestProblem`) — item 7's trade
   moved from the outbound name check to the inbound one, where it is worth more because
   the inbound walk runs two regexes per clean field name instead of one. Measured per
   step on these call shapes, identical call shape on both arms, 2M calls/arm, three
   runs, run-to-run spread ≤1.2 ns (`bench/micro/inbound-validate.js`): the name pair
   `HAS_UPPER` + `NAME_LOWER_RE` 34.2–34.4 against 6.6–8.2 ns cached (~27 ns per field
   line — the step that decides the item); `AUTHORITY_RE` 23.4–23.5 against 6.4–6.5
   (~17 per line) and 59.4–60.7 against 4.85–4.89 on a long authority (~55), because the
   regex scales with the string's length and the hash does not; `SCHEME_RE` 17.5–17.7
   against 6.1–6.4; `TOKEN_RE` 14.9–15.1 against 6.7–7.1. The whole walk — three pseudo
   values, ten field names and one content-length — 377–384 against 69–74 ns.
   Two bounds are load-bearing, and neither is a copy of `VALID_NAMES`' situation.
   These sets are fed by the **peer**: a header block may carry a legal ~100 KiB
   authority that passes `AUTHORITY_RE`, and with a never-evict bound the first 1024
   such strings would be retained for the life of the process. Only strings of at most
   `VALID_VALUE_MAX_LEN` = 512 octets are remembered, which caps the four sets together
   near 2 MiB; a longer string validates and pays the regex every time (the long-value
   arm is what prices that). And only a string that **passed** its predicate enters a
   set — that is what makes a pure-predicate cache safe without an epoch or any
   invalidation, and it is also why the inbound names need their own set rather than
   `VALID_NAMES`, whose predicate accepts upper case: here an upper-case name refuses
   the stream while an illegal-character name costs only the field, and the two actions
   stay at the call sites.
   Rejected with its number: caching `content-length`. Steady repeated sizes looked like
   every other step (15.9–16.1 against 6.3–6.5 ns), but a body size is workload-shaped
   and does not repeat — with rotating sizes the cached arm costs 98.1–98.2 ns against
   33.0–33.4 for `NUM_RE` alone, and it spends the 1024 entries on strings that never
   recur. `NUM_RE` stays bare at the call site.
   The adversarial shape costs what item 7 recorded and is accepted for the same reason:
   a peer that never repeats a string pays hash-miss plus regex forever (method 141–144
   against 43.9–44.5 ns; name 196–200 against 58.1–58.5), and because the bound is
   never-evict such a peer can also fill the sets on the way, leaving later legitimate
   traffic permanently on that path — a bounded ~1.3× on the validation walk, inflicted
   by any anonymous client, which is the same trade `VALID_NAMES` already carries
   (`AGENTS.md` §8). Pinned by `test/request-validation.test.js` ("gives the same
   verdict from the cache as from the regex", "stay correct past their bound"): a cached
   string cannot mask a new bad one, a refused or dropped shape is never remembered, and
   past the entry bound and past the length cap the verdicts are exactly the ones the
   regexes give.
51. **The shape cache keeps FNV-1a because of the size it actually hashes: 7 octets.**
   The cache's hash runs on every request's HEADERS block, hit or miss (`_shapeSlot`),
   and what arrives is the *compressed* block — a repeated shape is HPACK indexed field
   lines, which measured **7 octets whole** (1999 of 2000 requests, the first request of
   the shape 43; `tools/probe-shape-sizes.js` wraps `_shapeSlot` on a live session under
   a `node:http2` client). That is below the size where the alternatives start winning:
   `bench/micro/hash32.js` measures the incumbent against MurmurHash3 x86 32 and
   xxHash32 in the two shapes a swap would have to serve — whole (the session's header
   buffer, offset 0, aligned) and pieces (a read-split block hashed over the views; the
   whole and pieces hashes must agree for the same octets, or one shape occupies two
   cache slots). At the acting size, whole: FNV 8.6–8.9 ns, xxh 9.8, murmur 35–36 (its
   aligned arm builds a `Uint32Array` view per call); ≤4 octets the two leaders tie at
   6–8 ns. xxh's published advantage appears only at ≥32 octets (20.8 against 34.0) and
   from 64 doubles it (34.0 against 62.2) — sizes that are the **miss** path, where the
   hash is noise beside the ~380 ns walk item 50 replaced. On pieces FNV wins at every
   acting size (7 octets: 17.7–18.7 against murmur 29.6–31.8, xxh 26.3–29.3 — the
   incremental xxh pays a 16-octet staging buffer, murmur carries a <4-byte tail state
   across piece boundaries). Correctness is not a factor — the hit branch byte-compares,
   so any 32-bit hash is equally safe. Re-run the comparison if a workload appears whose
   repeated shapes hash ≥16 octets (a shape whose block outgrows the HPACK dynamic table
   re-encodes literals and grows the block): that crossover, not a law, is what this
   item rests on.
52. **Reusing stream instances through a pool + `_reset()` measures at parity with
   constructing them — rejected.** The proposal: park spent `Http2Stream` /
   `ClientHttp2Stream` instances in a WeakRef pool at `_streams.delete` and rebuild a
   reclaimed one at the accept path instead of running `new Http2Stream(session, sid)`.
   The idea is dead on three measurements and one hazard:
   - **The reset ceiling is the constructor.** A `_reset()` cannot re-run `super()`:
     node's Stream base builds `_readableState`/`_writableState`, which are not
     exported and hold the inbound buffer lists — reusing one across requests hands
     stream N's parked octets to stream N+1. The best faithful reset therefore
     allocates a throwaway base per reuse and copies the two state objects, then
     rewrites the ~45 own fields. Measured against the real constructor, identical
     call shapes, ABBA ×4 (`bench/micro/stream-construct.js`, node v26.12.1,
     3M ops/arm): reset 37.2–41.4 ns against ctor 37.5–42.6 — parity in every round;
     `new Stream()` alone is 21.3–24.3, so h2lean's own field list is ~16 ns of a ~40 ns
     construction. The pool lookup (WeakRef deref + validity check) would only add.
   - **GC halves only because the outer shell is skipped** — ctor 1019/509 collections
     over 3M ops against reset 488/242 (two rounds each way; absolute counts move with
     the heap, the ≈2:1 ratio holds in each round pair). At the request level the
     component is ~40 ns against 2.67 µs/req on the 0 B case — ~1.5% — so even the
     GC-only win is inside the matrix's drift.
   - **Identity bleed is app-visible.** A WeakRef pool derefs instances the
     application may still hold (listener closures, a stream kept in a map); reusing
     one mutates fields under a live object. node never does that — every open site
     constructs a fresh stream (core.js:396 server accept, :420 client push, :1902
     client request, :3037 server push) — and surface-level parity forbids inventing
     the behavior.
   - **The field list is a maintenance trap.** Beyond the constructor's ~45 fields the
     stream grows lazy state (`_flowing`, `_dataRead`, `_decoder`,
     `_resumeScheduled`, ...); every later field added to either class must be added
     to the reset too, and one miss is a cross-request state leak of exactly the class
     SECURITY.md exists for. Inlining node's state construction to dodge the throwaway
     base duplicates internal/streams for a ~20 ns ceiling.
   Re-open only with a profile that shows construction as a visible fraction of
   cpuPerReq — nothing measured so far does.
53. **Pre-shaping the header object — declare every key, then fill — measures
   slower than the one-pass build. Rejected.** The reasoning behind the idea holds
   for an object whose shape is reused: a store to an existing property skips the
   transition lookup. On a fresh object per request it does not hold — the "first
   write" happens exactly once either way, and the pre-declaration round turns it
   into two writes (one with the `null` marker, one with the value) plus a second
   full pass of name lookups. Measured against the real
   `ClientHttp2Session.prototype._toObject`, builders verified to agree on values,
   key order and the sensitive list, ABBA ×4, 5M calls/arm
   (`bench/micro/hdr-object-preshape.js`, node v26.12.1): the 6-field static
   response 153.4–159.8 one-pass against 203.8–209.9 ns two-pass, the 8-field GET
   188.8–195.2 against 249.1–259.9, the 10-field POST with a repeated cookie
   214.0–240.3 against 283.3–287.5 — the two-pass arm loses every case in every
   round, by ~50–70 ns. The `null` marker itself is safe (field values are strings,
   `:status` a number), so the verdict is purely the extra pass: nothing to reuse
   the shape against. An object retained across requests and refilled would change
   the arithmetic — and would hand stream N's keys to stream N+1, the same
   identity-bleed class item 52 rejects.
54. **The client h2c read path through net.Socket's `onread` option — the real
   socket-layer win does not compose into cpuPerReq. Rejected.** The idea: since
   node v12 a Socket may be constructed with `onread`, which installs a user
   buffer at the C++ handle and calls the callback INSTEAD of building a
   FastBuffer and pushing it — the whole push → addChunk → 'data' emit machinery
   is skipped, and node:http2 consumes its reads inside nghttp2's handle and
   never pays that machinery. The facts that scope it, read out of the bundled
   net.js and internal/stream_base_commons.js: `onread` is a Socket
   **constructor** option applied once at `initSocketHandle` — it cannot be
   retrofitted onto an accepted socket, and the server's `onconnection` builds
   sockets with a fixed option list while the buffer symbols are module-private,
   so the server side is unreachable through any public path; the scope is
   h2lean's own h2c socket in `connect()` only.
   The raw layer measured (`bench/micro/onread-socket.js`, loopback TCP, ABBA
   ×4, identical writer, node v26.12.1): the fixed-buffer onread arm moves
   128 MiB in 19.8–23.6 ms against the 'data' arm's 36.7–38.9 at 16 KiB writes —
   ~40% under per delivery, 0.17–0.20 against 0.29–0.31 ms/MiB — and 38.2–41.8
   against 43.3–47.7 per 64 MiB at 1.4 KiB writes (0.58–0.64 against
   0.66–0.75 ms/MiB). The buffer-as-function arm (a fresh `allocUnsafe` per
   read, the shape that would spare h2lean the copy-out) lands **at parity with
   'data'** — and that parity is what pins WHERE the saving lives: it pays the
   same allocation 'data' pays and still loses nothing to push machinery, so
   the machinery measures as ≈ nothing at these sizes and the whole delta is
   the skipped per-read backing allocation. What node allocates per read is
   measured against the reference binary, not recalled: the 'data' backing is
   sized to the octets AVAILABLE at the read event, capped at 65536 — a
   100-octet delivery carries an exactly-100 backing, 8192 available → 8192, a
   full-buffer 65068-octet delivery still carries 65536 — fresh every delivery,
   never shared, never pooled. The micro's 40% is that allocation at the
   streaming shape (socket buffer full → 64 KiB backings: malloc plus
   first-touch faults plus GC churn); a small response's read allocates a few
   hundred octets and is already cheap, which is why the gate's header-only
   cases (GET 0B, POST-up) measured flat. The viable shape is therefore the
   FIXED buffer, which rewrites octets under anything retained.
   One interpretation trap the bench now prints past: the two granularities do
   not measure the same bottleneck, and absolute ns/delivery is not comparable
   across them — at 1.4 KiB writes every ~64 KiB read implies 45.8 write()
   calls on the writer against 4.0 at 16 KiB, and the writer (identical across
   arms within a case) dominates the clock. The within-case arm deltas stay
   the valid reader-side comparison.
   The prototype wired the option, copied out at every retention point
   (`_ownSlice`) and passed the whole suite — and the shipped gate measured
   **nothing**: three paired runs in one session (conn=8 streams=64 LOAD=5000
   ROUNDS=4; baseline, prototype, prototype again), the node/lean ratios
   straddling the baseline on every case — GET 16KB down ×1.832 baseline
   against ×2.083 and ×1.637 prototype, GET 256KB down ×1.102 against ×1.143
   and ×1.100, GET 0B ×3.377/×3.370/×3.368 and POST 1KB up ×2.529/×2.607/×2.521
   flat as expected. The reason the micro saving does not compose: `'data'`
   semantics promise each delivered chunk is a distinct stable buffer the
   application may hold for the process lifetime, so with a reused user buffer
   every octet that outlives the read batch must be copied — and the one
   retention point that fires on every response body is the DATA hand-over
   (`_onDataFrame`), one exact-size `allocUnsafe` + `memcpy` per response.
   The composed arithmetic, once the allocation is attributed correctly: the
   copy-out re-pays the same exact-size backing allocation the 'data' path
   would have paid for the same octets, and what onread removes instead —
   the push/FastBuffer machinery — measured as ≈ nothing. Net ≈ −push + memcpy
   ≈ +memcpy: nothing to slightly negative, inside the gate's drift, exactly
   what the three runs straddling the baseline show. Header-only batches copy
   zero octets, but their reads allocate a few hundred octets and are already
   cheap, so there is nothing for onread to save there either (POST-up flat).
   Re-open only with a variant that avoids the copy without breaking the
   stability contract — inside net.Socket's `onread` shape none exists
   (buffer-as-function measured at parity above).
   Two facts learned on the way out, for whoever re-opens this: (a) a header
   block may span reads with every frame arriving whole — `_hdrPieces` then
   holds views of two different read chunks (`_appendHdr`), safe today only
   because 'data' chunks are never rewritten; a reused-buffer read path has
   three retention points, not two (DATA hand-over, straddling-frame pieces,
   open header block at `_endBatch`). (b) The old client design that
   accumulated every read into a shared reused buffer and copied out ALL octets
   was removed as slow before any item recorded it — this item is not that
   design's re-litigation: it copies nothing on header-only batches and only
   retained octets otherwise, and still measures even.
55. **Native `buf.copy` vs manual copy loops: the ~21 ns floor is the JS
   validation preamble, and a byte loop only wins below ~50 octets.** Read out
   of the bundled buffer.js first: `Buffer.prototype.copy` runs `copyImpl`
   (an `ArrayBufferIsView` test on each side, three integer normalizations with
   their branches, the start/end range checks) before `_copyActual` hands the
   range to the C++ `_copy` — so the native arm prices as validation + the
   JS→C++ transition per call, and memmove only in its per-octet part.
   Measured (`bench/micro/copy-loop-vs-native.js`, one fixed 64 KiB src/dst,
   identical call shapes, ABBA ×3, node v26.12.1): **copy** 20.2–20.9 ns flat
   to 128 octets, 22.8 at 256, 70 at 4096, 690–940 at 65536 — 0.011–0.017
   ns/octet in the KiB range, ~30× under any JS loop; **byte loop** ~4 ns +
   ~0.34 ns/octet (5.1 at 4, 13.5 at 32, 45 at 128, 181 at 512, 2.7 µs at
   8192) — wins while 0.34·n + 4 < copy, i.e. **up to ~48 octets**, loses from
   64; **word loop** (4 octets/iteration through `Uint32Array` views built
   inside the timed call — the honest shape, since a varying src's view cannot
   be hoisted) never wins: ~55 ns fixed for the two view objects, and 0.125
   ns/octet steady is still 11× above memmove. Run-to-run spread ≤0.7 ns on
   every row except the two largest sizes, where the 64 KiB arms swing 690–940
   with GC. What it prices in the lib: the 9-octet `_fragHdr` straddle
   completions and the 8-octet PING pong would each save ~14 ns from a hand
   loop — both fire on rare shapes (a frame split across reads, a ping
   round-trip), far below matrix resolution; the bulk sites (the outbound
   staging copy, retained-payload copies of item 54's shape) live in the KiB
   range, which is memmove's side of the line by 30×. `buf.copy` stays the
   rule; hand-rolled loops belong only under ~50 octets, and only where the
   shape is hot enough to matter at all.
   The same question at a RETENTION point — where the product is a fresh buffer
   and the fill idiom is one of three (`bench/micro/own-slice-idioms.js`, the
   alloc is inside the timed cost, ABBA ×3): a view `src.subarray(0, n)` ~31–33
   ns flat; `allocUnsafe(n) + src.copy(o, 0, 0, n)` ~55 ns flat to 128 octets;
   `allocUnsafe(n) + o[j] = src[j]` ~39–46 ns at 4–16, ~56 at 32, ~77 at 64. Two
   readings. (1) The view IS cheaper than allocate-and-copy (by the ~24 ns
   allocUnsafe) — but it is not the same operation: it ALIASES the source and
   pins its whole backing, so it is legal only where the source never moves.
   That is exactly the branch the code already takes: h2lean hands `subarray`
   views wherever the chunk is stable (AGENTS.md §5 — DATA slices, header blocks,
   `_ownSlice`'s non-owned branch) and reaches for allocate-and-copy ONLY where
   the buffer must be owned because the app may keep it across a reuse of the
   source (the PING payload `lib/session.js:1931`, the GOAWAY debug data
   `lib/session.js:3361`, both pinned by `test/buffer-lifetime.test.js`, both
   with the choice written in their own comments). On the onread read buffer
   (item 54) a view there would be rewritten by the next read — ownership is the
   whole point, so the view is not an available cheaper option, it is a different
   (wrong) operation. (2) Within the allocate-and-fill path the hand loop beats
   `.copy` below ~32 octets (39–46 against 55 at 8–16, tie at 32, loses from 64)
   — so the 8-octet PING and the small GOAWAY debug could save ~10–16 ns each,
   but both fire once per control frame (a ping round-trip, a session-ending
   GOAWAY), the same cold-shape class as `_fragHdr`, far below matrix resolution.
   Net: `subarray` where a view is legal (already done), allocate-and-copy where an
   owned buffer is required (already done, already priced in the site comments); the
   loop-into-allocUnsafe saving is real at ≤32 octets and this item changed no line.
   Its conclusion about the *hot* path — that the per-request copies are tens of octets
   and so sit in the crossover — was the part that did not survive: the histogram in
   item 56 measured them at 3, 4 and 11 octets, and the dispatcher shipped.

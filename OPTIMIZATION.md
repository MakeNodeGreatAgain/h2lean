# OPTIMIZATION.md — measured performance knowledge of h2lean

Anchor per item is the heading slug: `OPTIMIZATION.md#41-extend-streamduplex-for-server-streams`. One numbered item records one measured claim with benchmark name, number, and noise. `lib/` comments cite item numbers only; when comment and file disagree, re-measure before editing either. New items take the next free number; existing numbers are cited from code and never reassigned.

Acceptance rules: `AGENTS.md` §7. This file records results, not process.

## A. Where CPU actually goes

### 1. Measure server CPU per request, not throughput

`cpuPerReq` is µs/req inside the server process. Untouched native code drifts 8–13% between runs; judge per case and treat same-arm spread wider than the difference as noise. Use paired ABBA with ≥3 rounds and `GC=1 bench/matrix.sh` (`AGENTS.md` §7).

### 2. Profile JS against the native core's blind spot

Subtracting node's profile from h2lean's yields JS stack against the invisible nghttp2 C++ core, so the difference is fiction. Within one implementation, `busy > 100%` means parallel V8 GC threads from allocation churn; a profile taken before a structural fix is invalid after it (`bench/prof-h2.js`, `bench/summarize-profile.js`, `tools/cpuprofile-report.js`).

### 3. Price a component before removing it

Calibrated `process.hrtime.bigint()` wrappers on prototype methods, A/B rounds in one process, subtracting no-op wrapper and nested timers: a heavy-looking abstraction measured ~2.5% CPU while real cost sat in parsing and kernel-read machinery the sampler misses. Never infer syscall count from call count; most calls early-return.

## B. Techniques that earned their place

### 4. Prefer `Object.setPrototypeOf({}, null)` for null-prototype maps

`{ __proto__: null }` and `Object.create(null)` are dictionary-mode; `Object.setPrototypeOf({}, null)` builds in 148 vs 216 ns and reads in 199 vs 350 ns on a real header build (`bench/micro/toobject-real.js`; semantics `bench/micro/nullproto-semantics.js`). An empty map keeps the literal, 20 vs 59 ns (`bench/micro/nullproto-alloc.js`). Peer-driven fast-map risk stays bounded by `AGENTS.md` §8.

### 5. Call compat handlers directly instead of subscribing to EventEmitter events

One direct dispatch instead of ten EventEmitter subscriptions saves 264 ns/request in listener registration alone; calling before the emitter preserves subscription order (`lib/server/compat.js` header).

### 6. Cache the whole encoded header block by object identity

Per-field key lookup plus Map costs ~100 ns each against one cached block plus memcpy ~26 ns/response (`lib/headers.js`). Sound only for `Object.isFrozen()` caller objects; the cache lives per session because HPACK tables are per connection.

### 7. Cache header validation verdicts in bounded `Set`s

`Set.has` validates a field line in 7.4 vs 21.0 ns (`bench/header-validate.js`), bounded at 1024 entries; an adversarial new name costs 122.9 vs 40.9 ns regex-only (`AGENTS.md` §8). Cached sets replace two regexes per clean inbound name, scheme, authority and method: whole walk 377–384 to 69–74 ns (`bench/micro/inbound-validate.js`), only strings ≤512 octets. Caching `content-length` rejected: miss path costs more and adversarial rotation pins memory (`test/request-validation.test.js`).

### 8. Cache name normalisation in a bounded `Map`

A bounded `Map` cache over `trim().toLowerCase()` visits 8.98 vs 19.5 ns/call (`bench/micro/norm-cache.js`); names stay interned, since insertion into a growing Map costs 195 ns for a new name vs 17 ns to normalise.

### 9. Cache volatile header values and invalidate them on a one-shot timer

Cached `Date` string plus one-shot unref'd invalidation timer: 4.4 vs 35.7 ns/response against `Date.now()` compare, one `toUTCString()` per second (`bench/header-validate.js`). `setInterval` is equally fast (4.2 ns) but fires idle and goes stale under a blocked loop. Mirrors node's `utcCache`.

### 10. Use `Set.has` instead of `Array.includes` for bounded membership checks

`Set.has` 9.3 ns vs `Array.includes` 9.7 vs object 11.8 (`bench/header-validate.js`); on 1e6 ops ABBA 7.03 vs 135.41 ns/op for bounded id sets (32/256 ids, `SECURITY.md`). Earlier Array-beats-Set was about append/indexed reads, not lookup.

### 11. Insert HPACK entries on second sighting

First sighting only checks membership; inserting on second sighting costs one warm-up response and reaches node steady state at 5 octets/request (`lib/hpack.js`, `bench/hpack-churn.js`); bounded at 64 names and the reinsert cap. nghttp2's name-based list loses on both axes (item 27).

### 12. Write HPACK literals into the destination buffer

Encoding straight into the destination avoids a temporary buffer: fresh value 1034 to 754 ns (−27%), zero buffers allocated per response; Huffman codes come from the string directly (`bench/micro/hdr-path2.js`, `lib/hpack.js`). Byte copy via destination `.set()` costs 12.2 vs 18.8 ns for 12 octets (`bench/micro/copy-set.js`).

### 13. Case short Latin1 literals inline with a switch

`Buffer.toString` costs ~45 ns per ≤4-octet literal in the decode loop; switching on length (4, then chunks up to 12) cuts 5–8 octets −25%, 9–12 −13%, Huffman 5–8 −15%, long −11% (`bench/micro/probe-latin1-concat.js`, `probe-latin1-block.js`). Wider switch and loop-chunked variants lose (`lib/hpack.js`).

### 14. Reserve HPACK size-update headroom in the block buffer

Reserving headroom instead of concatenating a size update avoids a second allocation and whole-block copy: 350 vs 486 ns for an eight-field block (`bench/micro/probe-sizeupdate.js`).

### 15. Queue owned bodies by reference above a threshold, stage the rest

Owned payload ≥ `BODY_MIN` travels by reference; headers and control frames copy into the per-batch staging buffer. Break-even on a 256 KB response is 4 KB. A reference-only queue loses on small GET/TLS upload; the hybrid keeps GET single-chunk. Invariants: committed buffer never rewritten, one batch in flight, `MAX_OUT_BATCH` bounds the queue (`bench/outstat.js`).

### 16. Write one batch without socket cork/uncork

Cork/uncork through the stream's own buffer adds +5% `cpuPerReq` on GET (`bench/matrix.sh`).

### 17. Read and write frame headers in place into module-level slots

In-place 9-octet header access into module slots avoids one allocation per frame; the read path hands views of the socket chunk, with no assembled copy (`lib/frames.js`, `lib/pieces.js`).

### 18. Copy slices with `allocUnsafe` + `copy` to use Node's buffer pool

`Buffer.from(view)` gets standalone backing; `allocUnsafe` below `poolSize >>> 1` shares node's pool: 92.9 to 53.8 ns at 9 B, 84.6 to 58.4 at 36 B, 87.4 to 64.4 at 180 B (`bench/micro/subarray-copy-bench.js`).

### 19. Track held bytes incrementally instead of rescanning streams

Rescanning every stream per pass is quadratic: 59% of server CPU in per-stream scan at 1 KB download; client credited every open stream at 7.4 µs/req on 256 kB. Both track only streams that took DATA.

### 20. Sample the rapid-reset bucket only when its balance is empty

Sampling only when balance is empty avoids `Date.now()` (32.3 of 37.8 ns per frame branch) since balance only decreases (`bench/rst-cost.js`). Compare arms with identical call shapes.

### 21. Share one FastTimer clock across idle timeouts

One shared 499 ms clock replaces one `setTimeout` per connection (`bench/timers.js`); refresh is the expensive arm. Delays ≥1000 ms ride the clock at ±500 ms, so timing tests stay sub-second (`AGENTS.md` §6).

### 22. Share one frozen headers object across repeating responses

`shareHeaders: true` saves ~200 ns construction per repeating request: −28% CPU on repeating blocks (1.70 to 1.22 µs/req) but +7% on varying traffic; opt-in, default off, breaks node's mutability contract. Earlier −16% did not reproduce on paired ABBA (share 0.98–1.15 vs plain 0.97–1.11 µs/req, inside spread).

### 32. Release flow-control credit in half-window steps

One-frame-per-DATA credit on a 256 kB download cost ~45 µs/req against node: 16 connection WINDOW_UPDATE pairs/response vs ~8 half-window steps the bytes span; cadence read off nghttp2 (`tools/probe-conn-credit.js`).

### 33. Read one-character tests with `charCodeAt` instead of string indexing

`charCodeAt(0)` avoids boxing a one-character string per call; cheaper on match and fall-through (`bench/micro/probe-micro2.js`).

### 34. Cap the outbound batch size

A 256 KiB outbound cap shortened a 256 KB response from two writev calls to one: median 40.4 to 37.6 µs/req (−7%), throughput 23.4–25.5k to 25.9–28.4k req/s, GET unchanged; 128 KiB costs two calls with park/resume. Cost when a peer stops reading: bytes held double from 128 to 256 KiB/session (`SECURITY.md`). Same session against node: 39.63–43.47 to 35.44–38.21 µs/req, deficit gone.

### 35. Write short strings with `charCodeAt` instead of `Buffer#write`

`Buffer#write` has ~16–19 ns fixed cost; direct code-unit stores win to ~16 units (−22% at 4, −13% at 8, level at 16) across representations (`bench/micro/probe-str-write.js`; `bench/micro/probe-hpack-str-enc.js` −13% at 8, wire-identical).

### 36. Validate single-valued fields in the same pass that builds the request

Fusing single-value checks into the request walk removes a `Set` second pass: 451/453 to 399/407 ns per `request()` on eight fields (`bench/micro/req-singles.js`); strict-off arm unchanged. Node also parses in one pass.

### 37. Reuse a per-call scratch array for parity with a one-pass parser

Replacing a per-call `new Set()` with a scratch array on `parse()` is inside noise (431–437 vs 437–446 ns, `bench/micro/parse-singles.js`); kept only as node's shape for `request()`. Rebuilding the never-index list without `.map()`/closure is also inside noise; kept for two fewer allocations.

### 38. Allocate fresh arrays instead of clearing with `length = 0`

Clearing with `length = 0` right-trims the backing store and regrows: clear-then-fill 36 vs 23 ns at k=2, 207 vs 140 ns at k=64, 12.6 vs 11.1 µs at k=4096, with more scavenges (`bench/micro/clear-array.js`). Caller-owned and vendored buffers cannot change.

### 39. Preallocate with a cursor instead of push/clear reuse

A preallocated array plus cursor beats fresh push and clear-refill: 10/22/42 ns at k=4, 124/179/554 at k=64, zero GC (`bench/micro/prealloc.js`). Reusable flat list is a module singleton safe because fill and consume are synchronous (~624 octets/instance); proxy fill rejected (~2100 ns/block).

### 40. Do not raise `poolSize`: pooled slices pin the backing store

Larger `poolSize` buys nothing on the request path and risks retention: 4096-octet alloc-and-drop 306 ns/359 GCs at 8192 vs 104 ns/264 GCs at 32768 (`bench/micro/pool-size.js`); one 100-octet pooled slice pins the whole 8/64 KiB pool via `arrayBuffers`.

### 56. Dispatch copies by length: byte stores below ~32 octets, native `copy` above

Native `copy` has ~20 ns fixed cost and is flat ~20–21 ns to 128 octets; byte stores win to ~48 octets (5.1 ns at 4, 13.5 at 32; `bench/micro/copy-loop-vs-native.js`). `subarray` (31–33 ns) aliases and pins source, so only where source is stable; allocate-and-copy where owned (`bench/micro/own-slice-idioms.js`, `test/buffer-lifetime.test.js`). Native copy at 8 octets 26.0 vs unrolled loop 12.1 ns, crossover ~32; word copy 25.8 and BigInt 65.1 rejected. Bounds are the caller's job. Claim is per call; end-to-end inside ±4% spread.

### 57. Hand the original buffer as the DATA view when the whole body fits one frame

When the first frame takes the whole body, reuse the original buffer instead of slicing per frame: 38.3 to 10.0 ns flat across 8–16384 octets (28.2–28.4 ns saved); genuine slices resume at 16385+ (`bench/micro/data-full-view.js`). One integer compare, free when it cannot fire.

### 58. Keep `Buffer.concat` for large multi-chunk assembly

`allocUnsafe + copyInto` beats `Buffer.concat` only at 4–8 octets/chunk (2×4: 50 vs 64 ns; 8 chunks 87 vs 151 at 4, 125 vs 154 at 8) and loses from 16 (`bench/micro/concat-idioms.js`); both real assembly sites are above 16, so no change.

### 60. Reorder pseudo-headers in place on the request's own field list

Partitioning and ordering on the request's own field list instead of allocating a fresh headers object: 208.0 to 149.0 ns (59 ns saved, disjoint; `bench/micro/order-pseudo-inplace.js`); duplicate pseudo-headers stay dropped, pinned by randomized differential tests. Shared frozen shapes unaffected.

### 92. Release oversized scratch buffers when idle

Per-session scratch grew for the largest Huffman literal and stayed pinned; releasing it when idle rebuilds only on the next large literal, and one shared process-level scratch (decode is synchronous) allocates 0 per decoder (`bench/micro/scratch-probe.js`, `scratch-shared-probe.js`). Decode cost unchanged (~1250 vs ~1244 ns/decode).

### 47. Drain deferred callbacks through one process-wide nextTick pump

Opt-in (`batchNextTick: true` / `H2LEAN_BATCH_TICKS=1`) routes deferred callbacks through one process-wide nextTick pump with a flat cursor store, preserving node's tail-of-queue order and exception handling. Cannot reproduce foreign tick interleaving or AsyncLocalStorage context; default stays node's tick. Schedule micro: 27 vs 12 ns/schedule, scheduler ~7 vs ~5 ns/call (`bench/micro/tick-queue-shape.js`).

Compat-arm addendum, measured later: the option pays on the `(req, res)` layer too, where the compat handlers schedule more deferred work per request than the stream layer. Env-only ABBA (`H2LEAN_BATCH_TICKS`, same code both arms, `bench/h2load.js --api=compat`, one session, 3 rounds × 4 runs, `taskset` pinned): 0 B 5.17 → 4.67 µs/req (−9.6%, spreads disjoint, off min 5.01 > on max 4.82, 6/6 pairs), 16 kB 9.57 → 9.15 (−4.4%, 5/6 pairs, tails overlap). The opt-in status is unchanged — flipping the default is a product decision the interleaving caveats above gate, not a measurement.

### 93. Flatten a write queue into plain array entries to avoid per-write closures and pair arrays

Per-write closures and `[buf, cb]` pair arrays are replaced by flat entries: closure removal alone is inside noise; pair-array removal cut GC time 216–305 to 67–104 ms per 6 s and GC count 145–217 to 110–158, 20/20 runs. No CPU claim; the win is garbage not produced at many-writes-per-request shapes (`test/client/client-backpressure-callbacks.test.js`).

### 94. Decode split Huffman blocks through an 8-bit FAST table

Split-block Huffman decode uses the same 8-bit FAST table as contiguous decode instead of a bit-at-a-time trie: unique ~37.8 KB split block ~378.6 to ~303.5 µs/req (~−20%, disjoint, ABBA ×3); identical cached blocks unchanged (~86 both). Pinned by twin decoder tests. Wins when a frame straddles a read.

### 95. Hash whole and split header blocks with the same single walk

Same FNV-1a single-walk hashing for whole and split blocks fixes deopt from final unsigned conversion and optimization flapping in the flat loop: identical-block 63.8–68.9 to 59.2–67.7 µs/req, always-split ~68; unique 277.9–318.8; hash values unchanged (`bench/micro/hash32.js`).

### 99. Pre-seed the event map to keep V8 out of dictionary mode

Seeding the event map with named `undefined` keys keeps a fast hidden class instead of dictionary mode: 0.1364 to 0.1212 µs/op isolated (−11%, `bench/micro/readable-vs-duplex.js`), or −9% when replaced after `super()` (`bench/micro/event-shape-probe.js`). Placeholders must be `undefined`. Below matrix resolution; engine mechanism only.

## C. Measured and rejected — do not re-litigate without new evidence

### 61. Maintain an encoder name index beside the HPACK table

An encoder name index beside the HPACK table saves −15.6 ns/op (~0.86% of 1.815 µs/req) on isolated micro, verified by a 60,000-step differential fuzz; six ABBA rounds measured 1.82 vs 1.79 µs/req inside overlap, so no request-level claim. Re-open when the encoder table is materially larger than the measured ~6 live entries (max 8).

### 62. Store decoder pairs in parallel arrays instead of pair objects

Parallel arrays lose: 145.0 vs 108.7 ns/req median, disjoint (`bench/micro/dyn-pair-vs-parallel.js`); only one insertion per request. No edit.

### 64. Restructure per-session scratch buffers

Live counters show per-connection sites ran 64 times total and staging was the only per-request allocation (0.031/req), while per-frame work runs ~1/req and batches stay single-chunk; nothing hot to restructure. No edit.

### 65. Use an index cursor instead of `Array.shift` for a growing scan queue

`shift` 127.4 vs index cursor 121.2 ns/request, overlapping ranges (`bench/micro/wq-cursor.js`); no effect, no edit.

### 23. Allocate large buffers from a dedicated bump-pointer arena

Node already bump-allocates from its pool below 32 KiB; 48 B literal 39.8 vs 37.3 ns, whole literal 782 vs 779 ns, inside noise. Remove the allocation (item 12), not pool it.

### 24. Generate header-object builders per shape with `new Function`

`new Function` per shape costs 229 vs 205 ns plain loop and 235 ns compare loop (`bench/toobject-cost.js`); building is already at V8's floor, variants within noise. No edit.

### 25. Clone cached header objects instead of rebuilding them

Spread clone costs 683 ns and `Object.assign(Object.create(null), cached)` 795 ns, 3–4× slower than building (`bench/toobject-cost.js`, `bench/micro/memo-cost.js`). Removed.

### 26. Increase the V8 young-generation semi-space

`--max-semi-space-size=64` measured 5.43 vs 4.66 µs/req, worse.

### 27. Keep a name-based never-index list for HPACK

Never-indexing `:path`, `etag`, `location`, `age`, `content-length` and `if-*` grew blocks from 4 to 33 octets and CPU ~2×; only the size rule survives (nothing ≥¾ of table size is inserted; `bench/hpack-churn.js`).

### 28. Replace the outbound reference queue with `Buffer.concat` before one write

`Buffer.concat` before one write pays the same memcpy plus an allocation; a `Set` queue is 4–6× slower on indexed reads (`bench/queue-shape.js`). No edit.

### 30. Emit client DATA directly and batch WINDOW_UPDATE writes

Direct `emit('data')` lost terminal `'end'` (`readableEnded` false), and `push()` cost only 2.5% of client CPU (4.4 µs/req at 256 kB against ~40 µs/req gap). Batched client WINDOW_UPDATE writes had 0 executions under load. Reverted.

### 31. Use `Buffer.from(string)` instead of writing into a destination

External advice measured `Buffer.from(string)` faster than `allocUnsafe + write` (54.0 vs 73.4 ns at 8 B; `bench/micro/attack-costs.js`), but HPACK writes directly into the caller's destination, so an intermediate buffer is a regression. Check destination writes before importing allocator advice.

### 41. Extend `Stream.Duplex` for server streams

Duplex intrinsics cost ~1.4 µs/req at one chunk to ~6.5 at 256 KB, and native Duplex fails 8 of 41 core pins (`bench/micro/duplex-cost.js`). A parity route would be a getter/method shim or lazy wrap at the first Duplex-only entry point, migrating listeners without activating on `on('data')`, and handing over buffered queue and EOF. Dormant state matches EventEmitter flow. Not taken.

### 42. Hand-roll the client stream surface over `Stream` instead of extending `Stream.Duplex`

Hand-rolled EventEmitter emits data at 0.231 vs 1.319 µs/req (1 KB), 0.199 vs 1.867 (16 KB), 1.733 vs 7.495 (256 KB) (`bench/micro/client-readable-cost.js`), but hand-rolling fails `read()`, `for await` and `pipe()` and misses the Readable contract. Taken with `extends Stream` keeping the surface (`test/client/client-stream-surface.test.js`): `pipe()` +3.9–5.9 µs and `for await` +13–22 µs per chunk.

### 43. Measure the cost of a compatibility shim series against a detached baseline

Paired diff against a detached pre-shim worktree: GET/stream 1.21 to 1.23 µs (+1.7%), GET/compat 5.50 to 5.58 (+1.4%), down32k 7.00 to 7.24 (+3.4%, one disjoint loss), uploads improved ×3.2–14.4 (up128k 90.55 to 6.27). Wire parity and READBODY witness 20,000/20,000. Residual sat in the socket-write path, not frame counts. No per-commit attribution.

### 44. Bypass trailer machinery until a trailer is actually used

Compat trailer machinery rose from 2.85 to 5.94 µs/req; bypassing it restored 2.94–2.96. Shipped change stages DATA/END_STREAM synchronously on trailerless `end()` while keeping `wantTrailers` and same-turn trailer recall: compat 5.94–5.99 to 5.31–5.34 µs/req, stream neutral, ratio 0.57× to 0.51× vs node. Wire frame-identical; trailer tests pass.

### 45. Fuse the stream finish notification into an existing close-delivery tick

The extra finish tick cost ~0.05 µs/req; fusing finish into the close-delivery tick when both halves are graceful and no trailers exist saves ~0.03 µs/req (~2%; floor 1.38–1.43, pre 1.45–1.51, fused 1.41–1.46 µs/req). Own tick kept for trailers and auto-close; event order pinned (`test/event-order.test.js`).

### 46. Fuse compat finish work into the `wantTrailers` tick

Measured +0.04 µs/req average favouring unfused (10 alternating rounds, 8/10); the first reading was load contamination and no localized cost remained. Separate finish tick stays; micro `bench/micro/tick-cost.js` prices tick parts (88–113 ns).

### 63. Drain `setImmediate` callbacks through one process-wide check-phase pump

Opt-in `batchImmediates: true`; the only hot immediate is auto-close on unread upload (126,071 calls for 126,071 32 KiB uploads, zero on GET/compat). One real immediate per check phase saves ~118 ns entry and ~90 objects per phase on that shape (`bench/micro/setimm-cost.js`), but gives no gain on TLS upload (~11% native drift) and cannot preserve foreign immediate interleaving or AsyncLocalStorage. Not default.

### 48. Build client response header objects on first read

Response object is built at first listener/getter, with field lists until then. Isolated `_toObject` plus never-index scan costs 152 ns vs 40 ns plus 5 ns shape-hit lookup (`bench/micro/hdr-object-cost.js`). Lazy path copies the field slice on a shape miss and checks listeners; gain shrinks with body size. No end-to-end claim.

### 49. Build compat request objects on first read

Compat request object is built on first access from the stream field list; listenerless accept stops at the field list while `'stream'` listeners keep eager objects. Paired showcase compat: 5.38–5.46 vs 5.21–5.25 µs/req (−0.195) at body 0 and 8.30–8.65 vs 8.17–8.44 (−0.25) at 16 KiB, 4/4 each; stream arm inside spread.

### 51. Hash short compressed header blocks with FNV-1a

Whole and split hashes must agree; FNV wins or ties on acting sizes: 7 octets on pieces 17.7–18.7 vs murmur 29.6–31.8 and xxh 26.3–29.3 ns; xxh leads only ≥32 octets (20.8 vs 34.0 at 32, 34.0 vs 62.2 at 64), and miss-path sizes are dwarfed by decode (`bench/micro/hash32.js`).

### 52. Pool spent stream objects for reuse

Reset/reuse 37.2–41.4 vs constructor 37.5–42.6 ns (parity); `new Stream()` alone ~21–24 ns, fields ~16 ns. GC halving is worth ~1.5% inside drift; identity bleed is app-visible and state leaks across requests. Re-open only if construction shows in `cpuPerReq` (`bench/micro/stream-construct.js`).

### 53. Pre-shape header objects before filling them

Pre-declared shape adds a second full pass and a marker write: 153.4–159.8 vs 203.8–209.9 ns for 6-field static, 188.8–195.2 vs 249.1–259.9 for 8-field, 214.0–240.3 vs 283.3–287.5 for 10-field; loses every case by ~50–70 ns (`bench/micro/hdr-object-preshape.js`).

### 54. Deliver socket bytes through libuv's `onread` callback

`onread` raw-layer micro: 128 MiB 19.8–23.6 vs 36.7–38.9 ms at 16 KiB writes (~40%), 64 MiB at 1.4 KiB 38.2–41.8 vs 43.3–47.7 ms (`bench/micro/onread-socket.js`). Applies only to the h2c client socket; a fixed buffer rewrites retained octets and the prototype measured no end-to-end change because copied-out data re-pays the copy. Re-open only with copy-free stability.

### 66. Decode Huffman through an 8-bit lookup table where blocks decode

Decode uses an 8-bit FAST table with byte/bit cursor so codes up to 8 bits cross octet boundaries; a fuzz of 1,497,046 cases over every octet and padding length found 0 mismatches (`tools/probe-huff.js`). Decode ABBA ×4: 303.2 vs 794.6, 576.7 vs 1397.9, 315.0 vs 867.1 ns, non-overlapping (`bench/micro/probe-huff-fast.js`). End-to-end `161ef26` vs table tree: heavy 7.70–7.83 to 5.33–5.39 µs/req, light 1.68–1.79 to 1.54–1.64, disjoint. Repeated inline blocks are skipped by the whole-block cache, so `--shape=0` and `--enc-table=1` reach ~2 calls/request at 1.91 µs/req. Pinned by `test/hpack.test.js` and `test/client/client-response-headers.test.js`.

### 67. Encode Huffman bits through an accumulator without division

Per-octet floating division by `POW2[nbits]` is replaced by an accumulator kept below 2³¹, emitting each octet with two bitwise ops; rare 19–30 bit codes split. Encoder ABBA, 200,000 calls/sample (`bench/micro/huff-encoder-ab.js`): 7-digit 56.4 to 27.8 ns, 32-octet hex 344.4 to 112.7, header line 316.9 to 103.4, printable-rare 631.2 to 185.4, long codes 358.9 to 112.8, disjoint. Inverse table (8–15% faster) and 64 KiB two-character table (40.5 to 32.1 ns aggregated) not kept. Correctness byte-identical over 220,000 strings. Default `--uniq` end-to-end 1.78–1.92 vs 1.76–1.84 µs/req inside spread; `--uniqval=hex32` 2.54–2.74 to 2.08–2.25 disjoint. Kept.

### 68. Encode header blocks directly into the staging buffer

Server header blocks encode directly into the final staging destination, with size update, HPACK lines and 9-octet frame headers written in place; no intermediate block buffer. The full-index cache holds a count, so next sighting uses lookup plus indexed encoding. Cap reserves `11 + name + value` per line: 313 to 157 octets against 54 written; `STAGE_MIN` stays 8 KiB. Paired ABBA `GC=1`: `--api=stream` 1.07 vs 1.07 µs/req, `--uniq` 1.78 vs 1.725, new faster in all eight slots. Capacity fuzzed over 3,000 blocks; octets matched over 40 responses with insertions, evictions and epoch changes. Refused PUSH_PROMISE needs an explicit guard (`test/outbound-bound.test.js`). Extending to other blocks stayed inside spread, no speed claim; PUSH_PROMISE folding exposed a CONTINUATION-offset boundary bug (`test/server-push.test.js`).

### 69. Pool staging buffers and recycle them from the write callback

Staging batches return to a server pool (cap 32) from the write callback, so committed views are never rewritten under a queued write; `reuseBuffers: false` restores allocate-per-batch, and this must not mix with a socket `onread` buffer owned by libuv. Counter probe removed ~73,000 `Buffer.allocUnsafe(8192)` calls/run and cut allocations 2.05 to 1.04/request (`tools/probe-alloc-count.js`) without moving GC share or `cpuPerReq`. Steady-state RSS: default 139.96/141.32 vs 136.14/137.74 MB average/peak; `--uniq` 154.33 vs 151.39; `arrayBuffers` 3.19/3.31 to 0.76/0.77 MB; one 32-buffer pool per server halved again (1.19/1.15 to 0.68/0.64 MB). Time unmoved. Kept for the memory bound and cross-session reuse.

### 70. Replace the outbound queue with socket `cork()`/`uncork()`

Prototype replaced the outbound queue with `cork()` at data arrival and `uncork()` at flush, writing views straight to the socket, with one per-stream hold and an in-flight counter for the pool. `MAX_OUT_BATCH` remains the byte ceiling, with forced uncork replacing write-callback release. Paired ABBA ×3: `plain` 1.1017 vs 1.0800 µs/req (one base round at 1.18 carries it), `--uniq` 1.7233 vs 1.7233. Targeted 52/52, full 437/437: no measured win for the extra cork state and write-only field.

### 71. Share a staging-buffer pool across client sessions

`connect()` accepts `reuseBuffers` (default true; false allocates per batch) and an optional staging pool shared across sessions; completed stages return after the write callback, capped at 32. Generic streams may retain a written buffer past callback, so pooling is limited to `net.Socket` (including TLS); other sockets keep the old path. Paired ABBA ×3: 0 B `cpuPerReq` 3.1124 vs 3.0916 µs/req (inside noise) with `arrayBuffers` 1.20 vs 0.43 MB in all six pairs; 16,384 B 11.9798 vs 11.0122 µs/req, lower in all six pairs. CPU claim for 16 KiB download only; elsewhere the claim is memory. `test/client/client-buffer-reuse.test.js`.

### 72. Write client request blocks directly into the staging buffer

Client request blocks write size update and HPACK lines directly into the staging buffer and insert frame headers in place; the old encode buffer survives on refusal, trailers and as one owned cache snapshot per headers object, with cache hits replaying through it. Size update goes straight into reserved headroom, no intermediate buffer. Paired ABBA, `UNIQUE_HEADERS=1`: 0 B `cpuPerReq` 4.3627 vs 4.3864 µs/req (no speed claim), `arrayBuffers` 2.61 vs 0.86 MB, `external` 5.75 vs 3.61 MB lower all six pairs, RSS average 157.92 vs 154.45 MB lower in five; 16,384 B CPU 12.4189 vs 12.3531 µs/req (spread), memory mixed. Shared-headers workloads already avoided the allocation via block cache. `test/client/client-direct-write.test.js`.

### 73. Keep per-response `rawHeaders` copies instead of sharing cached arrays

Node passes a fresh decoded pair array on every `'response'`, so a cached flat array cannot be shared; copying is unconditional on shape hit. On a decode miss, cache snapshot and stream field list are separate; sharing let a listener mutate the cache and poison later responses (`test/client/client-rawheaders-ownership.test.js`). Skipping the copy without a listener (`listenerCount` ~7.2 vs `slice()` ~4.8 ns) measured no win: paired client matrix 0.316 to 0.323 µs/req, spread 5.0–7.4% to 3.3–16.8%; guard removed. Earlier three-round pass did not reproduce. Keeping the copy is a parity decision, not optimization. `test/upstream/content-encoding.test.js`.

### 74. Install inspect-visible fields as own data properties instead of accessors

Node's `Http2Stream` constructor installs `readableState`/`writableState` as own properties that `util.inspect` prints; the shim installs two own data properties pointing at shared lightweight views. Two getter descriptors cost 305 vs 9 ns/stream plain assignment. Paired end-to-end ABBA ×3: `cpuPerReq` 1.55/1.56, 1.58/1.56, 1.62/1.56 (mean 1.572) vs 1.17/1.18, 1.21/1.17, 1.17/1.19 (mean 1.182), 390 ns/req lower, ~25% in all six pairs; native drift 7.30/7.30/7.29. Prototype getter is absent from `util.inspect`/`Object.keys` and costs ~3× per read (3.4 vs 1.1 ns); own data properties keep parity and win. `test/upstream/stream-client.test.js`.

### 75. Guard header-block cache entries by frozen identity and HPACK epoch

A reused non-frozen headers object was cached on first encode and replayed forever; later mutation sent stale values. Client now caches only a frozen object whose encode leaves the dynamic-table epoch and `onceCount` unchanged; an unsettled encode deletes the prior entry. Wire probe, one object reused: guarded 220, 209, 22, 22, 22 octets/request; before 220, 211, 211, 211, 211, 211; stale entry pinned a 202-octet literal block, settled cached block 13 octets. Mutation `:path` `/a` to `/b` and `x-a` `1` to `2` reaches the peer. Regression test in client suite; no paired matrix, no speed claim.

### 76. Read frame header fields from own-property mirrors instead of getters and `Buffer` calls

Every inbound frame called four header getters and used `Buffer.readUInt32BE`/`writeUInt32BE` for stream id; dispatch now reads four own properties and moves the id with indexed byte stores. Equivalence: 600,368 formula comparisons and 200,028 round trips over random and boundary stream ids (0..0xffffffff) and lengths (0..0xffffff), all passing. No paired matrix, no speed claim.

### 77. Memoize normalized headers and origin for frozen request objects

A frozen object with all-primitive fields (including frozen arrays of primitive pairs) reuses the normalized list and stream origin; a nested value or `sensitiveHeaders` array is re-normalized because freezing the owner does not freeze what `String()` reads. `endStream`, `waitForTrailers` and `signal` are still read per call; block cache epoch/`onceCount` guard governs byte replay; one shared finish tail. Four wire tests added; no paired matrix, no speed claim.

### 79. Cache the literal-name half of an HPACK field plan

`plan()` caches the literal-name half: one lookup replaces the static plus dynamic name lookup on a cold line; the cache holds ≤1024 names and is cleared with other table-scoped caches. Quiet-CPU real-code ABBA (2e6 ops): plan-uniq 37.24 to 34.45 ns/op (−7.5%), plan-mixed 33.34 to 30.55 (−8.4%), full `write()` unique names 53.29 to 48.66 (−8.7%). No end-to-end attribution.

### 80. Compare short buffers manually and switch to `Buffer.equals` past 32 octets

Native compare's per-call floor dominates short settled request blocks. Quiet-CPU (2e6 ops, 4 ABBA rounds): 13 octets native 29.34 vs manual 5.64 ns/op; 32 octets 33.72 vs 18.56 (gated 18.90); 64 octets 34.35 vs 34.36 (gated 34.68), where they meet; 128 octets native 33.35 vs manual 64.03 (gated 33.62). Beyond the 32-octet gate the compare is `Buffer.equals`, well below crossover; a first pass put crossover at 128 with absolutes ~3× higher on a loaded host. Hash values unchanged.

### 81. Fast-path an empty trailers map without copying it

Shortcut is keyed on compat map identity; the public entry point still copies own enumerable symbol keys. Quiet-CPU real-call probe: whole call 54.6 ns/op through copy vs 20.4 through fresh null-prototype literal; standalone assign from compat map 51.7 vs 17.9 for literal. Loaded-host first pass superseded; only direction carried. Result is fresh and mutable: live node server records distinct, extensible `sentTrailers` every call. Sharing a frozen empty object rejected because it changes observable identity and allowed mutation. No end-to-end claim.

### 82. Reuse static option bags instead of allocating per call

Header preparation and block writing only read `sendDate` and never store it, so no options, `sendDate: true` and `sendDate: false` become module constants. Call-shaped micro on the real method with a frozen cached block (50k ops × 8 rounds × 6 runs/arm): retained heap 32.1 to 0.1 B/op with compat's three-field options, 5.0–5.6 to 0.1 with none; medians 45.7 to 45.4 and 48.5 to 45.6 ns/op, up to 82 ns per-run spread, no CPU claim. Buffer-form `huffEncode` stays exported as independent oracle for `test/hpack.test.js` and `tools/probe-huff.js`.

### 83. Call session close bookkeeping directly in the existing close-listener position

One `'close'` listener per stream is replaced by a direct call to session bookkeeping before application listeners, the position the subscription occupied. Six scenarios in `tools/probe-client-close-order.js` match live node v26.12.1. No paired matrix, no speed claim.

### 84. Measure cumulative paired ratios across a series of changes

`GC=1 bench/matrix.sh`, 64 clients × 8 threads × 8 s, ABBA ×3 in one session, both arms re-measured, `cpuPerReq` inside each server. `plain-stream` ratio −15.0% [−14.7, −15.0, −15.7] (native +0.3%, 1.16 to 0.99 µs/req); `tls-stream` −11.3% [−17.1, −11.3, −3.4] (native −2.2%, 1.24 to 1.10). Compat, uploads, downloads and TLS upload stayed inside spread: median deltas −4.3…+0.1% against native −2.3…+5.1%, native per-pair drift +14.9% and −12.3%; no consistent regression. This is a cumulative delta over nine commits, not per-commit attribution; no item claims its own end-to-end win.

### 85. Use a four-octet-stride FNV hash

Hash values must stay the same, so the value-preserving four-octet stride was tried and lost; word-at-a-time is faster at ≥32 octets but produces a different hash and is not drop-in, rejected as a replacement. Quiet-CPU (4 ABBA rounds): byte/stride4/word medians at 13 B 5.56/9.27/9.93 ns/op, 32 B 18.92/27.00/17.48, 128 B 88.42/145.29/56.64, 202 B 141.44/236.37/87.22. Loaded-host first pass had the same ordering with higher absolutes; committed `hash32` micro agrees.

### 86. Merge `'end'` and `'close'` into one tick

Live `node:http2` probe puts `'end'` and `'close'` in separate `process.nextTick` waves for simple GET, abort and server-sent close after a partial body; they share a wave only for client `close(8)`, `destroy()` and POST reset. h2lean matches all six; unconditional merge breaks parity. Not taken.

### 87. Drop strict revalidation from the header parser

`parse()` validates more than `_setHeader()`: field tokens, strict single values, connection-specific names and `te`, outbound value bytes, status range, and 204/304 payloads — seven categories read off live node and bundled source. Dropping the pass changes which blocks are refused. Not taken.

### 89. Return decoder string slots through module variables

`Decoder.str()` published `{ value, p }` through module variables, reporting 2948.8 to 2649.1 ns/decode (−10.2%) over 4096 fresh unique eight-field blocks, 200k decodes × 5 ABBA rounds. A quiet-CPU rerun measured 819.2 vs 819.3 (+0.0%) and 818.8 vs 830.2 (+1.4% against slots): allocation removal real, no speed win; object returned and probe stayed. Re-measured with item 92's scratch rule: base 2848.5 vs slots 2556.5 ns/decode, −10.3% (292.1 ns, 36.5 ns/field line), 5 ABBA rounds all for slots, outputs equal, node v26.15.0. Slots are in again; both measurements are recorded.

### 96. Release oversized header-assembly buffers when idle

The header-assembly buffer doubles from `STAGE_MIN` and once grown stayed until session death: RSS probe, 500 sessions with one ~37.5 KB block each, held 65,536 octets/session, 32,768,000 total through 200 MB transient churn. Under item 92's rule, a finish arms `setImmediate` when the buffer exceeds `STAGE_MIN`; the callback returns it to the pool (≤ `MAX_STAGE_POOL`) and clears it unless the next block is open. Largest-fit take avoids re-growth. CPU parity, N=4000, ABBA ×3: 59.5–70.0 vs null-release 59.9–69.1 µs/req (~64.5); unique 270.2–311.8 (~281.6) vs 272.2–311.9 (~305.9). RSS sum 32,768,000 to 0 over 500 sessions. Mirrored in client session.

### 97. Copy owned response bodies into the staging buffer

The reference path queues a body ≥ `BODY_MIN` as head+body, two iovecs per 16 kB frame (~33 per 256 kB response); a candidate copied owned bodies fitting `MAX_OUT_BATCH` through staging. Paired ABBA, 4 rounds: 16 kB 4.68–4.77 vs 4.28–4.37 µs/req (+8.9%), 253–254k vs 275–280k req/s (−9%); 256 kB 43.42–44.68 vs 37.85–40.05 (+13.8%), 23.2k–24.1k vs 26.2k–27.7k req/s (−13%). Disjoint, gaps 2–4× drift. Memcpy costs more than the iovecs; reference path stays for bodies ≥ `BODY_MIN`, item 15 covers below. At 256 kB, 49% of profile samples sit in native writev. Two-process micro, 262,144 bytes, 1 iovec vs ~36 saves 1.2–2.4 µs/block (~6–9% of writev CPU, a ceiling). Pool hypotheses lost (+21.0%/+27.7%, ring +13.6%/+7.7%). Zero-copy stays.

### 98. Replace native stream-end plumbing with an h2lean-owned end path

Candidate replaced native push(null)/endReadableNT with an owned end path emitting `'end'` and `'close'` from one tick, skipping autoDestroy and error branches. Ceiling probe: −0.382 µs on process.nextTick and −0.455 µs on batched pump for zero body; not shippable because it skips autoDestroy/error handling and fuses two waves. Live node puts `'end'` and `'close'` in separate waves for simple GET, abort and server-sent close after partial body (same wave only client close(8), destroy() and POST reset); h2lean matches all six. Not taken. Reopen only with an error/autoDestroy-safe variant keeping native push(null)/endReadableNT for buffered/errored streams, two waves, destroy()/pipeline() waiting on close, AsyncLocalStorage mode, both-half close rule, and a paired-matrix win. Single-tick end+close must not land.

### 100. Kick a `Readable` with `read(0)` before listeners attach

`read()` or `read(0)` before the consumer attaches `'data'` clears the sync flag, so later pushes take native direct-emit instead of the buffered flow loop. One session, 8 × 2 KB, N=20,000, ABBA ×7 (`bench/micro/readable-vs-duplex.js`): `readable` 1.0969, `readable-read0` 0.7786, `readable-kick` 0.6922, `readable-gate` 0.6978 µs/op; saving spans −0.15 to −0.40 µs with host spread. Producer matrix: listener-first-kick 0.7013 vs push-first-kick 1.0824; without kick, push-first leads by 0.08 µs. Not shipped separately: Readable's emit gate already reaches the same regime, and a session-side `read()` would change first-event order for mixed `'readable'`/`'data'` consumers. Reopen only with a paired matrix and event-order pins.

### 101. Coalesce pushed chunks only when bytes are already contiguous

Producer matrix, 8 × 2 KB, N=20,000, 7 rounds: one preallocated 16 KB buffer with 8 pushes collapsed to 1 measured 0.8158 vs 0.9973 µs/op for 8 separate pushes (~0.18 µs saved). Building the contiguous buffer with `Buffer.concat` cost 4.2782 µs/op, ~3.3 µs more than pushing references: copy and allocation swamp the saving. Coalesce only when the stage already holds contiguous octets; never pay a copy to buy one push.

### 102. Keep `StringDecoder` off the per-chunk delivery path

Producer matrix, 8 × 2 KB, N=20,000, 7 rounds: `setEncoding-utf8` 10.5912 vs 0.9973 µs/op without a decoder (~10.6×). Keep `StringDecoder` off the per-chunk path; a decoder belongs behind an explicit consumer choice, not on wire delivery. The same matrix's `with-close-listener` arm moved +0.15 µs with overlapping spread, and the skip-`'close'`-without-listeners candidate was never isolated; no claim until a direct paired probe.

### 103. Avoid per-call arrow closures at per-request dispatch boundaries

An arrow capturing per-call locals allocates a function and context every call. Micro (`bench/micro/isolate-closure-cost.js`, N=200,000, ABBA ×5): bare try/catch+emit 0.0086–0.0088 µs/op, capturing arrow 0.0161–0.0163 clean sessions (0.0120 noisy, +0.003–0.0075, always slowest), hoisted closure 0.0112–0.0114; arity-shaped helper 0.0090–0.0095, parity with inline. Allocation is the only GC-visible part: 23–24 scavenges per 200,000 ops (~0.6–0.7 ms/sample) vs 0 other arms. Accept-path boundary self time ~0.03 µs/req on 0 B GET before isolation; after swapping hot sites server 0 B/compat inside host spread both ways, so micro-measured and structurally free, not end-to-end claim. Rule: per-request/per-chunk boundaries use arity-shaped helper or hoisted closure over invariant state; capturing arrows only cold paths. Error contour identical; app errors use `queueAppError` (DIVERGENCES #50).

### 104. Glue DATA frame headers into the body buffer

Assembling each owned DATA frame's 9-octet head into one pooled, per-pass contiguous buffer dropped a 256 kB response from ~33 to ~2 iovecs/request but moved the paired DN 256K ratio from 1.009 to 1.08 (h2lean 40.67–42.26 vs node 37.01–38.78 µs, disjoint, `GC=1` ABBA ×3), so item 15's by-reference path stays.

### 105. Replace stream WINDOW_UPDATE queued flags with a generation stamp

A generation stamp replacing queue push-and-drain kept WINDOW_UPDATE emission byte-identical (WU/req 1.497/5.271, same connection/stream split and octets) and saved 40–250 ns per synthetic batch in `bench/micro/wu-debt.js`, but the paired ratio did not improve on UP 32K (0.541 to 0.551), UP 128K (0.641 to 0.674) or GET (0.139 to 0.150) over `GC=1` ABBA ×3 with 10–15% same-arm spread. Literal client-style deferral is disqualified because it changes stream WINDOW_UPDATE sizes (32768 to 131072 at 128K), breaking item 32's cadence.

### 107. Fuse outbound cap and bound walks into one pass over header fields

Preparation already computed cap and bound in one loop and carried the plan, but encoding recomputed both over the fields on every non-hit write; the plan's values are now passed in, so the hot response path walks fields once and direct callers use one merged pass. Isolated: −3.0 ns on a realistic 5-field response block, −20.3 ns on 25 fields (`bench/micro/m7-capbound-abba.js`, `GC=1`, ABBA ×5). Kept on isolated measurement: paired no-freeze gate (ABBA ×3, saturated `cpuPerReq`) read 1.034/1.043 against a frozen-headers control at 1.034, fully overlapping; no end-to-end signal either way.

### 108. Consolidate pseudo-header scans into one pass

The ten-field pass probe prices the method scan at 3.0–3.2 ns, three `list.includes` at 8.1–8.2 ns, origin scan at 13.0–13.3 ns and a merged single pass at 46.0–46.5 ns (CONNECT adds two more scans of 8.0–8.8 and 8.5 ns). Paired client gate (`bench/micro/client-request-cost.js`, identical fresh ten-field calls, `GC=1`, ABBA ×3, `cpuPerReq` inside client) put h2lean at 2.088× GET / 2.208× small-body against node with 5.8–10.7% same-arm spread, so the ~24 ns of removable scans is a fraction of the 5.4–5.7 µs per request, below spread. No lib file changed.

### 109. Return `:status` from the existing validation walk

Validation already walked pseudo fields to vouch for the block; the caller walked again for `:status` (one iteration when the pseudo is first, all ten on trailers). Validation now returns the accepted response block's `:status` code (0 on refusal and trailer blocks, which route through headers by `responseEmitted`), so the inbound response path walks fields once. Isolated: −4.0 ns on a ten-field response, −4.4 on 100 fields, −8.7 when `:status` is last, −5.2 on trailers (`bench/micro/m4-refuse-status-abba.js`, `GC=1`, ×5). Kept on isolated measurement: paired client gate moved GET from 2.088×/2.214× to 2.221× and small body from 2.208×/2.220× to 2.149×, inside 4.0–24.1% spread; no end-to-end signal either way.

### 110. Fold turn-scoped tick resets into the existing afterWrite pass

The stream's deferred afterWrite pass (one reset per write burst) already runs at the phase where two turn-scoped resets landed on own ticks: empty-start and compat's write-bytes turn window, one tick per burst. Both now reset at the top of that pass before drain emit; turn-scoping holds because the write that set the bit queues the pass. Isolated: empty-start write('') burst −9.2% per op (2247.8 to 2040.5 ns), four-write compat burst −14.2% (3647.8 to 3128.5 ns) (`bench/micro/tick-fold-ab.js`, ABBA ×4). Removing write-bytes accounting measures the same, so accounting stays. Paired end-to-end server matrix (16 cases) no case adverse beyond noise (`plain-down256k` −2.9% marginal); client matrix inside noise. Wire drain-interleave matches node (`tools/probe-zero-write.js`; `test/drain-write-purge.test.js`).

### 111. Build a packed `writableBuffer` with `Array.from`

A packed-elements shape for `get writableBuffer` (`Array.from({length: n}, …)` instead of `new Array(n)` plus indexed fill, which stays holey) was measured and rejected. The getter is a probe surface beside `readableBuffer`, not a request hot path; micro prices the getter alone (`bench/micro/wq-buffer-shape.js`, CPU-pinned, 5 ABBA rounds × 2, fill plus read-back kept by a sink): `Array.from` pays ~20 ns/pair in its callback and loses at every size; push and filter pay growth. Fill+read-back medians at n=1/4/16/64: shipped 84.2/153.1/482.0/1802.0 ns/op vs `Array.from` 420.1/637.1/1515.3/5009.5 and push loop 111.3/188.3/502.5/2087.7, every gap outside ~7% drift. Hole check over 64 pairs ~0.1 ns/slot (30.4 vs 36.7 ns). Current shape stays; no lib edit.

### 112. Use `for...in` instead of `Object.keys()` for the own keys of a null-prototype map

`getHeaders()` copied its null-prototype map via `Object.keys`, allocating an array per call; `for...in` yields the same own enumerable keys in order. Real getter probe (`bench/micro/keys-forin-nullproto.js`, CPU-pinned, 6 ABBA rounds, equal outputs): 257.5 [225.0..276.5] vs 396.6 [386.0..415.3] ns, −34.9%, disjoint every round. Rejected on same bench: `getHeaderNames()` needs an array, where `for...in` plus push loses 2.7× (39.0 vs 104.6 ns), so `Object.keys` stays; `values` map is read directly, never enumerated, and null-prototype read costs +5.8% with overlapping ranges, so literal stays; singleton `hitPlan` has no per-call allocation, below resolution. Scope, re-measured (`bench/micro/keys-forin-megamorphic.js`, CPU-pinned, 6 ABBA rounds): the win is a monomorphic null-prototype-map effect. On a 50-key pool of 50 000 distinct hidden classes the two arms tie — `Object.keys`+indexed for 1313.00 [1271.96..1330.00] vs `for...in`+`Object.hasOwn` 1315.44 [1272.99..1382.22] ns (+0.2%), raw `for...in` 1102.78 vs 1103.13 ns (−0.0%) — so this item does not claim anything about megamorphic shapes, and `parse()`'s
`for...in` line keeps its own restriction to maps without prototype.

### 113. Build request header objects eagerly instead of behind a forwarding Proxy

Plain-stream request headers, previously built on first use behind a forwarding Proxy (item 49), are now built eagerly at accept; the Proxy support block and its `util.types.isProxy` divergence go. Production handlers read headers. Paired end-to-end server `cpuPerReq` (ABBA fresh children ×5, 6 client children, eager vs lazy): read-0 lazy 6.654 vs eager 6.809 µs/req (+2.3% inside overlap); read-1 7.633 vs 6.841 (−10.4%, disjoint); read-3 7.628 vs 6.862 (−10.0%, 5/5); read-8 7.860 vs 6.934 (−11.8%, disjoint); direction confirmed at 4 and 8 workers. Micro (item 49, `bench/micro/lazy-toobject.js`): lazy wins unread 25 vs 119 ns, loses ~48 ns/read. Eager shipped; unread-path cost inside saturation noise. `test/lazy-stream-headers.test.js` pins surface against node.

### 114. Maintain a listener-presence flag instead of calling `listenerCount()` per request

The accept path calls `listenerCount('stream')` per request; a maintained boolean flag updated on listener changes and resynced across `removeAllListeners` replaces it. Server only: the client keeps its per-pushed-stream check because per-request `once('connect')` registration would pay the hook tax. Micro (`bench/micro/stream-listener-flag.js`): 2.05 vs 0.84 ns/op (disjoint), ~1 ns/req saved, below end-to-end resolution, no request-level claim. Extra seeded emit keys keep keyed loads monomorphic (shape reason, no number). `test/stream-listener-flag.test.js` pins delivery order, server bridge, once/removeListener re-disable and removeAllListeners.

### 115. A `Uint*Array` is cheaper than a `Set` for integer histories

Numbers skip the hash: a typed slot write is plain index arithmetic, and an append-mostly bounded history needs no per-insert allocation and no resize, while a `Set` pays hashing and an entries object per insert and holds nothing but the numbers anyway. The price is membership: `Set.has` is O(1), an array scan is O(n), so the shape that wins is insert-dominated, with lookups rare or already guarded by a cheap prefilter (`bench/micro/set-vs-u32.js`, ABBA ×4 rounds per arm, three runs: append k=8 36.1 vs 345.0 ns/op, k=256 960.6 vs 7068; against a full array, lookup k=256 loses 1255 vs 124.5 ns/op). If duplicates must not consume history, scan before the write. Item 10's `Set`-wins verdict stands for lookup-heavy shapes. ns/op microbench only, no request-level claim.

### 116. Compat skips the eager `sentHeaders` snapshot for its own response map

`respond()` takes a respond-time view of unfrozen header maps because the caller may mutate them; the compat API hands over `res._headers`, whose public mutators (`setHeader`, `removeHeader`, `appendHeader`, `writeHead`) all refuse writes once `headersSent` is true, so on that map the eager view protected nothing and the lazy getter folds the identical view from `_sentSrc/_sentStatus/_sentDate` on first read (the same fold the `lazySentHeaders` option exercises). Stream API unfrozen caller maps keep the respond-time snapshot. Paired ABBA (saved file copies, one session, 3 rounds × 4 runs, `taskset` pinned, `bench/h2load.js --api=compat` frozen-`writeHead` hand): 0 B −12.9% (before 5.530, after 4.815 µs/req, spread 13.0%), 16 kB −5.8% (9.255 → 8.720, spread 9.1%) — inside noise both cases, 0 B borderline with 11/12 ordered pairs favouring the change. `test/compat-sent-headers.test.js` pins the compat fold, the public-mutator refusal and the unchanged stream-API contract.

### 117. The client HEAD check reads a request-time method field, not the sentHeaders view

Response handling must know whether the request was HEAD to decide whether a body is promised; the check used `this.sentHeaders[':method']`, whose getter builds the request view on first response in every mode, cached or not. The method is resolved during `request()` normalisation on both the fresh and the memo paths, so `_finishRequest` stores it on the stream next to the origin and the check compares the field. This also matches node, which reads the method from the snapshot taken in `request()` — a live v26.15.0 client keeps HEAD semantics when the caller mutates the unfrozen headers object after `request()`, and h2lean now does too (it previously read the live map, a divergence). Paired ABBA (saved file copies, one session, 3 rounds × 4 runs, `taskset` pinned, `bench/client/run.js` arm `h2lean client`): 0 B 3.754 → 3.398 µs/req (−9.5%, spread 24.5%), 16 kB 10.584 → 10.055 (−5.0%, spread 6.3%) — inside noise both cases; freeze sanity column moved the same direction (3.342 → 3.109, 9.563 → 9.308). `test/client/client-head-method-snapshot.test.js` pins both mutation directions against the wire on a raw peer.

### 118. Header views are built with `setPrototypeOf({}, null)`

`responseView()` and `requestView()` build a filled map and returned it immediately, but started from a `{ __proto__: null }` literal — the dictionary-mode shape item 4 covers, while the item's own rule is that a map filled right away belongs to the `setPrototypeOf({}, null)` shape. The views now use the module's existing `nullProto()` helper, the one `compat.js:803` and `Http2Session.js` already use. Paired ABBA (saved file copy, one session, 3 rounds × 4 runs, `taskset` pinned, `bench/showcase/run.js` arm `h2lean stream nofreeze`): 0 B 2.125 → 1.940 µs/req (−8.7%, spread 12.2%), 16 kB 5.085 → 5.085 (0.0%, spread 10.6%) — inside noise both cases. `bench/micro/nullproto-semantics.js` re-run on the changed file: all 23 shape checks identical; the view paths stay pinned by `test/sent-headers-snapshot.test.js` and the upstream raw/sensitive-header tests.

### 119. A frozen `writeHead` object sends a frozen view of the normalized map

The compat fold into `res._headers` cannot be skipped: public `getHeader`/`getHeaders`/`getHeaderNames` must report the normalized keys and `:status` node reports after `writeHead`, and node serves them from its own writeHead-time copy (measured v26.15.0). What can be cut is the second consumers' work: `_beginSend` now hands `stream.respond()` a frozen view of that normalized map instead of the mutable `_headers`, memoized by `(app object, status)` in a module WeakMap — status belongs to the key because `:status` is part of the block — so `session._blocks`, keyed by the view's identity, hits on repeat responses and `prepare()` copies cached HPACK bytes instead of running `parse()`+`encodeAt()` per response. The fold itself still runs (validation verdicts are unchanged, pinned by a 13-shape differential matrix with live-node verdicts); a pre-existing `_headers` bypasses the memo to the old path. `date` is generated by `parse()` per response, so the view carries none and the cached bytes keep the per-second stamp; a non-static status (`201`) inserts into the dynamic table and the epoch check re-encodes. Paired ABBA (saved file copies, one session, 3 rounds × 4 runs, `taskset` pinned, `bench/h2load.js --api=compat` frozen-`writeHead` hand): 0 B 4.67 → 4.49 µs/req (−3.9%, spreads 12.3%/10.0%, 5/6 ordered pairs favour after), 16 kB 8.525 → 8.17 (−4.2%, spreads 5.0%/6.4%, 6/6 pairs) — inside noise both cases. `test/compat-frozen-writehead.test.js` pins the matrix, the public getters, the 200/500/201/200 status sequence against live node, the four-shape byte identity and the block-cache hit.

### 129. Length-gate a per-unit scan against a flat regex test

A per-character scan and a regex test cross over at a length, not everywhere:
the scan pays per unit (~1 ns/char on a value that arrives dynamically) while
the regex pays a near-flat setup plus a cheaper per-unit walk, so the scan wins
only on very short values — measured crossover ≈ 17 units (len8 −21%, len16 a
tie, len24 +10%). Gate the scan at a length with margin below the crossover and
keep the regex above it: the value validator gains −18…−42% on values ≤ 12
units (`:status` −41.9%, numeric content-length −36.3%) and pays nothing
measurable above the gate (every longer case −1.1…−0.3%, inside noise)
(`bench/micro/value-gate-abba.js`, 6 ABBA rounds, calibration −0.0%).
Boundary conditions, each measured: (a) a receiver the compiler can
constant-fold (a module-level literal reachable through script-context
tracking) makes the scan look ~3× faster than any dynamic call site can
reach — bench values must be runtime-built and rotated across variants, or
the bench measures a regime the library cannot use; (b) a ConsString
receiver costs the scan +35…55% that the regex never pays (irregexp flattens
the subject once), so concatenated values lose earlier than clean strings;
(c) two-byte values lose ~13% at a length where one-byte values are only
neutral, which is why the gate sits well below the point-estimate crossover.

When several call sites ask the *same* forbidden-byte class, put the gated hybrid in
one pure predicate and let each site keep its own surrounding rules — the outbound
throw, the inbound field drop, and edge-whitespace or rule-ordering checks must not
be merged just because the character class matches. Measured on realistic inbound
request values (`bench/micro/inbound-value-gate-abba.js`, 6 ABBA rounds,
calibration −0.0…+0.1%): −17.7…−42.0% at ≤ 12 units (`:method` −41.3…−42.0%,
short `:path` −39.0%, 12-unit authority −18.1…−18.2%, HTAB −27.4…−27.5%),
and +0.2…+1.4% above the gate, inside noise. The gate stays at 12 for both
directions.

### 128. A loop whose bound is provably ≤ 1 is an `if`

The Huffman decoders flushed completed octets with `while (shift >= 8)`, but
`shift < 8` before the flush and every FAST entry is ≤ 8 bits, so at most one
octet completes per symbol — the loop bookkeeping is dead. Direct wins on the
FAST paths −3.4…−3.9% (`bench/micro/huff-decode-flush-abba.js`, 6 ABBA
rounds, calibration −0.0%); the `rare` case's −24.7% is a whole-function CFG
effect (the simpler body lets TurboFan generate better code for the dominant
trie walk), reproducible but compiler-level — re-verify on the target V8
before relying on it. Verified byte-identical on 20000 fuzz cases plus
corrupted tails.

### 127. Preload small mask tables instead of computing `2 ** k` at runtime

V8 does not constant-fold `2 ** x` with a variable exponent: the expression
takes the slow exponentiation path every time. Where the exponents are small
and bounded, preload the masks into a `Uint32Array` and load — the Huffman
encoder's split path and padding tail went to `MASK30`/`PAD8` and won on
every case, −8…−55% (`bench/micro/huff-encode-pad-abba.js`, 6 ABBA
rounds, calibration +0.0%, output verified byte-identical against the
shipped codec). A shift-based `(1 << k) - 1` is the natural alternative and
was not measured; what is measured is that staying off the exponentiation
path pays.

### 126. Answer emptiness without allocating or re-walking

Two shapes of the same mistake. (a) `Object.keys(map).length === 0` builds
the whole key array to ask a yes/no question; an early-exit `for..in` over
the null-prototype map answers at the first key: 7.12 → 4.18 ns/op on an
empty map and 7.12 → 3.29 with four fields
(`bench/micro/writehead-emptiness.js`, 6 ABBA rounds). (b) A
question with a single writer ("were any trailers recorded?") belongs in a
maintained boolean, not a per-call walk: 5.31 → 2.84 empty and 49.07 → 2.85
with two trailers (`bench/micro/trailers-emptiness.js`). The family
is item 19's — maintain what you would otherwise rescan — applied to a
per-call question instead of a per-pass one.

### 125. Precompute in the constructor what the constructor alone determines

A value derivable only from fields assigned once at construction should be
built there once, not re-derived per call: the client's request-time origin
string for RFC 8336 (`scheme://authority`) went from a per-request template
concat to a constructor-computed field, 13.26 → 3.98 ns/op and 65.7 → 1.8
B/op on the no-override path (`bench/micro/client-origin.js`, 6
ABBA rounds, calibration +0.0%); override paths that still build the same
string stayed inside noise (+1.3/+1.7%). The technique is only sound where
every input is provably constructor-only — if any input can be reassigned
later, the precompute goes stale and needs the invalidation it was meant to
avoid.

### 124. Compat request trailers: build the pair lazily

The request constructor allocated the plain trailers object and the raw pair
list for every request; most requests carry none — 25.2 → 11.4 ns per request
(4 ABBA rounds, `bench/micro/micro-p7-compat.js`). The getters and
`onRequestTrailers` build on first touch, keeping node's semantics: one
plain-object identity across reads, case variants merging into it,
`rawTrailers` as the flat wire-order pair list
(test/upstream/compat-serverrequest-trailers.test.js covers the on-wire
shapes).

### 123. Compat request reads: skip the dead 'data' subscription after EOF

The compat request's `_read()` attached the 'data' listener unconditionally,
but on a GET the stream is already `_readableState.ended === true` with an
empty buffer by the time the handler's first read lands (measured), so no
'data' can ever fire there and the owed end rides the queued dispatch, not a
listener — 88 → 1.8 ns per `_read` (6 ABBA rounds). Ended WITH queued chunks
keeps the attach, because that listener is what drains them: the first,
unrefined guard (`!ended` alone) broke
test/upstream/createwritereq.test.js exactly there, and the refined
`ended && length === 0` gate holds the whole suite.

Direct pause()/resume() forwarding was located and not taken: node's
`Readable.pause()` emits 'pause' only on the transition into paused, and its
state bits live behind module-private symbols, so the faithful order —
readStop before the application's 'pause' listener, inside the transition
emit — needs the subscription; a hand-rolled flip diverges from node's
machinery or inverts the order for a ~15 ns emit-only saving (flow arms in
`bench/micro/micro-p7-compat.js`: 15.5 → 0.9 ns).

### 122. Fuse the client request() normalization walks — one pass, microbench real, matrix blind

The shipped tail ran five linear passes over the caller's field list: the
`:method` scan, three `list.includes` scans (`:authority`/`:scheme`/`:path`)
and the origin walk over the completed list, plus a fresh `missing` array and
a spread push/unshift. One walk now captures sawMethod/method, pseudo
presence and the first `:scheme`/`:authority`/`host` values; the completion
pushes fixed-argument triples in node's order, and the array form prepends
its block with backwards unshifts (path, scheme, authority, method order) so
it lands `[method, authority, scheme, path]` with no scratch array — the
unshift shape measured faster than a built-up array (78.0 vs 99.6 ns).
Plain CONNECT validation rides the same captures; the `:protocol` scan stays
CONNECT-only.

Microbench `bench/micro/micro-p6-normalize.js` (CPU-pinned, 6 ABBA rounds in
fresh children, calibration case +0.1%): object `{':method',':path'}` 81.0 →
36.4 ns (−55%), object no-pseudos 94.7 → 37.4 (−60.6%), object `{':path'}`
77.3 → 32.2 (−58.3%), array 99.6 → 78.0 (−21.6%). Paired ABBA campaigns at
the hand granularity (client arm, saved file copies, 3 rounds × 4): 0 B
unfrozen 3.75 → 3.98 µs/req (+6.2%, inside spread), 16 kB 12.24 → 11.71
(−4.3%, 5/6 pairs), freeze 0 B 3.55 → 3.25 (−8.5%, 5/6), freeze 16 kB
11.03 → 11.81 (+7.1%, inside spread) — the hands disagree, so the matrix
verdict is inside noise; a second 10-pair campaign on headers-only 0 B read
+0.2%. Expected effect is ~50 ns of a ~3.7 µs/req hand (~1%), under the
campaign resolution; the microbench carries the proof, and the change rides
also because it removes an allocation and a spread from every request.

The change shipped together with the `:authority`-host fill gate (see
DIVERGENCES entry 24's class): the origin ternary derives from the same
captures, object form `:authority ?? host ?? session`, array form
`:authority ?? session` — equal on all four shapes.

### 121. Content memo for unfrozen header maps — one cell per session, microbench real, hands blind

Built and measured inside the standing reserves: no Proxy (item 113), no content hash,
no clone or freeze of the caller's map (item 25). The mechanism is a one-cell per-session
memo keyed by strict ordered key/value equality
over primitive values, for the application that keeps one reusable unfrozen map — the case
the identity-keyed `_blocks` cache (item 6) cannot serve because `Object.isFrozen` fails,
and item 119's frozen writeHead view does not cover. Two defects the campaign probes caught
in the first version, both fixed before measurement: `memoLookup` returned null on a miss
while the commit was gated on the lookup result, so the cell never committed and the tests
passed vacuously (everything re-encoded every response; the disable path was the only
observable state); and `memoRefreshDate` wrote `fields[len-2]`, the field NAME slot, where
the generated date is the 2-slot tail of the triple-stride fields array — the replay died
with PROTOCOL_ERROR.

A hit requires an unfrozen source map with no sensitiveHeaders symbol, no pending size
update, identical trailer/sendDate/info/request/strict flags, equal key count and strict
equality of every key and value in order; any non-primitive value makes the call
ineligible. A hit skips parse() and skips encoding while epoch/stamp (and onceCount on the
client) still match; a date-second or epoch move re-encodes from the cached parse result,
refreshing the generated date without re-running validation. Four consecutive eligible
misses disable the comparison for the session's life, so unique-per-response traffic keeps
the old cost.

The measurement: on a real session, `prepare()` over the same 3-field unfrozen map,
CPU-pinned, 3 ABBA rounds in one process — the memo-hit path runs 122 ns/op against the
full path's 224 ns/op; the ceiling is ~100 ns/op, ~2.3% of the compat 0B hand's 4.4 µs/req,
under the ±10% per-session spread, so no A/B hand can show it. Paired ABBA at the hand
granularity (saved file copies, one session, 3 rounds × 4 runs, `taskset` pinned): compat
0B UNFROZEN 4.44 vs 4.37 µs/req (+1.6%), compat 16 kB UNFROZEN 8.14 vs 8.06 (+1.0%),
stream 0B UNFROZEN 1.23 vs 1.20 (+2.5%) — all inside spread, direction negative; no hand
showed a win. Guards held: compat 0B UNIQ 5.31 vs 5.23 (+1.5%, the adaptive disable
works), compat 0B FROZEN 4.49 vs 4.30 (+4.5%, session drift, path untouched). The client
headers-only hand read 3.59 vs 3.31 µs/req (+8.3%), 5/6 ordered pairs worse with nearly
disjoint spreads; a 4-round attribution swapping only the client file did not reproduce it
(overlapping spreads), so the client file alone is not the cause.

Shipped on the same standard as items 122–124: the microbench carries the effect, the
hands are inside noise, and the mechanism is additive infrastructure for the unfrozen case
the identity cache cannot serve, with the adaptive disable bounding what unique traffic
pays. The UNFROZEN bench hand (472b837) in `bench/h2lean-h2.js` and `bench/prof-h2.js` is
the reusable-unfrozen-map case both arms serve.

### 120. Keep the WeakMap for `_blocks`; an identity Map buys nanoseconds and costs eviction machinery

Re-measure of the block-cache lookup line at the exact call shape (`bench/micro/weakmap-vs-map-blocks.js`, CPU-pinned, 6 ABBA rounds in fresh children, WeakMap arm against a plain identity-keyed Map, built-in noise calibration case where both arms run identical code). The per-op deltas are single nanoseconds: `get` hit 4.22 vs 2.63 ns, `get` miss 3.86 vs 2.95, `delete` miss 3.32 vs 3.49, `delete` hit 26.07 vs 27.94; the composed miss line (get + `Object.isFrozen` + delete) 15.15 vs 14.90 ns (−1.7%), the hit line 13.74 vs 12.42 (−9.6%, ~1.3 ns); the calibration case reads +0.3%. An earlier ~100 ns WeakMap figure belongs to a different question — the staging pool, where weakness could not do the eviction job because the pool must hold its buffers — and does not transfer here. The line runs once per response among several microseconds of work, and a Map would need explicit eviction machinery (a purge sweep on the hot path or a leak of header maps); WeakMap keeps.


## D. Closed without measurement — located, not taken, nothing claimed

Each reserve is closed without a measurement because its case fails before the bench would run: the cost is owned by an interface or a budget the library already chose. Re-opening one needs the paired proof of section C plus the design change it touches.

- **Decoder `byName` full-index linear scan on a miss.** Item 61's verdict stands: measured tables hold ~6 live entries, the scan sits inside noise, and the reserve exists only at 50+ names. Re-open with a materially larger encoder table (item 61's open verdict), not alone.
- **Compat response headers and the block cache.** `writeHead` hands over `res._headers`, a mutable map by node's contract, so identity-keyed caching (item 6) cannot apply. The optional field-hash side cache was considered and not built; a contract change is a product decision.
- **Second copy of a shape-hit `flat`.** The copy is item 73's parity decision (guarding on listener counts measured slower), and merging `raw` and `flat` into one array hands the same object to the application and the response fields at once. Re-open only with the mutation-rights question for `responseHeaders` (DIVERGENCES-adjacent, open question).
- **`walkStagedFrames` + `purgePlan` on every stream refusal.** The walk pays per refusal and is bounded by the output batch, already capped by the rapid-reset and refusal budgets; the dirty-batch shortcut answers a niche shape with no measured load reaching it.

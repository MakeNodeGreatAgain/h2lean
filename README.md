<div align="center">

<img src="assets/banner.svg" alt="h2lean banner" width="720">

### The pure-JavaScript HTTP/2 stack for Node.js

**Drop-in replacement for `node:http2` — without the nghttp2 C layer.**

[![npm](https://img.shields.io/badge/npm-v0.24.4-cb3837)](https://www.npmjs.com/package/h2lean)
[![node](https://img.shields.io/badge/node-%E2%89%A520-339933)](https://nodejs.org)
[![dependencies](https://img.shields.io/badge/dependencies-0-brightgreen)](package.json)
[![license](https://img.shields.io/badge/license-Apache--2.0-blue)](LICENSE)

Up to **6.12× less CPU per request** and **4.96× more requests per second** than `node:http2` — measured, paired, and reproducible. Outperforms even uWebSockets (C++) at header-bound HTTP/2 workloads.

</div>

---

## 📑 Table of Contents

- ⚡ [Why h2lean?](#-why-h2lean)
- 🏎 [Performance](#-performance)
- 🔌 [Compatibility — Drop-in Replacement](#-compatibility--drop-in-replacement)
- 📦 [Installation](#-installation)
- 🚀 [Getting Started](#-getting-started)
  - [Server — the `(req, res)` API](#server--the-req-res-api)
  - [Server — the raw `Http2Stream` API](#server--the-raw-http2stream-api)
  - [Secure server (h2s / TLS)](#secure-server-h2s--tls)
  - [Client — `connect()`](#client--connect)
  - [Fastify and other frameworks](#fastify-and-other-frameworks)
  - [h2lean as the HTTP/2 client of an undici `fetch`](#h2lean-as-the-http2-client-of-an-undici-fetch)
  - [Monkey-patching for frameworks without injection](#monkey-patching-for-frameworks-without-injection)
- 🛠 [Advanced Tuning](#-advanced-tuning)
- 🔒 [Security](#-security)
- ⚠ [Known Divergences](#-known-divergences)
- 📚 [Documentation](#-documentation)
- 🤝 [Contributing](#-contributing)
- ⚖ [License](#-license)

## ⚡ Why h2lean?

Node's native `node:http2` (stable since v10.10.0) has a fundamental architectural constraint: every HTTP/2 frame crosses the JS ↔ C++ boundary between V8 and bundled nghttp2. Frame dispatch, HPACK encoding/decoding, and flow-control bookkeeping all pay for that crossing — on every single frame of every single request.

**h2lean removes the crossing entirely.** The entire protocol — frame parsing, HPACK (RFC 7541), flow control, connection state machines — lives in pure JavaScript, tuned item by item against measured data ([OPTIMIZATION.md](./OPTIMIZATION.md), 35 numbered techniques). Zero native code, zero runtime dependencies.

The result is a library that keeps `node:http2`'s exact public surface while spending dramatically less CPU per request. Perfect for:

- 🧩 **Microservices** — header-heavy service-to-service traffic is where the gap is widest
- 📡 **gRPC servers** — many small streams, all header-bound
- 🤖 **AI backends** — long-lived streams, high connection counts, every CPU cycle matters
- 🔁 **Behind a reverse proxy** — pair h2lean with an HTTP/2-terminating edge and stop paying for HTTP/1.1

## 🏎 Performance

Every number below is `node`'s own per-request CPU time (μs/req, read inside the process — the metric that travels) or requests per second, measured with [h2load](https://nghttp2.org/documentation/h2load.1.html) against ten honest responder arms on the same machine in the same session. Ratios are against **`node:http2 (stream)`**, the raw API you are replacing; the h2lean comparison baseline is **`h2lean (stream, batch ticks)`** — batch ticks is the most common real-world scenario, reachable with a one-line server option and no handler changes. Full methodology, both server and client results, caveats and re-run instructions: **[PERFORMANCE.md](./PERFORMANCE.md)**.

**Server, headers-only workload** (the workload HTTP/2 exists for):

| Server | μs/req | req/s | CPU vs `node:http2 (stream)` |
|---|--:|--:|--:|
| node:http (HTTP/1.1) | 7.56 | 135,854 | 0.96× |
| uWebSockets C++ (HTTP/1.1) | 5.14 | 194,339 | 1.42× |
| node:http2 (stream API) | 7.28 | 180,179 | 1.00× |
| node:http2 (compat API) | 11.15 | 117,840 | 0.65× |
| h2lean (compat API) | 4.42 | 360,448 | 1.65× |
| **h2lean (stream, batch ticks)** | **1.19** | **893,803** | **6.12×** |

That is **4.96× more requests per second** and **6.12× less CPU per request** than `node:http2 (stream)` — the headline numbers from [PERFORMANCE.md](./PERFORMANCE.md).

**Server, with response body:** 16 kB — **3.11× less CPU** than `node:http2 (stream)` ([PERFORMANCE.md](./PERFORMANCE.md)). 256 kB — parity, as expected: the work is body-bound, and h2lean does not win by cutting corners.

**Client, same-server paired measurement** (`h2lean.connect()` vs `node:http2.connect()`, driven against nghttpd):

| Workload | node client μs/req | h2lean client μs/req | Advantage |
|---|--:|--:|---|
| Headers only | 10.23 | **2.82** | 3.63× |
| 16 kB | 18.66 | **10.38** | 1.80× |
| 256 kB | 106.57 | 127.86 | within noise |

> 💡 **Re-measure before quoting.** The project's own rule: an unpaired before/after run cannot separate a change from noise. Both benchmark matrices re-run with one command (`npm run bench:showcase`, `npm run bench:client`) — [bench/](./bench) has the arms, [CONTRIBUTING.md §3](./CONTRIBUTING.md#3-performance-work) has the method.

## 🔌 Compatibility — Drop-in Replacement

Compatibility target is the **public surface** of `node:http2`: names, argument shapes, event orders, wire-visible frame sequences, `rstCode`/`goawayCode` numbers — verified differentially. The test suite runs the **same application scripts** against both `node:http2` and h2lean and compares the transcripts ([test/diff-harness.js](./test/diff-harness.js)); [h2spec](https://github.com/summerwind/h2spec) conformance is 146/146 — the same verdict node's own HTTP/2 receives.

```diff
- const http2 = require('node:http2');
+ const http2 = require('h2lean');

  const server = http2.createServer((req, res) => {
    res.end('hello world');
  });
  server.listen(8080);
```

Same class names (`Http2Session`, `Http2Stream`, `Http2ServerRequest`, `Http2ServerResponse`), same event names, same `Http2Session` and settings semantics, all 240 protocol constants re-exported from `node:http2` itself — user code that compares `error.code !== http2.constants.NGHTTP2_ENHANCE_YOUR_CALM` keeps working unchanged. Both transports on both sides: `createServer` (h2c), `createSecureServer` (h2s), `connect()` over cleartext and TLS with node's ALPN rules, and `performServerHandshake()` to run a server session over a socket you already hold.

Where behavior deliberately differs from node, it is **documented, measured, and pinned by tests** — never silent. Known divergences: [DIVERGENCES.md](./DIVERGENCES.md).

## 📦 Installation

```bash
npm install h2lean
```

Requires Node.js **≥ 20** (verified against v22, 24 and 26). Zero runtime dependencies — `lib/` imports nothing but `node:` builtins.

## 🚀 Getting Started

### Server — the `(req, res)` API

The compat API feels like HTTP/1.1 but speaks HTTP/2 — this is what replaces `node:http2` in an existing application:

```javascript
const http2 = require('h2lean');

const server = http2.createServer((req, res) => {
  // req is an Http2ServerRequest, res is an Http2ServerResponse
  res.writeHead(200, { 'content-type': 'text/plain' });
  res.end('hello from h2lean');
});

server.listen(8080);
```

### Server — the raw `Http2Stream` API

Maximum throughput: skip the compat objects entirely and work with streams and header maps:

```javascript
const http2 = require('h2lean');

const server = http2.createServer();

server.on('stream', (stream, headers) => {
  stream.respond({ ':status': 200, 'content-type': 'text/plain' });
  stream.end('hello from the stream API');
});

server.listen(8081);
```

### Secure server (h2s / TLS)

```javascript
const http2 = require('h2lean');

const server = http2.createSecureServer({
  key: require('fs').readFileSync('key.pem'),
  cert: require('fs').readFileSync('cert.pem')
});

server.on('stream', (stream, headers) => {
  stream.respond({ ':status': 200 });
  stream.end('secure h2');
});

server.listen(8443);
```

TLS decisions stay delegated to `node:tls` — ALPN is pinned to `h2` exactly the way node does it, and certificate handling is node's, not ours.

### Client — `connect()`

```javascript
const http2 = require('h2lean');

const session = http2.connect('http://localhost:8080');

const req = session.request({ ':path': '/', ':method': 'GET' });
req.on('response', (headers) => {
  console.log('status:', headers[':status']);
});
req.setEncoding('utf8');
req.on('data', (chunk) => console.log(chunk));
req.on('end', () => session.close());

req.end();
```

Works over `https://…` too — the client speaks both h2c and h2s.

### Fastify and other frameworks

Any framework that lets you hand it a server instance takes h2lean in two lines. Fastify's [`serverFactory`](https://fastify.dev/docs/latest/Reference/Server/#serverfactory):

```javascript
const Fastify = require('fastify');
const h2lean = require('h2lean');

const fastify = Fastify({
  http2: true,
  serverFactory: (handler) => {
    return h2lean.createServer((req, res) => handler(req, res));
  }
});

fastify.get('/', async () => ({ hello: 'from h2lean under Fastify' }));
fastify.listen({ port: 8080 });
```

### h2lean as the HTTP/2 client of an undici `fetch`

`connect()` is the client surface, but an application rarely calls it — it calls `fetch` or `undici.request` and never sees the transport. Monkey-patching `node:http2` is one way to put h2lean there; the cleaner way is undici's own seam: **every** request above undici's API funnels through one method, `Dispatcher#dispatch(options, handler)`. Subclass `Dispatcher`, answer that method with `h2lean.connect()`, and `request()`, `fetch()`, `pipeline()`, an `Agent` or a `RetryAgent` on top all run on h2lean's HTTP/2 — frame parsing, HPACK and flow control are ours, undici's machinery untouched. No global patch, and the choice is per call site:

```javascript
const h2lean = require('h2lean');
const { Dispatcher, fetch } = require('undici');

class H2leanDispatcher extends Dispatcher {
  // The single seam. `handler` is undici's (onRequestStart, onResponseStart,
  // onResponseData, onResponseEnd, onResponseError); the controller handed to it
  // is ours — pause()/resume() is undici's backpressure (it becomes flow-control
  // credit) and abort() is an AbortSignal (it becomes RST_STREAM).
  dispatch (options, handler) {
    const stream = this.sessionFor(new URL(options.origin)) // one h2lean session per origin
      .request(/* ':method', ':path', ':scheme', ':authority', then the fields */);
    // ... five stream events forwarded to the handler, the body written, return true
  }
}

const res = await fetch('http://localhost:8080/', { dispatcher: new H2leanDispatcher() });
```

[`examples/undici-h2-client.js`](./examples/undici-h2-client.js) is the complete version — 268 lines, 56 of them comments — and its peer is node's **own** `node:http2` server, so every 200 is node's nghttp2 accepting what h2lean's client put on the wire. It covers the controller contract, `AbortSignal` → `RST_STREAM`, string/`Readable`/async-iterable request bodies, trailers, session reuse, and undici's `connect`/`disconnect` events:

```
event connect      -> http://127.0.0.1:52108
undici.request GET -> 200 via node:http2 "hello from node:http2 (method=GET, x-test=kept)\n"
fetch POST /echo   -> 200 "round trip"
streaming POST     -> 200 "chunk-1:chunk-2:chunk-3" trailer {"x-checksum":"ok"}
connections used   -> 1 socket, 3 streams
cancel via signal  -> AbortError: This operation was aborted
event disconnect   -> http://127.0.0.1:52108
```

undici also has its own HTTP/2 (`allowH2: true` on a `Client` over TLS, `H2CClient` over cleartext) — what it has no way to do is select somebody else's protocol engine, until you replace the `Dispatcher`. For the other direction, h2lean as the server speaking to a third-party client, the test suite and `npm run spec` are the interop gate.

### Monkey-patching for frameworks without injection

If a framework requires `node:http2` internally and offers no injection point, patch the builtin's exports **before anything else loads** — every later `require('node:http2')` receives the same (mutated) module object:

```javascript
// patch.js — require this first: node -r ./patch.js app.js
const nodeHttp2 = require('node:http2');
const h2lean = require('h2lean');

nodeHttp2.createServer = h2lean.createServer;
nodeHttp2.createSecureServer = h2lean.createSecureServer;
nodeHttp2.connect = h2lean.connect;
```

## 🛠 Advanced Tuning

- ♻️ **Freeze reusable header objects.** `Object.freeze()` on a header set enables h2lean's per-connection response-block cache — the HPACK bytes are encoded once and copied afterwards. Measured **~25% CPU saved** on a headers-only workload ([PERFORMANCE.md](./PERFORMANCE.md)):

  ```javascript
  const HEADERS = Object.freeze({ ':status': 200, 'content-type': 'application/json' });
  server.on('stream', (stream) => stream.respond(HEADERS));
  ```

- ⚡ **Batch deferred callbacks with `batchNextTick: true`.** Every callback the session would schedule with `process.nextTick` goes through one shared pump — one real tick per event-loop turn instead of one per callback. Measured −3.8% CPU on the stream arm at headers-only; the compat arm at saturation showed no gain, which is why the default stays node's own tick. **Use it when your handlers do not rely on `AsyncLocalStorage` inside deferred callbacks and do not interleave their own `process.nextTick()` calls with the session's** — the pump runs deferred callbacks in its own async context and drains them as one queue entry, so it cannot preserve a foreign tick's position between two of ours or the caller's `AsyncLocalStorage` context. If neither applies (the most common case), set the flag to `true` ([OPTIMIZATION.md](./OPTIMIZATION.md), item 47):

  ```javascript
  const server = http2.createServer({ batchNextTick: true });
  const session = http2.connect('http://localhost:8080', { batchNextTick: true });
  ```

- ⚡ **Batch the deferred auto-close with `batchImmediates: true`.** The one `setImmediate` h2lean pays on — the deferred close of an unread upload — goes through the same kind of shared pump, one real immediate per check phase instead of one per request. A paired ABBA against `node:http2` measured a small win on plain 32 KiB uploads (−2.9%, 6/8 rounds) but did not reproduce the prototype's TLS win (TLS 32 KiB inside noise, +0.9%, 3/8, with ~11% native drift on that arm); see [CHANGELOG.md](./CHANGELOG.md). Independent of `batchNextTick`. **Use it on upload-heavy servers whose handlers do not interleave their own `setImmediate()` calls with the session's and do not rely on `AsyncLocalStorage` inside deferred callbacks** — the pump runs deferred callbacks in its own async context and coalesces them into one check phase, so a foreign immediate scheduled between two of ours moves to the end of the generation and per-request turn boundaries collapse (the full difference list is in `lib/fast-immediate.js`). `H2LEAN_BATCH_IMMEDIATES=1` turns it on wherever the option is undefined; an explicit `false` wins:

  ```javascript
  const server = http2.createServer({ batchImmediates: true });
  const session = http2.connect('http://localhost:8080', { batchImmediates: true });
  ```

- 🤝 **Share frozen request headers with `shareHeaders: true` (server).** The application is handed one frozen, per-shape headers object, so byte-identical request blocks skip object construction. Measured ~200 ns saved per repeating request (−28% CPU on repeating blocks), but **+7% on varying ones** — production traffic with a trace-id per request sits in the second column. **Use it when your requests repeat the same header block and your handlers only read `req.headers`. Do not use it if any handler writes to `req.headers`** — with this option the object is frozen and shared across requests of the same shape, so a write throws a `TypeError` instead of changing just that one request (node lets applications rewrite `req.headers` freely). The option is off by default because that mutability is part of node's public contract ([OPTIMIZATION.md](./OPTIMIZATION.md), item 22):

  ```javascript
  const server = http2.createServer({ shareHeaders: true }, (req, res) => {
    // req.headers is frozen and shared across requests of the same shape.
    // Reading is fine; writing throws. Do not mutate it.
    res.end('ok');
  });
  ```

  The client needs no such option: `connect()` already caches the encoded request block by the identity of the headers object you pass to `request()`. Reuse one frozen object across requests and you get the same effect — that is what the `h2lean client (frozen headers)` benchmark arm measures.

- 🧊 **Keep `sentHeaders` lazy with `lazySentHeaders: true` (server).** By default `respond()` snapshots an unfrozen object-form header map synchronously, the way node copies it into `kSentHeaders` — a later write to your map is then invisible in `stream.sentHeaders`. Arrays and frozen maps stay lazy on both stacks (node folds arrays at the getter; a frozen map cannot change). `lazySentHeaders: true` restores h2lean's old getter-time view for every form, so a write to the caller's map *after* `respond()` shows up in `sentHeaders`. **Use it only when you never mutate a header map after `respond()` and want the last bit of throughput on a mutable-map workload** — the eager copy is not free: paired h2load A/B (64 clients, 8 threads, ABBA 6 s rounds, `--uniq`) measured 1.60–1.72 µs/req lazy against 1.87–1.97 µs/req eager (+0.30 µs/req, +18%); the frozen path built zero views over 5.05 M responses, so the cost lands only on the mutable shape it exists for. Off by default because node's snapshot is part of the public contract ([test/sent-headers-snapshot.test.js](./test/sent-headers-snapshot.test.js)). Accepted by `createServer`, `createSecureServer` and `performServerHandshake`:

  ```javascript
  const server = http2.createServer({ lazySentHeaders: true }, (req, res) => {
    res.end('ok');
  });
  ```

- ⚡ **Borrow one shared socket read buffer with `ephemeralBuffers` (opt-in).** By default h2lean hands the application the buffers node read off the socket, which stay valid for as long as you keep them — the same contract as node. `ephemeralBuffers: true` allocates one 64 KiB slab; a positive integer allocates a slab of that size with `allocUnsafeSlow` (a smaller slab trades more read callbacks for less RAM); a caller-owned `Buffer` is used as-is, with no allocation. On the server (`createServer`, `createSecureServer`, `performServerHandshake`) the slab is shared by every accepted connection, so the option costs one buffer per server rather than one per connection. On the client (`connect()`) it is one slab per session; a caller-owned `Buffer` may be shared across sessions because parsing is synchronous. Streams receive views into the slab. A `data` chunk is valid only until your callback returns: the next read on that connection overwrites it (on the server, on **any** connection). Set `stream.borrowBuffers = false` synchronously in the `'stream'` handler — or `req.borrowBuffers = false` on a client request stream — before the first DATA, for streams whose chunks must outlive the callback — those get an `allocUnsafeSlow` copy before delivery. With no slab installed, a stream-level `borrowBuffers = true` alone does nothing. Split HEADERS blocks are copied before decoding, so header objects are unaffected. Invalid values throw `ERR_INVALID_ARG_VALUE` at creation. The paired measurements below are **server-only**; no paired CPU claim is made for the client option. Paired h2load A/B on node v26.15.0 (64 clients, 8 threads, 8 s, ABBA 3 rounds, `GC=1`, bodies read by both arms) measured **18.92 → 10.54 µs/req (−44%)** on `plain-up32k`, **62.34 → 30.59 µs/req (−51%)** on `plain-up128k`, and **33.78 → 23.67 µs/req (−30%)** on `tls-up32k`; GC time fell from 3.9% to 2.1%, 3.6% to 0.8% and 2.5% to 0.9% respectively. The native drift sensor stayed within ±8% and each arm's own spread was 6–30%, so the gains are well outside noise. **Off by default because the borrowed view breaks node's buffer-lifetime contract — enable it only when your `data` handler consumes each chunk before returning** ([test/ephemeral-buffers.test.js](./test/ephemeral-buffers.test.js), [test/client/client-ephemeral-buffers.test.js](./test/client/client-ephemeral-buffers.test.js)).

- ♻️ **Recycle staging buffers with `reuseBuffers` / `stagingPool`.** Completed output buffers return to a pool through the socket write callback instead of being allocated per batch. `reuseBuffers` defaults to true on both sides; set it to `false` for allocate-per-batch. `connect()` also accepts `stagingPool` to share one pool across sessions (a server owns one pool for all its sessions). This is a steady-state memory bound, not a CPU win — measured several-fold lower `arrayBuffers` on both sides ([OPTIMIZATION.md](./OPTIMIZATION.md), items 69 and 71):

  ```javascript
  const pool = [];
  const session = http2.connect('http://localhost:8080', { stagingPool: pool });
  // createServer({ reuseBuffers: false }) opts out of pooling on the server
  ```

- 📏 **Raise `initialWindowSize`** for high-throughput downloads (see the [settings object reference](https://nodejs.org/api/http2.html#settings-object)) — default flow-control windows are conservative and will throttle bulk transfer.
- 📈 **Raise the client connection window with `setLocalWindowSize()`** for bulk downloads. The default 65535-byte connection window makes the client grant connection credit roughly every 32 KiB received; a 1 MiB window cuts those WINDOW_UPDATE frames ~16×. Measured on v26.15.0 with a 256 KiB body at 8×64 concurrency against nghttpd (4 MiB windows), median CPU per request fell from 123.060 to 71.959 µs on h2lean (1.71×, 4.3%/16.2% spread) — outside the run-to-run spread. On `node:http2` the same change was 110.851 → 105.363 µs (1.05×), inside the 38.1% spread, so no node gain is claimed. Call it on `'connect'`: node throws a `TypeError` before that event because its native handle does not exist yet, while h2lean accepts the earlier call ([DIVERGENCES.md](./DIVERGENCES.md), entry 40):

  ```javascript
  const session = http2.connect('http://localhost:8080');
  session.on('connect', () => session.setLocalWindowSize(2 ** 20));
  ```

- 🌊 **Prefer more streams per connection over more connections.** HPACK state, one staging buffer and one dynamic table are per-connection: amortize them by multiplexing, not by fanning out sockets.
- 🔍 **Read the playbook.** [OPTIMIZATION.md](./OPTIMIZATION.md) documents 35 measured techniques — and the ones that were tried and rejected, so you don't re-invent them.

## 🔒 Security

h2lean terminates **untrusted bytes from the internet** and turns them into objects your application trusts — the threat model is treated as the primary design constraint ([SECURITY.md](./SECURITY.md)):

- 🛡️ **Every denial-of-service limit matches nghttp2** (the engine inside node) or was measured against a live node server — a peer's budget against node is its budget against h2lean: SETTINGS-entry cap (CVE-2020-11080), CONTINUATION cap (CVE-2024-28182), rapid-reset budget (CVE-2023-44487), outbound staging, parked-stream and history bounds.
- 🚫 **Request-smuggling defense by construction** (RFC 9113 §10.3): field names must be lower-case tokens, values may not carry NUL/CR/LF, connection-specific fields are refused in both directions — all refused at encode time, *before a single octet reaches the wire*. This is a deliberate, measured divergence from node in the strict direction ([DIVERGENCES.md](./DIVERGENCES.md), entry 19).
- ✅ **Verified, not assumed:**
  - **919 tests** — application scripts run against both `node:http2` and h2lean, transcripts compared;
  - **h2spec 146/146** — full RFC 9113/7541 conformance, same verdict as node's own HTTP/2 (`npm run spec`);
  - **mutation-tested guards** — every defensive limit is rewritten in place and proven to fail the suite ([tools/mutate-guards.js](./tools/mutate-guards.js)).

## ⚠ Known Divergences

The core surface is implemented: server (stream + compat), client (`connect`),
`performServerHandshake`, and server push (`pushStream` / PUSH_PROMISE reception).
None of the remaining gaps silently returns a wrong answer: a missing method is
`undefined`, so calling it throws `TypeError`, never a fabricated result.

Every known divergence — its scenario, node's measured behaviour, h2lean's
behaviour and the reason it is not implemented — is recorded in
[DIVERGENCES.md](./DIVERGENCES.md). That file is the single home for this
material; it is a decision record, not a to-do list.

## 📚 Documentation

| Document | What it holds |
|---|---|
| [PERFORMANCE.md](./PERFORMANCE.md) | 🏎️ Benchmarks: methodology, full tables, caveats, re-run commands |
| [DIVERGENCES.md](./DIVERGENCES.md) | 🔀 Every known divergence from node, measured and explained |
| [SECURITY.md](./SECURITY.md) | 🔒 Threat model, every hardening limit, known gaps — stated plainly |
| [OPTIMIZATION.md](./OPTIMIZATION.md) | 🔬 All 35 measured optimization techniques (and rejected ones) |
| [CHANGELOG.md](./CHANGELOG.md) | 📋 Release history, Keep-a-Changelog format |
| [CONTRIBUTING.md](./CONTRIBUTING.md) | 🧪 Testing, benchmarking and commit rules for contributors |

## 🤝 Contributing

Contributions are welcome! The project holds itself to an unusual standard and expects the same from patches:

- **"node behaves this way" needs proof** — read from node's bundled source or measured off a live server, not recalled ([AGENTS.md §3](./AGENTS.md#3-how-to-find-out-what-node-actually-does)).
- **"it's faster" needs a paired benchmark** — same session, same shape, ABBA-interleaved.
- `npm test` (919 tests) and `npm run lint` must be green before a commit lands.

Good first contributions: fuzzing harness (start from [tools/probe-wire.js](./tools/probe-wire.js)), more differential scenarios in [test/](./test), documentation.

## ⚖ License

[Apache-2.0](./LICENSE)

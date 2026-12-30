<div align="center">

<img src="assets/banner.svg" alt="h2lean banner" width="720">

### The pure-JavaScript HTTP/2 stack for Node.js

**Drop-in replacement for `node:http2` — without the nghttp2 C layer.**

[![npm](https://img.shields.io/badge/npm-v0.27.16-cb3837)](https://www.npmjs.com/package/h2lean)
[![node](https://img.shields.io/badge/node-%E2%89%A520-339933)](https://nodejs.org)
[![dependencies](https://img.shields.io/badge/dependencies-0-brightgreen)](package.json)
[![license](https://img.shields.io/badge/license-Apache--2.0-blue)](LICENSE)

Up to **5.4× less CPU per request** and **4.3× more RPS** than `node:http2` — measured, paired, and reproducible. Outperforms even uWebSockets (C++) at some real-world workloads.

</div>

---

- ⚡ [Why h2lean?](#-why-h2lean)
- 🏎 [Performance](#-performance)
- 🔌 [Compatibility — Drop-in Replacement](#-compatibility--drop-in-replacement)
- 📦 [Installation](#-installation)
- 🚀 [Getting Started](#-getting-started)
  - [Fastify and other frameworks](#fastify-and-other-frameworks)
  - [h2lean as the HTTP/2 client of an undici `fetch`](#h2lean-as-the-http2-client-of-an-undici-fetch)
  - [Monkey-patching for frameworks without injection](#monkey-patching-for-frameworks-without-injection)
- 🛠 [Advanced Tuning](#-advanced-tuning)
- 🔒 [Security](#-security)
- 📚 [Documentation](#-documentation)
- 🤝 [Contributing](#-contributing)
- ⚖ [License](#-license)

## ⚡ Why h2lean?

Node's native `node:http2` has a fundamental architectural constraint: every HTTP/2 frame crosses the JS ↔ C++ boundary between V8 and bundled nghttp2. Frame dispatch, HPACK encoding/decoding, and flow-control bookkeeping all pay for that crossing — on every single frame of every single request.

**h2lean removes the crossing entirely.** The entire protocol — frame parsing, HPACK (RFC 7541), flow control, connection state machines — lives in pure JavaScript, tuned item by item against measured data ([OPTIMIZATION.md](./OPTIMIZATION.md), 103 numbered entries). Zero native code, zero runtime dependencies.

The result is a library that keeps `node:http2`'s exact public surface while spending dramatically less CPU per request. Perfect for:

- 🧩 **Microservices** — header-heavy service-to-service traffic is where the gap is widest
- 📡 **gRPC servers** — many small streams, all header-bound
- 🤖 **AI backends** — long-lived streams, high connection counts, every CPU cycle matters
- 🔁 **Behind a reverse proxy** — pair h2lean with an HTTP/2-terminating edge and stop paying for HTTP/1.1

## 🏎 Performance

Every number below is `node`'s own per-request CPU time or RPS, measured with [h2load](https://nghttp2.org/documentation/h2load.1.html) against honest responder arms on the same machine in the same session. Ratios are against **`node:http2 (stream)`**, the raw API you are (probably) replacing; the h2lean comparison baseline is **`h2lean (stream, batch ticks)`** — batch ticks is the most common real-world scenario, reachable with a one-line server option and no handler changes.

**Server, headers-only workload** (the workload HTTP/2 exists for):

| Server | μs/req | req/s | CPU vs `node:http2 (stream)` |
|---|--:|--:|--:|
| node:http (HTTP/1.1) | 8.03 | 128,490 | 0.91× |
| uWebSockets C++ (HTTP/1.1) | 5.12 | 195,628 | 1.43× |
| node:http2 (stream API) | 7.32 | 178,595 | 1.00× |
| node:http2 (compat API) | 11.35 | 112,085 | 0.64× |
| h2lean (compat API) | 5.22 | 304,784 | 1.40× |
| **h2lean (stream, batch ticks)** | **1.36** | **775,368** | **5.38×** |

That is **4.34× more requests per second** and **5.38× less CPU per request** than `node:http2 (stream)` — the headline numbers from [PERFORMANCE.md](./PERFORMANCE.md).

**Server, with response body:** 16 kB — **2.92× less CPU** than `node:http2 (stream)` ([PERFORMANCE.md](./PERFORMANCE.md)). 256 kB — parity, as expected: the work is body-bound, and h2lean does not win by cutting corners.

**Client, same-server paired measurement** (`h2lean.connect()` vs `node:http2.connect()`, driven against nghttpd):

| Workload | node client μs/req | h2lean client μs/req | Advantage |
|---|--:|--:|---|
| Headers only | 10.33 | **2.79** | 3.70× |
| 16 kB | 18.69 | **9.73** | 1.92× |
| 256 kB | 110.20 | **92.30** | 1.19× |

## 🔌 Compatibility — Drop-in Replacement

Compatibility target is the **public surface** of `node:http2`: names, argument shapes, event orders, wire-visible frame sequences, `rstCode`/`goawayCode` numbers — verified differentially. The test suite runs the **same application scripts** against both `node:http2` and h2lean and compares the transcripts ([test/diff-harness.js](./test/diff-harness.js)); [h2spec](https://github.com/summerwind/h2spec) 2.6.0 is run differentially against node on h2c and TLS (`npm run spec`).

```diff
- const http2 = require('node:http2');
+ const http2 = require('h2lean');

  const server = http2.createServer((req, res) => {
    res.end('hello world');
  });
  server.listen(8080);
```

Same event names, same `Http2Session` and settings semantics, all 240 protocol constants re-exported from `node:http2` itself. Both transports on both sides: `createServer` (h2c), `createSecureServer` (h2s), `connect()` over cleartext and TLS with node's ALPN rules, and `performServerHandshake()` to run a server session over a socket you already hold.

Where behavior deliberately differs from node, it is **documented, measured, and pinned by tests**; every known divergence is recorded in [DIVERGENCES.md](./DIVERGENCES.md).

## 📦 Installation

```bash
npm install h2lean
```

Requires Node.js **≥ 20** (verified against v22, 24 and 26). Zero runtime dependencies — `lib/` imports nothing but `node:` builtins.

## 🚀 Getting Started

Server and client API fully satisfies Node's [core API](https://nodejs.org/api/http2.html#core-api), any framework should work as expected after replacing the default `node:http2`.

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

Subclass undici's `Dispatcher` and answer `dispatch()` with `h2lean.connect()` — then `request()`, `fetch()`, `pipeline()`, `Agent` and `RetryAgent` all run on h2lean, per call site, with no global patch. Complete runnable example against node's own `node:http2` server: [`examples/undici-h2-client.js`](./examples/undici-h2-client.js).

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

- ♻️ **Freeze reusable header objects — `Object.freeze()`**
  - **Use when:** the same header set is reused across responses — enables the response-block cache (~25% CPU saved on a headers-only workload, [PERFORMANCE.md](./PERFORMANCE.md)).
  - **Don't use when:** headers change per response.
  ```javascript
  const HEADERS = Object.freeze({ ':status': 200, 'content-type': 'application/json' });
  const server = http2.createServer();
  server.on('stream', (stream) => stream.respond(HEADERS));
  ```

- ⚡ **Batch deferred callbacks — `batchNextTick: true`**
  - Server or client option; also `H2LEAN_BATCH_TICKS=1` where the option is left undefined.
  - **Use when:** handlers do not rely on `AsyncLocalStorage` inside deferred callbacks and do not interleave their own `process.nextTick()` calls with the session's. Measured −3.8% CPU on headers-only stream traffic; no gain on the compat arm ([OPTIMIZATION.md](./OPTIMIZATION.md), item 47).
  - **Don't use when:** deferred callbacks depend on the caller's `AsyncLocalStorage` context, or a foreign `process.nextTick()` must keep its position between two of the session's — the pump runs deferred callbacks in its own async context as one queue entry.
  ```javascript
  const server = http2.createServer({ batchNextTick: true });
  const session = http2.connect('http://localhost:8080', { batchNextTick: true });
  ```

- ⚡ **Batch the deferred auto-close — `batchImmediates: true`**
  - Server or client option; also `H2LEAN_BATCH_IMMEDIATES=1` where the option is left undefined. Independent of `batchNextTick`.
  - **Use when:** upload-heavy servers whose handlers do not interleave their own `setImmediate()` calls with the session's and do not rely on `AsyncLocalStorage` inside deferred callbacks. Small win on plain 32 KiB uploads (−2.9%, 6/8 rounds); TLS 32 KiB was inside noise, so no TLS claim ([CHANGELOG.md](./CHANGELOG.md)).
  - **Don't use when:** handlers schedule their own `setImmediate()` calls or use `AsyncLocalStorage` in deferred callbacks — the pump coalesces callbacks into one check phase in its own async context, so foreign immediates move to the end of the generation and per-request turn boundaries collapse (see `lib/fast-immediate.js`).
  ```javascript
  const server = http2.createServer({ batchImmediates: true });
  const session = http2.connect('http://localhost:8080', { batchImmediates: true });
  ```

- 🌊 **Ceiling of the outbound staging batch — `maxOutBatch: 524288`**
  - Server or client option; default 256 KiB, values below 16384 clamp to 16384 (one RFC 9113 max frame).
  - **Use when:** very large response bodies where fewer wakeup/flush cycles are worth more than the worst-case retained bytes. The ceiling is h2lean's own staging bound (node has no equivalent knob), and it is what bounds outbound output a session keeps staged while a peer stops reading — a larger value trades more worst-case held bytes for fewer flush cycles; it does not change any wire-visible frame ([SECURITY.md](./SECURITY.md)).
  - **Don't use when:** responses are small or the connection budget is tight — the default already caps what a stalled reader can make the session hold, and a larger ceiling only raises that worst case.
  ```javascript
  const server = http2.createServer({ maxOutBatch: 524288 });
  const session = http2.connect('http://localhost:8080', { maxOutBatch: 524288 });
  ```

- 🤝 **Share frozen request headers — `shareHeaders: true` (server)**
  - **Use when:** requests repeat the same header block and handlers only read `req.headers`. Measured ~200 ns saved per repeating request (−28% CPU on repeating blocks, [OPTIMIZATION.md](./OPTIMIZATION.md), item 22).
  - **Don't use when:** any handler writes to `req.headers` — the shared object is frozen, so a write throws `TypeError`; or when header blocks vary per request (+7% CPU on varying blocks).
  ```javascript
  const server = http2.createServer({ shareHeaders: true }, (req, res) => {
    // req.headers is frozen and shared across requests of the same shape.
    // Reading is fine; writing throws.
    res.end('ok');
  });
  ```
  The client needs no option: `connect()` already caches the encoded request block by the identity of the headers object passed to `request()`. Reuse one frozen object across requests for the same effect.

- 🧊 **Keep `sentHeaders` lazy — `lazySentHeaders: true` (server)**
  - Accepted by `createServer`, `createSecureServer` and `performServerHandshake`.
  - **Use when:** you never mutate a header map after `respond()` and want the last bit of throughput on a mutable-map workload — paired h2load A/B measured 1.60–1.72 µs/req lazy against 1.87–1.97 µs/req eager (+18%); frozen maps already stay lazy ([test/sent-headers-snapshot.test.js](./test/sent-headers-snapshot.test.js)).
  - **Don't use when:** you mutate a header map after `respond()` and expect `stream.sentHeaders` to show the write — off by default because node snapshots the map synchronously.
  ```javascript
  const server = http2.createServer({ lazySentHeaders: true }, (req, res) => {
    res.end('ok');
  });
  ```

- ⚡ **Borrow one shared socket read buffer — `ephemeralBuffers` (opt-in)**
  - Server or client option: `true` installs one 64 KiB slab; a positive integer sets the slab size; a caller-owned `Buffer` is used as-is. One slab per server (shared by all connections) or one per client session.
  - **Use when:** the `data` handler consumes each chunk before returning and you want fewer allocations. Server paired measurements: `plain-up32k` −44%, `plain-up128k` −51%, `tls-up32k` −30% CPU; no paired CPU claim for the client option.
  - **Don't use when:** a chunk must outlive the callback — the next read on any connection overwrites it. For individual streams, set `stream.borrowBuffers = false` synchronously in the `'stream'` handler (or `req.borrowBuffers = false` on a client request stream) before the first DATA to get an `allocUnsafeSlow` copy; with no slab installed, `borrowBuffers = true` alone does nothing. Split HEADERS blocks are always copied. Invalid values throw `ERR_INVALID_ARG_VALUE` ([test/ephemeral-buffers.test.js](./test/ephemeral-buffers.test.js), [test/client/client-ephemeral-buffers.test.js](./test/client/client-ephemeral-buffers.test.js)).
  ```javascript
  const server = http2.createServer({ ephemeralBuffers: true }, handler);
  const session = http2.connect('http://localhost:8080', { ephemeralBuffers: 1 << 16 });
  ```

- ♻️ **Recycle staging buffers — `reuseBuffers` / `stagingPool`**
  - `reuseBuffers` defaults to `true` on both sides; `connect()` accepts `stagingPool` to share one pool across sessions (a server owns one pool for all its sessions).
  - **Use when:** you want a steady-state memory bound — completed output buffers return to the pool instead of being allocated per batch, measured several-fold lower `arrayBuffers` ([OPTIMIZATION.md](./OPTIMIZATION.md), items 69 and 71). Share `stagingPool` across multiple client sessions.
  - **Don't use when:** you need a fresh allocation per batch (`reuseBuffers: false`); a single-session client gains nothing from `stagingPool`.
  ```javascript
  const pool = [];
  const session = http2.connect('http://localhost:8080', { stagingPool: pool });
  // createServer({ reuseBuffers: false }) opts out of pooling on the server
  ```

- 📏 **Raise `initialWindowSize`**
  - **Use when:** high-throughput downloads or bulk transfer — the default 65535-byte stream window throttles them (see the [settings object reference](https://nodejs.org/api/http2.html#settings-object)).
  - **Don't use when:** responses are small or many idle streams make the larger in-flight buffering window costly.
  ```javascript
  const server = http2.createServer({ settings: { initialWindowSize: 1 << 20 } }, handler);
  ```

- 📈 **Raise the client connection window — `setLocalWindowSize()`**
  - **Use when:** bulk downloads on a long-lived client session — the default 65535-byte connection window grants credit roughly every 32 KiB received; 1 MiB cuts those WINDOW_UPDATE frames ~16×. Measured 1.71× lower CPU on a 256 KiB body at 8×64 against nghttpd; no gain claimed on `node:http2`.
  - **Don't use when:** responses are small or sessions are short-lived (no window pressure). Call it on `'connect'`: node throws `TypeError` before that event, while h2lean accepts the earlier call ([DIVERGENCES.md](./DIVERGENCES.md), entry 40).
  ```javascript
  const session = http2.connect('http://localhost:8080');
  session.on('connect', () => session.setLocalWindowSize(1 << 20));
  ```

- 🌊 **Widen the inbound credit cadence — `creditUpdateThreshold`**
  - Server and client option; a multiplier of each live receive window, in the range
    (0, 1]; the default `0.5` reproduces `node:http2`'s half-window cadence exactly
    (alternating `WINDOW_UPDATE` pairs, e.g. 32768/32767 at the default window).
    `1` releases the full window in one update. Accepted by `createServer`,
    `createSecureServer`, `connect` and `performServerHandshake`; a non-number throws
    `ERR_INVALID_ARG_TYPE`, values outside (0, 1] throw `ERR_OUT_OF_RANGE`
    ([test/credit-update-threshold.test.js](./test/credit-update-threshold.test.js)).
  - **Use when:** peers sit in one network — behind a reverse proxy, gRPC or
    microservice calls, any low-RTT path. Fewer, larger `WINDOW_UPDATE` frames cost
    nothing there: the round trip that waits on credit is short. Measured on 1 MB
    client downloads: `creditUpdateThreshold: 1` is 6–9% less CPU than the default
    ([CHANGELOG.md](./CHANGELOG.md)). The default `0.5` stays the drop-in value: it is
    what `node:http2` does on the wire.
  - **Don't use when:** the peer is across the internet — the half-window buffer is
    what keeps a slow round trip from stalling the sender; a larger threshold credits
    later and stalls earlier. Note the threshold rides each live window: with
    `settings.initialWindowSize` or `connectionWindowSize` raised, the release still
    happens at `threshold × window` of the grown window.
  ```javascript
  const server = http2.createServer({ creditUpdateThreshold: 1 });
  const session = http2.connect('http://localhost:8080', { creditUpdateThreshold: 1 });
  ```

- 🌊 **Prefer more streams per connection over more connections**
  - **Use when:** many requests share one origin — HPACK state, staging buffer and dynamic table are per-connection, so multiplexing amortizes them.
  - **Don't use when:** requests target different origins, need connection isolation, or a stalled peer must not block other work on the same socket.
  ```javascript
  const session = http2.connect('http://localhost:8080');
  // Reuse `session` for requests instead of calling connect() per request.
  ```

- 🔍 **Read the playbook.** [OPTIMIZATION.md](./OPTIMIZATION.md) documents 103 numbered entries — techniques that earned their place, plus ones measured and rejected or closed by decision.

## 🔒 Security

h2lean terminates **untrusted bytes from the internet** and turns them into objects your application trusts — the threat model is treated as the primary design constraint ([SECURITY.md](./SECURITY.md)):

- 🛡️ **Every denial-of-service limit matches nghttp2** (the engine inside node) or was measured against a live node server — a peer's budget against node is its budget against h2lean: SETTINGS-entry cap (CVE-2020-11080), CONTINUATION cap (CVE-2024-28182), rapid-reset budget (CVE-2023-44487), outbound staging, parked-stream and history bounds.
- 🚫 **Request-smuggling defense by construction** (RFC 9113 §10.3): field names must be lower-case tokens, values may not carry NUL/CR/LF, connection-specific fields are refused in both directions — all refused at encode time, *before a single octet reaches the wire*. This is a deliberate, measured divergence from node in the strict direction ([DIVERGENCES.md](./DIVERGENCES.md), entry 19).
- ✅ **Verified, not assumed:**
  - **1,168 tests** (1002 server + 166 client) — application scripts run against both `node:http2` and h2lean, transcripts compared;
  - **h2spec 2.6.0** — all 146 RFC 7540/7541 checks run differentially against node on h2c and TLS; failures are classified as documented RFC 9113 divergences, node parity, or h2lean-only ([DIVERGENCES.md](./DIVERGENCES.md), entries 13–14; `npm run spec`);
  - **mutation-tested guards** — every defensive limit is rewritten in place and proven to fail the suite ([tools/mutate-guards.js](./tools/mutate-guards.js)).

## 📚 Documentation

| Document | What it holds |
|---|---|
| [PERFORMANCE.md](./PERFORMANCE.md) | 🏎️ Benchmarks: methodology, full tables, caveats, re-run commands |
| [DIVERGENCES.md](./DIVERGENCES.md) | 🔀 Every known divergence from node, measured and explained |
| [SECURITY.md](./SECURITY.md) | 🔒 Threat model, every hardening limit, known gaps — stated plainly |
| [OPTIMIZATION.md](./OPTIMIZATION.md) | 🔬 All 103 measured optimization entries (including rejected and closed) |
| [CHANGELOG.md](./CHANGELOG.md) | 📋 Release history, Keep-a-Changelog format |
| [CONTRIBUTING.md](./CONTRIBUTING.md) | 🧪 Testing, benchmarking and commit rules for contributors |

## 🤝 Contributing

Contributions are welcome! The project holds itself to an unusual standard and expects the same from patches:

- **"node behaves this way" needs proof** — read from node's bundled source or measured off a live server, not recalled ([AGENTS.md §3](./AGENTS.md#3-how-to-find-out-what-node-actually-does)).
- **"it's faster" needs a paired benchmark** — same session, same shape, ABBA-interleaved.
- `npm test` (1,168 tests) and `npm run lint` must be green before a commit lands.

Good first contributions: fuzzing harness (start from [tools/probe-wire.js](./tools/probe-wire.js)), more differential scenarios in [test/](./test), documentation.

## ⚖ License

[Apache-2.0](./LICENSE)

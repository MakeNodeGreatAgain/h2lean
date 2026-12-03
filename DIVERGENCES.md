# DIVERGENCES.md — gaps that are understood and deliberately left open

The parity target is the surface of `node:http2`, not its internals (AGENTS.md §1).
This file records gaps where a fix was investigated and rejected, or where the
difference is an artefact of the measurement rather than of h2lean. Each entry
names the reason, not a plan: a gap closed by inventing behaviour node does not
have is worse than a gap written down.

Values below were read from node v26.12.1's bundled source or measured on a live
v26.12.1 server in the same session (AGENTS.md §3). No date or host belongs here.

## 1. Custom SETTINGS IDs in `remoteSettings` are process-global in node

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

## 2. HTTP/1 refusal on the h2 preamble: the second GOAWAY stays

**Scenario.** An h2 client speaks to an HTTP/1 server that answers the preface
with `400`.

**Node.** One `GOAWAY(1, "SETTINGS expected")`, then `ERR_HTTP2_ERROR / Error /
"Protocol error"` on the request and the session.

**h2lean.** The public error message is ported, but the wire is not: the first
GOAWAY carries `code=6` and h2lean's own debug text, and `destroy(err)` emits a
second `GOAWAY(2)`.

**Why no fix.** The first-frame check itself is safe to add on the client, but
the second GOAWAY comes from the destroy path shared with graceful close.
AGENTS.md §10 and CONTRIBUTING.md §5 record three measured, rejected fixes in
that area; changing it would re-litigate a standing decision without a new
paired measurement. Only the observable error message was aligned.

## 3. `destroy()` before connect does not emit `'connect'`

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

## Minor, observed but not pinned

* For CONNECT without `:protocol`, node computes the request origin as
  `undefined://…`; h2lean uses the session scheme. The origin is used for RFC
  8336 421 handling, and no test reaches it with a CONNECT request.
* Node validates request headers before request options; h2lean validates the
  options first. Both reject the same calls, but the first error differs when a
  call breaks two rules at once.

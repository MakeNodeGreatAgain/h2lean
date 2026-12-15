'use strict';
// The node major the suite runs under. The differential suite pins node v26.15.0
// (AGENTS.md 1); a handful of verdicts changed between the engines floor (20) and 26,
// each measured off that binary's bundled internal/http2 source or a live probe in the
// same session. These gates let the suite run green across 20..26 without bending h2lean
// to an old verdict: where h2lean deliberately follows 26 and an older node differs, the
// case is skipped or the node-side expectation is gated; h2lean's own expectation never
// moves. The boundary for each was read off node 20.19.5, 22.21.1, 24.22.3 and 26.12.1.
const NODE_MAJOR = Number(process.versions.node.split('.')[0]);
const NODE_MINOR = Number(process.versions.node.split('.')[1]);

// request() defers the session-state failure to the returned stream from 24 on
// (requestError -> process.nextTick(requestOnError)); 20/22 throw ERR_HTTP2_INVALID_SESSION
// / ERR_HTTP2_GOAWAY_SESSION synchronously. Argument validation stays synchronous on all.
const DEFERRED_REQUEST_ERROR = NODE_MAJOR >= 24;
// maxOriginSetSize / kMaxOriginSetSize / ERR_HTTP2_TOO_MANY_ORIGINS exist from 24 on;
// before that onOrigin adds unconditionally and connect() silently ignores the option.
const ORIGIN_SET_CAP = NODE_MAJOR >= 24;
// addAbortListener registers an enumerable 'abort' listener from 24 on (listenerCount 1);
// 20/22 register none enumerable (count 0). The abort itself fires identically on all.
const ABORT_LISTENER_VISIBLE = NODE_MAJOR >= 24;
// The session socket proxy routes destroy beside setTimeout/ref/unref from 24 on;
// 20/22 list destroy among the throwing properties.
const SOCKET_DESTROY_ROUTED = NODE_MAJOR >= 24;
// The settings({initialWindowSize}) ceiling is kMaxInitialWindowSize (2^31-1) from 24 on;
// 20/22 allow up to kMaxInt (2^32-1) in JS, then nghttp2 rejects 2^31 and
// Http2Settings::Send() CHECKs the submit result, aborting the process.
const INITIAL_WINDOW_CEILING_2_31 = NODE_MAJOR >= 24;
// A non-zero inbound GOAWAY that destroys a multi-stream session resets none of them from
// 24 on; 20/22 submit RST_STREAM for the earlier open streams (measured: two open streams
// -> RST(1,2) before the GOAWAY echo). The single-stream case agrees on every version.
const NO_RST_ON_MULTI_DESTROY = NODE_MAJOR >= 24;
// The server stream writableHighWaterMark is 65536 from 22 on; 16384 on 20.
const STREAM_HWM_64K = NODE_MAJOR >= 22;
// A WINDOW_UPDATE that overflows a send window (RFC 9113 6.9.1) is a connection error from
// 24 on; 20/22 answer it at stream level. Measured on 20.19.5 and 22.21.1: the server-side
// per-stream overflow sends RST_STREAM(FLOW_CONTROL_ERROR) and leaves the connection up
// (24/26 send GOAWAY(FLOW_CONTROL_ERROR), no RST); the client-side per-stream overflow sends
// no GOAWAY at all and reports ERR_HTTP2_STREAM_ERROR on the stream with the session alive;
// the client-side connection overflow reaches the wire as a GOAWAY but surfaces no JS event
// (nghttp2 tears the session down in C), so only the frame itself can be asserted there.
// h2lean follows 24/26 on every major (AGENTS.md 1).
const WINDOW_OVERFLOW_FATAL = NODE_MAJOR >= 24;
// The queued-HEADERS discard on a same-turn destroy: node 26 discards a response
// started and destroyed in one turn of the loop and only the RST_STREAM leaves;
// below 26 there is no verdict to pin: 20.19.5, 22.21.1 and 24.22.3 sent the queued HEADERS
// in the measured local runs and 22.21.1 discarded it once on a loaded CI runner (the
// write-batch race), so the node arm only gets the discard pin at the gate and no pin
// below it. h2lean keeps the node 26 norm on every major.
const SAME_TURN_HEADERS_DISCARDED = NODE_MAJOR >= 26;
// The composed stream of Readable.prototype.compose changed shape at 24: on 22.21.1 the
// composed object is NOT an instance of the public Duplex and its readable half reports
// readableObjectMode true; on 24.22.3 and 26.12.1 it is a Duplex instance with the tail's
// own objectMode (false for a byte tail). Measured on live servers of all three binaries
// with the same Transform tail. h2lean follows 24/26.
const COMPOSE_24_SHAPE = NODE_MAJOR >= 24;

// stream.close(0) on a stream whose writable is still open tears the JS stream down on
// 20/22/26: 'aborted', 'finish', the unread-body EOF, 'close', destroyed true. On 24.22.3
// the RST_STREAM(NO_ERROR) reaches the peer but the JS stream never finishes -- no 'end',
// no 'close', state stays OPEN until the session dies (measured on live clients of all
// four binaries against an h2lean server). The bundled internal/http2/core.js close path
// (closeStream/finishCloseStream) is byte-identical on 24 and 26; the divergence is in
// src/node_http2.cc Http2Stream::SubmitRstStream: 24 defers every non-CALM/REFUSED reset
// through AddPendingRstStream whenever is_receiving(), 26 added
// `&& available_outbound_length_ == 0` and flushes inline otherwise -- on 24 the deferred
// flush sends the frame but the stream-close teardown never runs. h2lean tears down on
// every major (follows 26, AGENTS.md 1).
const CLOSE0_TEARS_DOWN = NODE_MAJOR !== 24;

// A stream close(NO_ERROR)'d while its body is still queued defers the RST_STREAM to
// 'finish'; node submits that owed reset when destroy beats 'finish' only from the newest
// patch of each maintained line: 22.24.0, 24.24.0 and 26.15.0 send it 5/5, while 22.23.5,
// 24.22.3, 24.23.0, 26.13.1 and 26.14.0 never send it at all (raw-socket probe on each
// binary). In the bundled internal/http2/core.js the STREAM_FLAGS_RST_DEFERRED flag and the
// _destroy submit exist only in those newest patches (the two 26 sources compared directly).
// h2lean submits the owed reset on every major (follows 26.15.0, AGENTS.md 1).
const DEFERRED_RST_ON_DESTROY =
  NODE_MAJOR > 26 || (NODE_MAJOR === 26 && NODE_MINOR >= 15) ||
  (NODE_MAJOR === 24 && NODE_MINOR >= 24) || (NODE_MAJOR === 22 && NODE_MINOR >= 24);

// A stalled client socket write: with the write callback held, node 20.20.2 and 22.23.5
// never read the server's response body -- the client emits the deadline's HANG and no
// body, 3/3 rounds on each binary. node 22.24.0 reads it in 5/5 rounds with the same
// stalled Duplex, so the verdict changed inside major 22; node 24.22.3 and 26.12.1 read
// it in 3/3 rounds each, and 24.24.0 and 26.15.0 read it in 5/5 rounds each (upstream's
// test-http2-bidirectional-write-deadlock.js at nodejs/node
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a). h2lean reads on every major (follows 24/26,
// AGENTS.md 1). Measured off live clients with the same stalled Duplex on all four majors.
const STALLED_WRITE_READS =
  NODE_MAJOR >= 24 || (NODE_MAJOR === 22 && NODE_MINOR >= 24);

// A top-level creation-time keepAliveTimeout reaches node's embedded HTTP/1 fallback
// (the assigned field and `Keep-Alive: timeout=1`) from 24 on; 22.24.0 leaves the
// fallback at its defaults for a creation-time value (measured: srv.keepAliveTimeout
// undefined, no Keep-Alive header). The after-creation assignment reaches the fallback
// on every version. h2lean follows 24/26 on every major.
const HTTP1_FALLBACK_CREATION_KEEPALIVE = NODE_MAJOR >= 24;
// headersTimeout/requestTimeout reach the HTTP/1 fallback from 24 on, at creation AND after
// assignment. Measured on live 22.24.0: neither field produced a 408 for a stalled request
// with a top-level value, a later assignment or an http1Options value (the field itself was
// set on the h2 server after assignment, but HTTP/1 never read it); 24.24.0 and 26.15.0
// answer 408 at the configured deadline in every one of those cases. h2lean follows 24/26.
const HTTP1_FALLBACK_REQUEST_TIMEOUTS = NODE_MAJOR >= 24;

// A sync session.destroy() inside the in-flight write batch: node 24.24.0's nghttp2
// drops the queued HEADERS+DATA and leaves only GOAWAY(last=1, code=0); 22.24.0 and
// 26.15.0 flush the queued answer before the GOAWAY (destroy-goaway.test.js, measured
// on all three pinned binaries). h2lean always flushes (the 26 shape) on every major.
const SYNC_DESTROY_DROPS_QUEUED = NODE_MAJOR === 24;

module.exports = {
  NODE_MAJOR,
  DEFERRED_REQUEST_ERROR,
  ORIGIN_SET_CAP,
  ABORT_LISTENER_VISIBLE,
  SOCKET_DESTROY_ROUTED,
  INITIAL_WINDOW_CEILING_2_31,
  NO_RST_ON_MULTI_DESTROY,
  STREAM_HWM_64K,
  WINDOW_OVERFLOW_FATAL,
  SAME_TURN_HEADERS_DISCARDED,
  COMPOSE_24_SHAPE,
  CLOSE0_TEARS_DOWN,
  STALLED_WRITE_READS,
  DEFERRED_RST_ON_DESTROY,
  HTTP1_FALLBACK_CREATION_KEEPALIVE,
  HTTP1_FALLBACK_REQUEST_TIMEOUTS,
  SYNC_DESTROY_DROPS_QUEUED
};

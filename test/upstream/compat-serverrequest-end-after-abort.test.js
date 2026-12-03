// Port of node's `test/parallel/test-http2-compat-serverrequest-end-after-abort.js` at nodejs/node SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream's four blocks: a partial POST body whose peer resets the stream
// with NO_ERROR and with CANCEL; a complete body followed by a CANCEL reset;
// a partial body whose server destroys the backing stream; and a partial body
// whose server destroys the whole session. In the incomplete cases the compat
// request must report 'aborted', 'close' with `aborted === true`, and a
// premature-close result from finished(); in the complete case it must report
// the body and 'end' without a request error.
//
// Adaptations: `common.mustCall()` / `mustNotCall()` / `expectsError()` become
// sorted fact lines, one per event (event name, error code, aborted /
// readableEnded / complete flags, reset code). The client's reset codes are
// NO_ERROR and CANCEL from node's constants, as upstream uses. For the
// session-destroy case the client's rstCode is left out of the transcript:
// the GOAWAY echo race (CONTRIBUTING.md §2) decides whether it is 0 or 8.
// Every arm is bounded, records HANG instead of stopping the file, and
// destroys its client and closes its server on settlement.
//
// Node values pinned from the running v26.12.1 binary:
//  * peer reset, NO_ERROR: the request sees 'aborted', finished() reports
//    ERR_STREAM_PREMATURE_CLOSE, and at 'close' it has aborted true,
//    readableEnded true, complete true; 'end' also fires for this code.
//  * peer reset, CANCEL: same but readableEnded is false at 'close'; 'end'
//    fires after 'close'.
//  * complete body + CANCEL: 'end/complete', finished() reports ok, and the
//    reset still sets 'aborted' with readableEnded true at 'close'.
//  * local stream or session destroy: 'aborted', premature close, and at
//    'close' aborted true / readableEnded false / complete true, with 'end'
//    following the close.
// The upstream assertion that ERR_HTTP2_STREAM_ABORTED reaches the request is
// stale on v26: node's bundled internal/http2/compat.js leaves onStreamError
// purposefully blank, and a live node 26 server emits no 'error' on the compat
// request in any of these shapes.
//
// Divergences measured in the peer-reset and local-destroy shapes:
//  * with the short content-length and a CANCEL reset, h2lean's server reports
//    a stream error (rstCode 1) and its compat layer forwards it to the request
//    while also emitting 'close' twice; node's stream stays at rstCode 8 and
//    its request hears no error. node's blank onStreamError was read out of the
//    bundled source; h2lean's forwarding is onRequestError in
//    lib/server/compat.js, and the short-body verdict comes from
//    Http2ServerStream._remoteEnded(). The C-layer ordering that decides which
//    frame nghttp2 sees first was not inspected.
//  * a local stream/session destroy reports readableEnded true at h2lean's
//    'close' and false at node's; lib/server/compat.js schedules h2lean's
//    deferred 'close' behind the EOF while node's onStreamCloseRequest emits
//    'close' before the pushed EOF reaches the reader.
'use strict';

const test = require('node:test');
const assert = require('node:assert');
const { finished } = require('node:stream');
const nodeHttp2 = require('node:http2');
const h2lean = require('../../index');
const { listen, connect, closeServer } = require('../diff-harness');

const NO_ERROR = nodeHttp2.constants.NGHTTP2_NO_ERROR;
const CANCEL = nodeHttp2.constants.NGHTTP2_CANCEL;
const PARTIAL = '{"action":"partial"}';

// kind: peer-reset | complete-reset | stream-destroy | session-destroy
function scenario(lib, kind) {
  return new Promise((resolve, reject) => {
    const facts = [];
    const codes = kind === 'peer-reset' ? [NO_ERROR, CANCEL] : [kind === 'complete-reset' ? CANCEL : NO_ERROR];
    let index = 0;
    let serverClosed = 0;
    let clientClosed = 0;
    let done = false;
    let client;

    const settle = (lines) => {
      if (done) {
        return;
      }
      done = true;
      clearTimeout(timer);
      if (client) {
        client.destroy();
      }
      closeServer(srv).then(() => resolve(lines === undefined ? facts.sort() : lines), reject);
    };
    const check = () => {
      if (serverClosed === codes.length && clientClosed === codes.length) {
        setTimeout(() => settle(), 30);
      }
    };
    const timer = setTimeout(() => {
      facts.push('HANG');
      settle();
    }, 5000);

    const srv = lib.createServer((req, res) => {
      const i = index++;
      const note = (line) => facts.push(`s${i}/${line}`);
      note('request');
      let body = '';
      req.setEncoding('utf8');
      req.on('data', (chunk) => {
        body += chunk;
        note(`data/${body}`);
        if (kind === 'peer-reset') {
          res.writeHead(200).flushHeaders();
        } else if (kind === 'stream-destroy') {
          req.stream.destroy();
        } else if (kind === 'session-destroy') {
          req.stream.session.destroy();
        }
      });
      req.on('end', () => {
        note(`end/${body}`);
        if (kind === 'complete-reset') {
          res.writeHead(200).flushHeaders();
        }
      });
      req.on('aborted', () => note('aborted'));
      req.on('error', (err) => note(`error/${err.code}`));
      req.on('close', () => {
        note(`close/${req.aborted}/${req.readableEnded}/${req.complete}`);
        serverClosed++;
        check();
      });
      finished(req, (err) => note(`finished/${err ? err.code : 'ok'}`));
    });
    srv.on('error', () => {});

    listen(srv).then((port) => {
      client = connect(port);
      codes.forEach((code, i) => {
        const headers = { ':method': 'POST' };
        if (kind !== 'complete-reset') {
          headers['content-length'] = '1000';
        }
        const req = client.request(headers);
        req.on('error', (err) => facts.push(`c${i}/error/${err.code}`));
        req.on('response', (h) => {
          facts.push(`c${i}/response/${h[':status']}`);
          if (kind === 'peer-reset' || kind === 'complete-reset') {
            req.close(code);
          }
        });
        req.on('close', () => {
          facts.push(kind === 'session-destroy' ? `c${i}/close` : `c${i}/close/${req.rstCode}`);
          clientClosed++;
          check();
        });
        if (kind === 'complete-reset') {
          req.end('complete');
        } else {
          req.write(PARTIAL);
        }
      });
    }, reject);
  });
}

const PEER_RESET_NODE = [
  'c0/close/0', 'c0/response/200', 'c1/close/8', 'c1/response/200',
  's0/aborted', 's0/close/true/true/true', `s0/data/${PARTIAL}`,
  `s0/end/${PARTIAL}`, 's0/finished/ERR_STREAM_PREMATURE_CLOSE', 's0/request',
  's1/aborted', 's1/close/true/false/true', `s1/data/${PARTIAL}`,
  `s1/end/${PARTIAL}`, 's1/finished/ERR_STREAM_PREMATURE_CLOSE', 's1/request'
];
// KNOWN DIVERGENCE: h2lean's short-content-length check turns the CANCEL
// reset into a stream error that its compat layer forwards to the request,
// and it reports 'close' twice (measured values in the header comment).
const PEER_RESET_H2LEAN = [
  'c0/close/0', 'c0/response/200', 'c1/close/8', 'c1/response/200',
  's0/aborted', 's0/close/true/true/true', `s0/data/${PARTIAL}`,
  `s0/end/${PARTIAL}`, 's0/finished/ERR_STREAM_PREMATURE_CLOSE', 's0/request',
  's1/aborted', 's1/close/true/false/true', 's1/close/true/false/true',
  `s1/data/${PARTIAL}`, 's1/error/ERR_HTTP2_STREAM_ERROR',
  's1/finished/ERR_STREAM_PREMATURE_CLOSE', 's1/request'
];
const COMPLETE_RESET = [
  'c0/close/8', 'c0/response/200', 's0/aborted',
  's0/close/true/true/true', 's0/data/complete', 's0/end/complete',
  's0/finished/ok', 's0/request'
];
const DESTROY_NODE = [
  'c0/close/0', 's0/aborted', 's0/close/true/false/true',
  `s0/data/${PARTIAL}`, `s0/end/${PARTIAL}`,
  's0/finished/ERR_STREAM_PREMATURE_CLOSE', 's0/request'
];
// KNOWN DIVERGENCE: h2lean delivers the owed EOF before 'close', so the
// request's readableEnded is already true in its 'close' handler; node emits
// 'close' first and reads false. lib/server/compat.js states the order gap.
const DESTROY_H2LEAN = [
  'c0/close/0', 's0/aborted', 's0/close/true/true/true',
  `s0/data/${PARTIAL}`, `s0/end/${PARTIAL}`,
  's0/finished/ERR_STREAM_PREMATURE_CLOSE', 's0/request'
];
const SESSION_DESTROY_NODE = DESTROY_NODE.map((line) => line.replace('c0/close/0', 'c0/close'));
const SESSION_DESTROY_H2LEAN = DESTROY_H2LEAN.map((line) => line.replace('c0/close/0', 'c0/close'));

test('a peer reset before END_STREAM aborts the compat request', async () => {
  const native = await scenario(nodeHttp2, 'peer-reset');
  const ours = await scenario(h2lean, 'peer-reset');
  assert.deepStrictEqual(native, PEER_RESET_NODE);
  assert.deepStrictEqual(ours, PEER_RESET_H2LEAN);
});

test('a complete body followed by a reset still ends normally', async () => {
  const native = await scenario(nodeHttp2, 'complete-reset');
  const ours = await scenario(h2lean, 'complete-reset');
  assert.deepStrictEqual(native, COMPLETE_RESET);
  assert.deepStrictEqual(ours, native);
});

test('a local stream destroy mid-body aborts the request', async () => {
  const native = await scenario(nodeHttp2, 'stream-destroy');
  const ours = await scenario(h2lean, 'stream-destroy');
  assert.deepStrictEqual(native, DESTROY_NODE);
  assert.deepStrictEqual(ours, DESTROY_H2LEAN);
});

test('a session destroy mid-body aborts the request', async () => {
  const native = await scenario(nodeHttp2, 'session-destroy');
  const ours = await scenario(h2lean, 'session-destroy');
  assert.deepStrictEqual(native, SESSION_DESTROY_NODE);
  assert.deepStrictEqual(ours, SESSION_DESTROY_H2LEAN);
});

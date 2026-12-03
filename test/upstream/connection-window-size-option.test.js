// Port of node's `test/parallel/test-http2-connection-window-size-option.js` at nodejs/node
// SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a (CONTRIBUTING.md §1: the upstream file is a
// scenario source, node's measured value is the expectation).
//
// Upstream scenario: the connectionWindowSize option is set on the server, on the client, on
// both, and left at its default; the 'session', 'stream', 'connect' and request 'close' handlers
// compare session.state.effectiveLocalWindowSize and remoteWindowSize on both peers. A 2^18-byte
// POST with a 16384 window proves the connection still drains, and invalid values are checked
// with assert.throws for ERR_OUT_OF_RANGE and ERR_INVALID_ARG_TYPE.
//
// Adaptations: `common.mustCall` becomes a recorded line and the assertions become window-size
// values in that line; `assert.throws` becomes a caught err.code; `common.hasCrypto` is ignored;
// `server.listen(0)` uses the harness port 0. An absent option is not echoed into the transcript:
// on the measured v26.12.1 binary node leaves the window at 65535, not the upstream test's
// DEFAULT_WINDOW of 33554432. Every client is destroyed and every server awaited in finally,
// with error sinks on both, so a late stream error cannot fail the file silently. The volatile
// client-side remaining send window after the upload is not pinned (h2lean varies between runs);
// the received byte count and the server-side window are.
//
// Node values pinned off the running v26.12.1 binary (scratch probe with the same handler and
// client script on both stacks): the 36-line NODE constant below. Default and spec-default cases
// read 65535 at all four points; the independent case reads server effective 1048576, client
// effective 2097152, server remote 2097152 and client remote 1048576; the upload drains 262144
// bytes with client effective 16384 and server remote 65535; -1, 0, 2^31 and 1.5 throw
// ERR_OUT_OF_RANGE on createServer/createSecureServer/connect, '1024'/null/{} throw
// ERR_INVALID_ARG_TYPE on createServer/connect, and 1/1024/65534 are accepted.
//
// Measured on 22.23.5, 24.22.3 and 26.12.1 in the same session: node 22 and 24 never read
// options.connectionWindowSize (it is absent from their internal/http2/core.js), so all four
// independent windows stay at 65535, the upload's client effective window stays at 65535, and
// every invalid value is accepted. Node 26's core.js validates the option with validateInt32
// and applies it. The node arm follows that measured 24->26 boundary; h2lean keeps the v26
// transcript on every major. Three runs per binary produced identical transcripts, so the older
// node verdict is pinned rather than skipped.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');
const { NODE_MAJOR } = require('../node-version');

function withTimeout(promise, label) {
  let timer;
  const guard = new Promise((_, reject) => {
    timer = setTimeout(() => reject(new Error(`timeout: ${label}`)), 6000);
  });
  return Promise.race([promise, guard]).finally(() => clearTimeout(timer));
}

function codeOf(create, dispose) {
  let made;
  try {
    made = create();
  } catch (err) {
    return err.code || err.name;
  }
  if (dispose) {
    dispose(made);
  }
  return 'ok';
}

async function checkWindows(lib, prefix, serverWindow, clientWindow) {
  const lines = [];
  const push = (line) => lines.push(`${prefix}:${line}`);
  const srv = lib.createServer({ connectionWindowSize: serverWindow });
  srv.on('error', () => {});
  let client;
  try {
    srv.on('session', (session) => {
      push(`srv-session-eff:${session.state.effectiveLocalWindowSize}`);
    });
    srv.on('stream', (stream) => {
      push(`srv-stream-remote:${stream.session.state.remoteWindowSize}`);
      stream.respond({ ':status': 200 }, { endStream: true });
    });
    const port = await listen(srv);
    client = lib.connect(`http://127.0.0.1:${port}`,
      { connectionWindowSize: clientWindow });
    client.on('error', () => {});
    client.on('connect', () => {
      push(`cli-connect-eff:${client.state.effectiveLocalWindowSize}`);
    });
    const req = client.request();
    req.on('error', () => {});
    req.resume();
    await withTimeout(new Promise((r) => req.once('close', r)), 'window-check');
    push(`cli-close-remote:${client.state.remoteWindowSize}`);
    return lines.sort();
  } finally {
    if (client) {
      client.destroy();
    }
    await closeServer(srv);
  }
}

async function upload(lib) {
  const lines = [];
  const push = (line) => lines.push(`upload:${line}`);
  const windowSize = 16384;
  const payload = Buffer.alloc(2 ** 18, 'x');
  const srv = lib.createServer({ connectionWindowSize: windowSize });
  srv.on('error', () => {});
  srv.on('stream', (stream) => {
    let received = 0;
    stream.on('error', () => {});
    stream.on('data', (chunk) => {
      received += chunk.length;
    });
    stream.on('end', () => {
      push(`srv-received:${received}`);
      push(`srv-remote:${stream.session.state.remoteWindowSize}`);
      stream.respond({ ':status': 200 }, { endStream: true });
    });
  });
  let client;
  try {
    const port = await listen(srv);
    client = lib.connect(`http://127.0.0.1:${port}`,
      { connectionWindowSize: windowSize });
    client.on('error', () => {});
    client.on('connect', () => push(`cli-eff:${client.state.effectiveLocalWindowSize}`));
    const req = client.request({ ':method': 'POST', ':path': '/' });
    req.on('error', () => {});
    req.resume();
    req.end(payload);
    await withTimeout(new Promise((r) => req.once('close', r)), 'window-upload');
    return lines.sort();
  } finally {
    if (client) {
      client.destroy();
    }
    await closeServer(srv);
  }
}

function validation(lib) {
  const lines = [];
  const push = (line) => lines.push(`valid:${line}`);
  const closeMade = (made) => {
    if (made && typeof made.close === 'function') {
      made.close();
    }
  };
  const closeClient = (made) => {
    made.on('error', () => {});
    made.destroy();
  };
  for (const v of [-1, 0, 2 ** 31, 1.5]) {
    push(`${v}:srv:${codeOf(() => lib.createServer({ connectionWindowSize: v }), closeMade)}`);
    push(`${v}:secure:${codeOf(() => lib.createSecureServer({ connectionWindowSize: v }), closeMade)}`);
    push(`${v}:cli:${codeOf(() => lib.connect('http://127.0.0.1:1', { connectionWindowSize: v }), closeClient)}`);
  }
  for (const v of [1, 1024, 65534]) {
    push(`${v}:small:${codeOf(() => lib.createServer({ connectionWindowSize: v }), closeMade)}`);
  }
  for (const v of ['1024', null, {}]) {
    const label = JSON.stringify(v);
    push(`${label}:srv:${codeOf(() => lib.createServer({ connectionWindowSize: v }), closeMade)}`);
    push(`${label}:cli:${codeOf(() => lib.connect('http://127.0.0.1:1', { connectionWindowSize: v }), closeClient)}`);
  }
  return lines.sort();
}

async function arm(lib) {
  const lines = [];
  lines.push(...await checkWindows(lib, 'default', undefined, undefined));
  lines.push(...await checkWindows(lib, 'spec', 65535, 65535));
  lines.push(...await checkWindows(lib, 'independent', 2 ** 20, 2 ** 21));
  lines.push(...await upload(lib));
  lines.push(...validation(lib));
  return lines;
}

const NODE = [
  'default:cli-close-remote:65535',
  'default:cli-connect-eff:65535',
  'default:srv-session-eff:65535',
  'default:srv-stream-remote:65535',
  'spec:cli-close-remote:65535',
  'spec:cli-connect-eff:65535',
  'spec:srv-session-eff:65535',
  'spec:srv-stream-remote:65535',
  'independent:cli-close-remote:1048576',
  'independent:cli-connect-eff:2097152',
  'independent:srv-session-eff:1048576',
  'independent:srv-stream-remote:2097152',
  'upload:cli-eff:16384',
  'upload:srv-received:262144',
  'upload:srv-remote:65535',
  'valid:"1024":cli:ERR_INVALID_ARG_TYPE',
  'valid:"1024":srv:ERR_INVALID_ARG_TYPE',
  'valid:-1:cli:ERR_OUT_OF_RANGE',
  'valid:-1:secure:ERR_OUT_OF_RANGE',
  'valid:-1:srv:ERR_OUT_OF_RANGE',
  'valid:0:cli:ERR_OUT_OF_RANGE',
  'valid:0:secure:ERR_OUT_OF_RANGE',
  'valid:0:srv:ERR_OUT_OF_RANGE',
  'valid:1.5:cli:ERR_OUT_OF_RANGE',
  'valid:1.5:secure:ERR_OUT_OF_RANGE',
  'valid:1.5:srv:ERR_OUT_OF_RANGE',
  'valid:1024:small:ok',
  'valid:1:small:ok',
  'valid:2147483648:cli:ERR_OUT_OF_RANGE',
  'valid:2147483648:secure:ERR_OUT_OF_RANGE',
  'valid:2147483648:srv:ERR_OUT_OF_RANGE',
  'valid:65534:small:ok',
  'valid:null:cli:ERR_INVALID_ARG_TYPE',
  'valid:null:srv:ERR_INVALID_ARG_TYPE',
  'valid:{}:cli:ERR_INVALID_ARG_TYPE',
  'valid:{}:srv:ERR_INVALID_ARG_TYPE'
];

// node 22.23.5 and 24.22.3: the option is ignored, so the windows stay at their defaults
// and every value is accepted.
const NODE_BEFORE_26 = [
  'default:cli-close-remote:65535',
  'default:cli-connect-eff:65535',
  'default:srv-session-eff:65535',
  'default:srv-stream-remote:65535',
  'spec:cli-close-remote:65535',
  'spec:cli-connect-eff:65535',
  'spec:srv-session-eff:65535',
  'spec:srv-stream-remote:65535',
  'independent:cli-close-remote:65535',
  'independent:cli-connect-eff:65535',
  'independent:srv-session-eff:65535',
  'independent:srv-stream-remote:65535',
  'upload:cli-eff:65535',
  'upload:srv-received:262144',
  'upload:srv-remote:65535',
  'valid:"1024":cli:ok',
  'valid:"1024":srv:ok',
  'valid:-1:cli:ok',
  'valid:-1:secure:ok',
  'valid:-1:srv:ok',
  'valid:0:cli:ok',
  'valid:0:secure:ok',
  'valid:0:srv:ok',
  'valid:1.5:cli:ok',
  'valid:1.5:secure:ok',
  'valid:1.5:srv:ok',
  'valid:1024:small:ok',
  'valid:1:small:ok',
  'valid:2147483648:cli:ok',
  'valid:2147483648:secure:ok',
  'valid:2147483648:srv:ok',
  'valid:65534:small:ok',
  'valid:null:cli:ok',
  'valid:null:srv:ok',
  'valid:{}:cli:ok',
  'valid:{}:srv:ok'
];
const NODE_EXPECTED = NODE_MAJOR >= 26 ? NODE : NODE_BEFORE_26;

test('upstream connection-window-size-option: session windows and option validation', async () => {
  const native = await arm(http2);
  const ours = await arm(h2lean);
  assert.deepStrictEqual(native, NODE_EXPECTED,
    'read off the running binary; node 22/24 ignore connectionWindowSize');
  assert.deepStrictEqual(ours, NODE, 'h2lean follows v26.12.1 on every major');
  if (NODE_MAJOR >= 26) {
    assert.deepStrictEqual(ours, native);
  } else {
    assert.notDeepStrictEqual(ours, native,
      'node 22/24 ignore connectionWindowSize; h2lean applies and validates it');
  }
});

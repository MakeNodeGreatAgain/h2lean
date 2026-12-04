// Port of node's `test/parallel/test-http2-info-headers-errors.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: the test mocks `Http2Stream.prototype.info` so that
// `additionalHeaders({ ':status': 100 })` returns each NGHTTP2_ERR_* constant in
// turn, then checks that the resulting internal NghttpError is emitted on the
// stream rather than on its session, and that the client sees a stream error.
// The observable part of that corner is `additionalHeaders()` itself: it accepts
// informational statuses before the response starts, and rejects an out-of-range
// status, a pseudo-header, and a call made after the response has started.
//
// Adaptations: `common`, `internalBinding('http2')`, `Http2Stream.prototype.info`,
// `NghttpError` and `nghttp2ErrorString` are node internals and cannot be reached
// from application code, so the constant sweep and the internal error emission are
// not ported; the recorded facts are the local throws and the client-visible
// events. `localhost` becomes a loopback port and the generated `date` header is
// removed from the response key list. The client is node's `http2.connect` on
// both arms while the server implementation varies. Each case has its own bounded
// wait, error sinks and closed handles.
//
// Node values pinned (read off the running v26.12.1 binary): ':status' 100 before
// respond() is accepted and produces one client 'continue' event carrying 100 and
// no 'information' event; ':status' 103 with a regular field is accepted and
// produces neither event; status 200 throws RangeError
// ERR_HTTP2_INVALID_INFO_STATUS with 'Invalid informational status code: 200';
// ':path' throws TypeError ERR_HTTP2_INVALID_PSEUDOHEADER with '":path" is an
// invalid pseudoheader or is used incorrectly'; a call after respond() throws
// Error ERR_HTTP2_HEADERS_AFTER_RESPOND with 'Cannot specify additional headers
// after response initiated'. Every case still delivers one 200 response, body
// 'ok', one 'end', one 'close', a closed server stream and no error (3/3 rounds).
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, connect, closeServer } = require('../diff-harness');

const cases = {
  'informational 100': (stream, facts) => {
    facts.during = capture(() => stream.additionalHeaders({ ':status': 100 }));
    stream.respond({ ':status': 200 });
  },
  'informational 103': (stream, facts) => {
    facts.during = capture(() => stream.additionalHeaders({
      ':status': 103, link: '</style.css>; rel=preload'
    }));
    stream.respond({ ':status': 200 });
  },
  'invalid status': (stream, facts) => {
    facts.during = capture(() => stream.additionalHeaders({ ':status': 200 }));
    stream.respond({ ':status': 200 });
  },
  'pseudo-header': (stream, facts) => {
    facts.during = capture(() => stream.additionalHeaders({ ':path': '/' }));
    stream.respond({ ':status': 200 });
  },
  'after respond': (stream, facts) => {
    stream.respond({ ':status': 200 });
    facts.during = capture(() => stream.additionalHeaders({ ':status': 100 }));
  }
};

function capture(fn) {
  try {
    fn();
    return null;
  } catch (err) {
    return { name: err.name, code: err.code, message: err.message };
  }
}

function bounded(promise, label) {
  let timer;
  return Promise.race([
    promise,
    new Promise((_, reject) => {
      timer = setTimeout(() => reject(new Error('timeout ' + label)), 6000);
    })
  ]).finally(() => clearTimeout(timer));
}

async function arm(serverLib, name) {
  const facts = {
    during: null, information: [], continued: [], responseKeys: null,
    body: '', end: 0, close: 0, serverStreamClosed: 0, errors: []
  };
  const sink = (where) => (err) => {
    facts.errors.push({ where, code: err.code, message: err.message });
  };
  const server = serverLib.createServer();
  let serverStreamClosed;
  const streamDone = new Promise((resolve) => {
    serverStreamClosed = resolve;
  });
  server.on('error', sink('server'));
  server.on('stream', (stream) => {
    cases[name](stream, facts);
    stream.end('ok');
    stream.on('error', sink('server-stream'));
    stream.on('close', () => {
      facts.serverStreamClosed++;
      serverStreamClosed();
    });
  });
  const port = await listen(server);
  const client = connect(port);
  client.on('error', sink('client'));
  try {
    const req = client.request();
    req.on('information', (headers) => {
      facts.information.push(headers[':status']);
    });
    req.on('continue', () => {
      facts.continued.push(100);
    });
    req.on('response', (headers) => {
      facts.responseKeys = Object.keys(headers).filter((key) => key !== 'date').sort();
    });
    req.setEncoding('latin1');
    req.on('data', (chunk) => {
      facts.body += chunk;
    });
    req.on('end', () => {
      facts.end++;
    });
    req.on('error', sink('request'));
    const requestDone = new Promise((resolve) => req.on('close', () => {
      facts.close++;
      resolve();
    }));
    await bounded(Promise.all([requestDone, streamDone]), 'info-headers-errors:' + name);
  } finally {
    client.destroy();
    await closeServer(server);
  }
  return facts;
}

test('upstream info headers errors: additionalHeaders local errors and 1xx acceptance', async () => {
  const nodeFacts = {};
  for (const name of Object.keys(cases)) {
    const node = await arm(http2, name);
    const ours = await arm(h2lean, name);
    nodeFacts[name] = node;
    assert.deepStrictEqual(ours, node, name);
    assert.deepStrictEqual(node.responseKeys, [':status'], name);
    assert.strictEqual(node.body, 'ok', name);
    assert.strictEqual(node.end, 1, name);
    assert.strictEqual(node.close, 1, name);
    assert.strictEqual(node.serverStreamClosed, 1, name);
    assert.deepStrictEqual(node.errors, [], name);
  }
  const status100 = nodeFacts['informational 100'];
  assert.strictEqual(status100.during, null, 'read off the running node binary');
  assert.deepStrictEqual(status100.continued, [100]);
  assert.deepStrictEqual(status100.information, []);
  const status103 = nodeFacts['informational 103'];
  assert.strictEqual(status103.during, null);
  assert.deepStrictEqual(status103.continued, []);
  assert.deepStrictEqual(status103.information, []);
  assert.deepStrictEqual(nodeFacts['invalid status'].during, {
    name: 'RangeError',
    code: 'ERR_HTTP2_INVALID_INFO_STATUS',
    message: 'Invalid informational status code: 200'
  }, 'read off the running node binary');
  assert.deepStrictEqual(nodeFacts['pseudo-header'].during, {
    name: 'TypeError',
    code: 'ERR_HTTP2_INVALID_PSEUDOHEADER',
    message: '":path" is an invalid pseudoheader or is used incorrectly'
  }, 'read off the running node binary');
  assert.deepStrictEqual(nodeFacts['after respond'].during, {
    name: 'Error',
    code: 'ERR_HTTP2_HEADERS_AFTER_RESPOND',
    message: 'Cannot specify additional headers after response initiated'
  }, 'read off the running node binary');
});

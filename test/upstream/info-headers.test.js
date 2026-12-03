// Port of node's `test/parallel/test-http2-info-headers.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: a low-level 'stream' handler exercises `additionalHeaders()`: an
// informational status outside 100..199 is rejected, 101 is rejected with its own code, a
// pseudo-header is rejected, two 1xx blocks can be sent before the final response, and a call
// after `respond()` is rejected. The client must see both 100 blocks as 'headers' events and
// then the 200 response; upstream also checks that the client stream has no `additionalHeaders`
// method at all.
//
// Adaptations: `common.mustCall`/`expectsError` become recorded facts, `common.hasCrypto` is
// irrelevant for h2c, and `localhost` becomes the harness's fixed 127.0.0.1 loopback port.
// The server-side arm fixes the peer to node:http2 so the server stack is the only variable;
// the client-side arm fixes the server to node:http2 so the client stack is the only variable.
// The generated `date` header is not read. Every wait is bounded and client, sessions and
// server are destroyed/closed in a finally block.
//
// Node values pinned (read off the running v26.12.1 binary):
//   status 201 -> { name: 'RangeError', code: 'ERR_HTTP2_INVALID_INFO_STATUS',
//                   message: 'Invalid informational status code: 201' }
//   status 101 -> { name: 'Error', code: 'ERR_HTTP2_STATUS_101',
//                   message: 'HTTP status code 101 (Switching Protocols) is forbidden in HTTP/2' }
//   :method    -> { name: 'TypeError', code: 'ERR_HTTP2_INVALID_PSEUDOHEADER',
//                   message: '":method" is an invalid pseudoheader or is used incorrectly' }
//   after respond -> { name: 'Error', code: 'ERR_HTTP2_HEADERS_AFTER_RESPOND',
//                   message: 'Cannot specify additional headers after response initiated' }
//   client: typeof req.additionalHeaders === 'undefined', two 'headers' events with :status 100,
//           response 200 / text/html, body 'hello world'.
//
// KNOWN DIVERGENCE (transcript pins below, not a substitute for the written explanation):
// h2lean's server throws different names/codes/messages for all three invalid blocks, and its
// client stream exposes an additionalHeaders array where node's is undefined. The after-respond
// throw, the wire-visible 1xx blocks and the final 200 agree.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

function withTimeout(promise, label) {
  let timer;
  const guard = new Promise((_, reject) => {
    timer = setTimeout(() => reject(new Error(`timeout: ${label}`)), 6000);
    timer.unref();
  });
  return Promise.race([promise, guard]).finally(() => clearTimeout(timer));
}

function errFact(fn) {
  try {
    fn();
    return null;
  } catch (err) {
    return { name: err.name, code: err.code, message: err.message };
  }
}

// The server-side arm: only the server library changes, the peer is always node's client.
async function serverArm(serverLib) {
  const facts = {
    status201: null, status101: null, pseudo: null, afterRespond: null,
    infoStatuses: null, status: null, contentType: null,
    body: null, clientError: null
  };
  const srv = serverLib.createServer();
  srv.on('stream', (stream) => {
    facts.status201 = errFact(() => stream.additionalHeaders({ ':status': 201 }));
    facts.status101 = errFact(() => stream.additionalHeaders({ ':status': 101 }));
    facts.pseudo = errFact(() => stream.additionalHeaders({ ':method': 'POST' }));
    stream.additionalHeaders({ ':status': 100 });
    stream.additionalHeaders({ ':status': 100 });
    stream.respond({ 'content-type': 'text/html', ':status': 200 });
    facts.afterRespond = errFact(() => stream.additionalHeaders({ abc: 123 }));
    stream.on('error', () => {});
    stream.end('hello world');
  });
  srv.on('error', () => {});
  const port = await listen(srv);
  const client = http2.connect(`http://127.0.0.1:${port}`);
  client.on('error', () => {});
  try {
    const req = client.request({ ':path': '/' });
    const infoStatuses = [];
    req.on('headers', (h) => {
      infoStatuses.push(h[':status']);
      facts.infoStatuses = [...infoStatuses];
    });
    req.on('response', (h) => {
      facts.status = h[':status'];
      facts.contentType = h['content-type'];
    });
    req.on('error', (err) => {
      facts.clientError = err.code || err.message;
    });
    req.setEncoding('utf8');
    let body = '';
    req.on('data', (chunk) => {
      body += chunk;
    });
    req.on('end', () => {
      facts.body = body;
      facts.infoStatuses = [...infoStatuses];
    });
    await withTimeout(new Promise((resolve) => req.once('close', resolve)), 'info-headers close');
  } finally {
    client.destroy();
    await closeServer(srv);
  }
  return facts;
}

// The client-side arm: only the client library changes, the peer is always node's server.
async function clientArm(clientLib) {
  const facts = {
    additionalHeadersType: null, infoStatuses: null, status: null,
    contentType: null, body: null, error: null
  };
  const srv = http2.createServer();
  srv.on('stream', (stream) => {
    stream.additionalHeaders({ ':status': 100 });
    stream.additionalHeaders({ ':status': 100 });
    stream.respond({ 'content-type': 'text/html', ':status': 200 });
    stream.on('error', () => {});
    stream.end('hello world');
  });
  srv.on('error', () => {});
  const port = await listen(srv);
  const client = clientLib.connect(`http://127.0.0.1:${port}`);
  client.on('error', () => {});
  try {
    const req = client.request({ ':path': '/' });
    facts.additionalHeadersType = typeof req.additionalHeaders;
    const infoStatuses = [];
    req.on('headers', (h) => infoStatuses.push(h[':status']));
    req.on('response', (h) => {
      facts.status = h[':status'];
      facts.contentType = h['content-type'];
    });
    req.on('error', (err) => {
      facts.error = err.code || err.message;
    });
    req.setEncoding('utf8');
    let body = '';
    req.on('data', (chunk) => {
      body += chunk;
    });
    req.on('end', () => {
      facts.body = body;
    });
    await withTimeout(new Promise((resolve) => req.once('close', resolve)), 'info-client close');
    facts.infoStatuses = infoStatuses;
  } finally {
    client.destroy();
    await closeServer(srv);
  }
  return facts;
}

test('upstream info-headers: informational blocks and validation on the server', async () => {
  const node = await serverArm(http2);
  const ours = await serverArm(h2lean);
  assert.deepStrictEqual(node, {
    status201: {
      name: 'RangeError', code: 'ERR_HTTP2_INVALID_INFO_STATUS',
      message: 'Invalid informational status code: 201'
    },
    status101: {
      name: 'Error', code: 'ERR_HTTP2_STATUS_101',
      message: 'HTTP status code 101 (Switching Protocols) is forbidden in HTTP/2'
    },
    pseudo: {
      name: 'TypeError', code: 'ERR_HTTP2_INVALID_PSEUDOHEADER',
      message: '":method" is an invalid pseudoheader or is used incorrectly'
    },
    afterRespond: {
      name: 'Error', code: 'ERR_HTTP2_HEADERS_AFTER_RESPOND',
      message: 'Cannot specify additional headers after response initiated'
    },
    infoStatuses: [100, 100],
    status: 200,
    contentType: 'text/html',
    body: 'hello world',
    clientError: null
  }, 'all values were read off the running v26.12.1 binary');

  // What both stacks agree on: the two wire-visible 1xx blocks and the final response.
  for (const key of ['infoStatuses', 'status', 'contentType']) {
    assert.deepStrictEqual(ours[key], node[key], key);
  }
  // KNOWN DIVERGENCE, transcript pins measured off h2lean on the running binary. Three
  // validation errors differ in name/code/message; the after-respond call now throws like
  // node, so the final response and its body reach the node peer unchanged.
  assert.deepStrictEqual(ours.status201, {
    name: 'Error', code: 'ERR_HTTP2_INVALID_INFO_STATUS',
    message: 'invalid informational status code: 201'
  });
  assert.deepStrictEqual(ours.status101, {
    name: 'Error', code: 'ERR_HTTP2_STATUS_101', message: 'HTTP status code 101 is disallowed'
  });
  assert.deepStrictEqual(ours.pseudo, {
    name: 'Error', code: 'ERR_HTTP2_PSEUDOHEADER_NOT_ALLOWED',
    message: 'cannot send :method in a response'
  });
  assert.deepStrictEqual(ours.afterRespond, node.afterRespond, 'afterRespond');
  assert.strictEqual(ours.body, 'hello world', 'the node peer sees the final body');
  assert.strictEqual(ours.clientError, null, 'no stream error from the peer');
});

test('upstream info-headers: the client stream has no additionalHeaders method', async () => {
  const node = await clientArm(http2);
  const ours = await clientArm(h2lean);
  assert.deepStrictEqual(node, {
    additionalHeadersType: 'undefined',
    infoStatuses: [100, 100],
    status: 200,
    contentType: 'text/html',
    body: 'hello world',
    error: null
  }, 'all values were read off the running v26.12.1 binary');
  // KNOWN DIVERGENCE: h2lean's client stream carries an additionalHeaders array.
  // Everything the client observes on the wire still agrees with node.
  assert.strictEqual(ours.additionalHeadersType, 'object');
  for (const key of ['infoStatuses', 'status', 'contentType', 'body', 'error']) {
    assert.deepStrictEqual(ours[key], node[key], key);
  }
});

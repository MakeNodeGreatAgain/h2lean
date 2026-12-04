// Port of node's `test/parallel/test-http2-misused-pseudoheaders.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: the server calls respond() once for each request
// pseudo-header, then starts a real response with waitForTrailers and tries to
// send ':status' as a trailer. All five calls must be rejected locally with
// ERR_HTTP2_INVALID_PSEUDOHEADER; the valid response and body still reach the
// client, and stream.close() ends the exchange without hanging. A second case
// extends the same rule to the client's sendTrailers(), which node rejects for
// every ':' key, including the pseudo-headers that are valid in a request.
//
// Adaptations: `common`, `common.mustCall`, `common.expectsError` and
// `common.hasCrypto` become captured throw objects and recorded facts;
// `localhost` becomes a loopback port; the generated `date` header is stripped.
// In the upstream case the client is node's `http2.connect` on both arms while
// the server implementation varies; in the client case the server is node and
// the client implementation varies. Every wait is bounded and all handles close
// in `finally`; every emitter has an error sink.
//
// Node values pinned (read off the running v26.12.1 binary): each refused
// respond()/sendTrailers() throws TypeError with code ERR_HTTP2_INVALID_PSEUDOHEADER
// and message '":name" is an invalid pseudoheader or is used incorrectly'; the
// valid respond() throws nothing; one wantTrailers event, response :status 200,
// body 'hello world', one 'end' and one 'close' on the client, no trailers event
// and no client error (3/3 rounds). Node's response headers also carry
// Symbol(sensitiveHeaders) = [], left out of the recorded view. Both stacks now
// report the pinned TypeError for a server trailer; the client trailer case
// covers ':status', ':path', ':authority', ':method', ':scheme', ':protocol' and
// ':custom', all measured on the live node binary.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, connect, closeServer } = require('../diff-harness');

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

async function arm(serverLib) {
  const facts = {
    respondThrows: [], validRespondThrows: null, trailersThrows: null,
    wantTrailers: 0, response: null, body: '', end: 0, trailers: null,
    serverStreamClosed: 0, errors: []
  };
  const sink = (err) => {
    facts.errors.push({ code: err.code, message: err.message });
  };
  const server = serverLib.createServer();
  let serverStreamClosed;
  const streamDone = new Promise((resolve) => {
    serverStreamClosed = resolve;
  });
  server.on('error', sink);
  server.on('stream', (stream) => {
    for (const name of [':path', ':authority', ':method', ':scheme']) {
      facts.respondThrows.push(capture(() => stream.respond({ [name]: '/' })));
    }
    facts.validRespondThrows = capture(() => {
      stream.respond({}, { waitForTrailers: true });
    });
    stream.on('wantTrailers', () => {
      facts.wantTrailers++;
      facts.trailersThrows = capture(() => stream.sendTrailers({ ':status': 'bar' }));
      stream.close();
    });
    stream.on('error', sink);
    stream.on('close', () => {
      facts.serverStreamClosed++;
      serverStreamClosed();
    });
    stream.end('hello world');
  });
  const port = await listen(server);
  const client = connect(port);
  client.on('error', sink);
  try {
    const req = client.request();
    req.on('response', (headers) => {
      facts.response = Object.fromEntries(Object.entries(headers)
        .filter(([name]) => name !== 'date'));
    });
    req.on('trailers', (trailers) => {
      facts.trailers = { ...trailers };
    });
    req.setEncoding('latin1');
    req.on('data', (chunk) => {
      facts.body += chunk;
    });
    req.on('end', () => {
      facts.end++;
    });
    req.on('error', sink);
    const requestDone = new Promise((resolve) => req.on('close', resolve));
    await bounded(Promise.all([requestDone, streamDone]), 'misused-pseudoheaders:close');
  } finally {
    client.destroy();
    await closeServer(server);
  }
  return facts;
}

// One client request whose last DATA withholds END_STREAM, so wantTrailers
// fires and sendTrailers() is reached with the pseudo-header under test.
async function clientTrailersArm(clientLib, port, key) {
  const errors = [];
  let thrown = 'NOT CALLED';
  const client = clientLib.connect(`http://127.0.0.1:${port}`);
  let resolveDone;
  const done = new Promise((resolve) => {
    resolveDone = resolve;
  });
  client.on('error', (err) => {
    errors.push({ code: err.code, message: err.message });
  });
  try {
    const req = client.request({}, { endStream: false, waitForTrailers: true });
    req.on('error', (err) => {
      errors.push({ code: err.code, message: err.message });
    });
    req.on('wantTrailers', () => {
      thrown = capture(() => req.sendTrailers({ [key]: 'bar' }));
      req.close();
      resolveDone();
    });
    req.resume();
    req.end('hi');
    await bounded(done, 'client trailers ' + key);
    return { thrown, errors };
  } finally {
    client.destroy();
  }
}

test('upstream misused pseudoheaders: respond() and sendTrailers() refuse them', async () => {
  const node = await arm(http2);
  const ours = await arm(h2lean);
  const { trailersThrows: nodeTrailers, ...nodeRest } = node;
  const { trailersThrows: oursTrailers, ...oursRest } = ours;
  assert.deepStrictEqual(oursRest, nodeRest);
  assert.deepStrictEqual(node.respondThrows, [':path', ':authority', ':method', ':scheme']
    .map((name) => ({
      name: 'TypeError',
      code: 'ERR_HTTP2_INVALID_PSEUDOHEADER',
      message: `"${name}" is an invalid pseudoheader or is used incorrectly`
    })), 'read off the running node binary');
  assert.strictEqual(node.validRespondThrows, null);
  const expectedTrailersThrow = {
    name: 'TypeError',
    code: 'ERR_HTTP2_INVALID_PSEUDOHEADER',
    message: '":status" is an invalid pseudoheader or is used incorrectly'
  };
  assert.deepStrictEqual(nodeTrailers, expectedTrailersThrow, 'read off the running node binary');
  assert.deepStrictEqual(oursTrailers, expectedTrailersThrow, 'read off the running node binary');
  assert.deepStrictEqual(node.response, { ':status': 200 });
  assert.strictEqual(node.body, 'hello world');
  assert.strictEqual(node.wantTrailers, 1);
  assert.strictEqual(node.end, 1);
  assert.strictEqual(node.serverStreamClosed, 1);
  assert.deepStrictEqual(node.errors, []);
});

test('upstream misused pseudoheaders: client sendTrailers() refuses every ":" key', async () => {
  const keys = [':status', ':path', ':authority', ':method', ':scheme', ':protocol', ':custom'];
  const errors = [];
  const server = http2.createServer();
  server.on('error', (err) => {
    errors.push({ code: err.code, message: err.message });
  });
  server.on('stream', (stream) => {
    stream.on('error', (err) => {
      errors.push({ code: err.code, message: err.message });
    });
    stream.respond({ ':status': 200 });
    stream.end('hello');
  });
  const port = await listen(server);
  const nodeResults = [];
  const oursResults = [];
  try {
    for (const key of keys) {
      nodeResults.push(await clientTrailersArm(http2, port, key));
      oursResults.push(await clientTrailersArm(h2lean, port, key));
    }
  } finally {
    await closeServer(server);
  }
  const expected = keys.map((key) => ({
    thrown: {
      name: 'TypeError',
      code: 'ERR_HTTP2_INVALID_PSEUDOHEADER',
      message: `"${key}" is an invalid pseudoheader or is used incorrectly`
    },
    errors: []
  }));
  assert.deepStrictEqual(nodeResults, expected, 'read off the running node binary');
  assert.deepStrictEqual(oursResults, expected, 'read off the running node binary');
  assert.deepStrictEqual(errors, []);
});

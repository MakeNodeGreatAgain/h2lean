// Port of node's `test/parallel/test-http2-multi-content-length.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: three client requests cover the content-length rules: two
// differently-cased copies of the field are refused before anything is sent; one
// valid POST with a matching body completes normally; and a content-length on a
// request with no payload-bearing method is reset by the peer before the server
// handler runs. The subject is the difference between local validation and a
// protocol error reported on the stream.
//
// Adaptations: `common`, `Countdown`, `common.mustCall`, `common.mustNotCall`,
// `common.expectsError` and `common.hasCrypto` become captured throws, recorded
// facts and explicit bounded waits; `localhost` becomes a loopback port. The
// client is node's `http2.connect` on both arms while the server implementation
// varies, so the refusal and the reset are both exercised through the same
// application script. All clients are destroyed and the server closed in
// `finally`; every emitter has an error sink.
//
// Node values pinned (read off the running v26.12.1 binary): a duplicate
// content-length throws TypeError ERR_HTTP2_HEADER_SINGLE_VALUE with message
// 'Header field "content-length" must only have a single value'; the POST gets
// one response and one 'end' with no error; the payload-less request gets no
// response, no data, no 'end', one 'close' and one ERR_HTTP2_STREAM_ERROR with
// message 'Stream closed with error code NGHTTP2_PROTOCOL_ERROR'; only the POST
// reaches the server handler (3/3 rounds).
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
    serverStreams: 0, duplicateThrows: null, post: null, empty: null, errors: []
  };
  const sink = (err) => {
    facts.errors.push({ code: err.code, message: err.message });
  };
  const server = serverLib.createServer();
  server.on('error', sink);
  server.on('stream', (stream) => {
    facts.serverStreams++;
    stream.respond();
    stream.end();
  });
  const port = await listen(server);
  const client = connect(port);
  client.on('error', sink);
  const observe = (name) => {
    const observed = { response: 0, end: 0, close: 0, data: '', errors: [] };
    const req = client.request(name === 'post'
      ? { ':method': 'POST', 'content-length': 1 }
      : { 'content-length': 1 });
    req.on('response', () => {
      observed.response++;
    });
    req.setEncoding('latin1');
    req.on('data', (chunk) => {
      observed.data += chunk;
    });
    req.on('end', () => {
      observed.end++;
    });
    req.on('error', (err) => {
      observed.errors.push({ code: err.code, message: err.message });
    });
    const done = new Promise((resolve) => req.on('close', () => {
      observed.close++;
      resolve();
    }));
    req.end(name === 'post' ? 'a' : undefined);
    return bounded(done, 'multi-content-length:' + name).then(() => observed);
  };
  try {
    facts.duplicateThrows = capture(() => client.request({
      ':method': 'POST', 'content-length': 1, 'Content-Length': 2
    }));
    facts.post = await observe('post');
    facts.empty = await observe('empty');
  } finally {
    client.destroy();
    await closeServer(server);
  }
  return facts;
}

test('upstream multi content length: validation, one valid POST, one protocol reset', async () => {
  const node = await arm(http2);
  const ours = await arm(h2lean);
  assert.deepStrictEqual(ours, node);
  assert.deepStrictEqual(node.duplicateThrows, {
    name: 'TypeError',
    code: 'ERR_HTTP2_HEADER_SINGLE_VALUE',
    message: 'Header field "content-length" must only have a single value'
  }, 'read off the running node binary');
  assert.deepStrictEqual(node.post, { response: 1, end: 1, close: 1, data: '', errors: [] });
  assert.deepStrictEqual(node.empty, {
    response: 0, end: 0, close: 1, data: '',
    errors: [{
      code: 'ERR_HTTP2_STREAM_ERROR',
      message: 'Stream closed with error code NGHTTP2_PROTOCOL_ERROR'
    }]
  });
  assert.strictEqual(node.serverStreams, 1);
  assert.deepStrictEqual(node.errors, []);
});

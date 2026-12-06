// Port of node's `test/parallel/test-http2-server-push-stream.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: a server stream handler pushes a second stream, responds
// on the pushed stream and then attempts a nested push, which must be refused
// with ERR_HTTP2_NESTED_PUSH. The client receives the PUSH_PROMISE as a session
// 'stream' event with the promised request headers, the pushed stream emits
// 'push' with the response headers, its body is read to EOF, and the original
// request completes with body 'test'.
//
// Adaptations: `common`, `common.mustCall`, `common.mustNotCall`,
// `common.mustSucceed`, `common.hasCrypto` and the HTTP/1-style URL are replaced
// by recorded facts on a loopback port; the port embedded in `:authority` is
// normalised to 'PORT' so the comparison is port-independent. The client is
// fixed to node:http2 and the server implementation is varied. A short quiet
// window lets the pushed-stream 'end' land after the request ends; all waits
// are behind bounded guards, every sink stops recording before teardown, the
// client is destroyed and the server closed in a finally. The generated `date`
// header is not part of the comparison.
//
// Node values pinned (read off the running v26.12.1 binary with
// out/probe-u-pushstream.js): the promise headers are scheme 'http', method
// 'GET', path '/foobar' and authority the loopback port; the pushed stream's
// 'push' event carries :status 200, content-type 'text/html' and x-push-data
// 'pushed by server' with a numeric flags argument, never 'aborted', and body
// 'pushed by server data' ending cleanly; the request body is 'test'. The nested
// push throws Error / ERR_HTTP2_NESTED_PUSH with message 'A push stream cannot
// initiate another push stream.'; h2lean now reports the same class, code and
// message.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer, connect } = require('../diff-harness');

function errFact(err) {
  return {
    name: err.name,
    code: err.code === undefined ? 'undefined' : err.code,
    message: err.message
  };
}

function withTimeout(promise, label, ms) {
  let timer;
  const guard = new Promise((_, reject) => {
    timer = setTimeout(() => reject(new Error(`timeout: ${label}`)), ms);
    timer.unref();
  });
  return Promise.race([promise, guard]).finally(() => clearTimeout(timer));
}

function quiet(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms).unref());
}

function norm(value, port) {
  return typeof value === 'string' ? value.replace(String(port), 'PORT') : value;
}

async function arm(impl) {
  const facts = {
    pushCb: null, serverNestedThrows: [], clientStreams: [],
    reqBody: '', serverErrors: [], clientErrors: []
  };
  let recording = true;
  const server = impl.createServer();
  server.on('error', (err) => {
    if (recording) {
      facts.serverErrors.push(err.code || err.message);
    }
  });
  server.on('stream', (stream, headers) => {
    const port = server.address().port;
    if (headers[':path'] === '/') {
      stream.pushStream({
        ':scheme': 'http', ':path': '/foobar', ':authority': `127.0.0.1:${port}`
      }, (err, push, promiseHeaders) => {
        if (recording) {
          facts.pushCb = {
            err: err ? errFact(err) : null,
            headers: {
              ':scheme': promiseHeaders[':scheme'],
              ':method': promiseHeaders[':method'],
              ':path': promiseHeaders[':path'],
              ':authority': norm(promiseHeaders[':authority'], port)
            }
          };
        }
        push.respond({
          'content-type': 'text/html', ':status': 200, 'x-push-data': 'pushed by server'
        });
        push.end('pushed by server data');
        try {
          push.pushStream({}, () => {});
          if (recording) {
            facts.serverNestedThrows.push(null);
          }
        } catch (nested) {
          if (recording) {
            facts.serverNestedThrows.push(errFact(nested));
          }
        }
        stream.end('test');
      });
    }
    stream.respond({ 'content-type': 'text/html', ':status': 200 });
  });
  let client;
  try {
    const port = await listen(server);
    client = connect(port);
    client.on('error', (err) => {
      if (recording) {
        facts.clientErrors.push(err.code || err.message);
      }
    });
    client.on('stream', (stream, headers) => {
      const rec = {
        headers: {
          ':scheme': headers[':scheme'], ':method': headers[':method'],
          ':path': headers[':path'], ':authority': norm(headers[':authority'], port)
        },
        pushes: [], aborted: 0, body: '', ended: false
      };
      stream.on('push', (h, flags) => {
        if (recording) {
          rec.pushes.push({
            headers: {
              ':status': h[':status'], 'content-type': h['content-type'], 'x-push-data': h['x-push-data']
            },
            flagsType: typeof flags
          });
        }
      });
      stream.on('aborted', () => {
        if (recording) {
          rec.aborted++;
        }
      });
      stream.on('error', () => {});
      stream.setEncoding('latin1');
      stream.on('data', (chunk) => {
        if (recording) {
          rec.body += chunk;
        }
      });
      stream.on('end', () => {
        if (recording) {
          rec.ended = true;
        }
      });
      if (recording) {
        facts.clientStreams.push(rec);
      }
      stream.resume();
    });
    const req = client.request({ ':path': '/' });
    req.on('error', () => {});
    req.setEncoding('latin1');
    req.on('data', (chunk) => {
      if (recording) {
        facts.reqBody += chunk;
      }
    });
    await withTimeout(new Promise((resolve, reject) => {
      req.on('end', resolve);
      req.on('error', reject);
      req.end();
    }), 'push response', 5000);
    await quiet(60);
  } finally {
    recording = false;
    if (client) {
      client.destroy();
    }
    await closeServer(server);
  }
  return facts;
}

test('upstream server-push-stream: push promise, push body and nested-push refusal', async () => {
  const native = await arm(http2);
  const ours = await arm(h2lean);
  const expected = {
    pushCb: {
      err: null,
      headers: { ':scheme': 'http', ':method': 'GET', ':path': '/foobar', ':authority': '127.0.0.1:PORT' }
    },
    serverNestedThrows: [{
      name: 'Error',
      code: 'ERR_HTTP2_NESTED_PUSH',
      message: 'A push stream cannot initiate another push stream.'
    }],
    clientStreams: [{
      headers: { ':scheme': 'http', ':method': 'GET', ':path': '/foobar', ':authority': '127.0.0.1:PORT' },
      pushes: [{
        headers: {
          ':status': 200, 'content-type': 'text/html', 'x-push-data': 'pushed by server'
        },
        flagsType: 'number'
      }],
      aborted: 0,
      body: 'pushed by server data',
      ended: true
    }],
    reqBody: 'test',
    serverErrors: [],
    clientErrors: []
  };
  assert.deepStrictEqual(native, expected,
    'the push transcript was read off the running node binary');
  assert.deepStrictEqual(ours, expected);
});

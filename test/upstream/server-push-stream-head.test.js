// Port of node's `test/parallel/test-http2-server-push-stream-head.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: pushStream() is called with :method HEAD. The pushed stream
// must be already ended on the writable side, respond() must still send a
// header-only response, and writing to it afterwards must emit
// ERR_STREAM_WRITE_AFTER_END. On the client the PUSH_PROMISE carries method HEAD
// and the pushed stream emits 'push' with no data, then 'end' and 'close'; the
// original request still completes with body 'test'.
//
// Adaptations: `common`, `common.mustCall`, `common.mustNotCall`,
// `common.expectsError`, `common.hasCrypto`, `Countdown` and the HTTP/1-style URL
// are replaced by recorded facts on a loopback port. The private
// `_writableState.ended` assertion is not pinned because it is not surface API;
// the public `writableEnded` is recorded instead. The generated `date` header
// and the port inside `:authority` are normalised out. The client is fixed to
// node:http2 and the server implementation is varied; a short bounded quiet
// window lets the pushed stream's terminal events land, all awaits are
// bounded, sinks stop recording before teardown, the client is destroyed and
// the server closed in a finally.
//
// Node values pinned (read off the running v26.12.1 binary with
// out/probe-u-pushhead.js): the push callback gets err null and public
// writableEnded true both before and after respond(); the post-end write returns
// false and the pushed stream emits one error, Error /
// ERR_STREAM_WRITE_AFTER_END "write after end". The client sees one PUSH_PROMISE
// with method HEAD, scheme 'http', path '/' and authority the loopback port, one
// 'push' with :status 200 (plus the generated date, ignored), no data, 'end' and
// 'close' both firing, and the request body 'test'. h2lean now reports
// writableEnded true both before and after respond(); its private
// `_writableState` is not pinned.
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

function clean(headers, port) {
  const out = {};
  for (const [key, value] of Object.entries(headers)) {
    if (key === 'date') {
      continue;
    }
    out[key] = key === ':authority' && typeof value === 'string'
      ? value.replace(String(port), 'PORT')
      : value;
  }
  return out;
}

async function arm(impl) {
  const facts = {
    server: {
      cbErr: null, writableEndedBeforeRespond: null, writableEndedAfterRespond: null,
      writeReturn: null, pushError: null
    },
    clientStreams: [], reqBody: '', serverErrors: [], clientErrors: []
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
        ':scheme': 'http', ':method': 'HEAD', ':authority': `127.0.0.1:${port}`
      }, (err, push) => {
        if (recording) {
          facts.server.cbErr = err ? errFact(err) : null;
          facts.server.writableEndedBeforeRespond = push.writableEnded;
        }
        push.on('error', (writeErr) => {
          if (recording) {
            facts.server.pushError = errFact(writeErr);
          }
        });
        push.respond();
        if (recording) {
          facts.server.writableEndedAfterRespond = push.writableEnded;
        }
        const returned = push.write('test');
        if (recording) {
          facts.server.writeReturn = returned;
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
        headers: clean(headers, port), pushes: [], data: '', ended: false, closed: false
      };
      stream.on('push', (h, flags) => {
        if (recording) {
          rec.pushes.push({ headers: clean(h, port), flagsType: typeof flags });
        }
      });
      stream.on('data', (chunk) => {
        if (recording) {
          rec.data += chunk;
        }
      });
      stream.on('end', () => {
        if (recording) {
          rec.ended = true;
        }
      });
      stream.on('close', () => {
        if (recording) {
          rec.closed = true;
        }
      });
      stream.on('error', () => {});
      if (recording) {
        facts.clientStreams.push(rec);
      }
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
    }), 'head response', 5000);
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

test('upstream server-push-stream-head: HEAD push is header-only and ends the writable', async () => {
  const native = await arm(http2);
  const ours = await arm(h2lean);
  const expected = {
    server: {
      cbErr: null,
      writableEndedBeforeRespond: true,
      writableEndedAfterRespond: true,
      writeReturn: false,
      pushError: { name: 'Error', code: 'ERR_STREAM_WRITE_AFTER_END', message: 'write after end' }
    },
    clientStreams: [{
      headers: {
        ':method': 'HEAD', ':scheme': 'http', ':path': '/', ':authority': '127.0.0.1:PORT'
      },
      pushes: [{ headers: { ':status': 200 }, flagsType: 'number' }],
      data: '',
      ended: true,
      closed: true
    }],
    reqBody: 'test',
    serverErrors: [],
    clientErrors: []
  };
  assert.deepStrictEqual(native, expected,
    'the HEAD push transcript was read off the running node binary');
  assert.deepStrictEqual(ours, expected);
});

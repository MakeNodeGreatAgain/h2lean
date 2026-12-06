// Port of node's `test/parallel/test-http2-too-many-headers.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: a server is created with maxHeaderListPairs: 0, which node
// clamps to the RFC minimum of four fields, and must never see a stream. A client
// sends one ordinary field and expects the stream to be refused with
// RST_STREAM(ENHANCE_YOUR_CALM), an ERR_HTTP2_STREAM_ERROR on the request and
// req.rstCode 11. The point is that the field-count limit is enforced before the
// application handler is reached.
//
// Adaptations: `common`, `common.mustCall` and `common.expectsError` are replaced
// by recorded facts; the generated certificate fixture and `localhost` are not
// needed for an h2c exchange. Both arms run the same script: the client is bound
// to the server's loopback port, the server answers any stream it is given, and
// the request's error, close, rstCode and response are recorded. The wait is
// bounded and records HANG instead of leaving the file silent; every client is
// destroyed and every server closed in a finally block, with error sinks on all
// sessions and streams. The generated `date` header is not part of the recorded
// facts (only :status and the body are read).
//
// Node values pinned (read off the running v26.12.1 binary with
// out/probe-port-headers.js): the server never sees a stream or a request, the
// client request errors with Error/ERR_HTTP2_STREAM_ERROR "Stream closed with
// error code NGHTTP2_ENHANCE_YOUR_CALM", req.rstCode is 11, there is no response
// and no session error. h2lean enforces the same cap (clamped to four fields,
// pseudo-headers counted) and produces the same transcript.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

const ENHANCE_YOUR_CALM = http2.constants.NGHTTP2_ENHANCE_YOUR_CALM;

function errorFact(err) {
  if (err === null || err === undefined) {
    return null;
  }
  return { name: err.name, code: err.code, message: err.message };
}

async function arm(impl) {
  const facts = {
    events: [], errors: [], sawStream: false, sawRequest: false,
    response: null, body: ''
  };
  const server = impl.createServer({ maxHeaderListPairs: 0 }, (req, res) => {
    res.end('ok');
  });
  server.on('error', (err) => facts.errors.push('server:' + (err.code || err.message)));
  server.on('stream', (stream) => {
    facts.sawStream = true;
    stream.on('error', () => {});
  });
  server.on('request', () => {
    facts.sawRequest = true;
  });
  let client;
  try {
    const port = await listen(server);
    client = impl.connect(`http://127.0.0.1:${port}`);
    client.on('error', (err) => facts.errors.push('client:' + (err.code || err.message)));
    await new Promise((resolve) => {
      const timer = setTimeout(() => {
        facts.events.push('HANG');
        resolve();
      }, 3000);
      const finish = () => {
        clearTimeout(timer);
        resolve();
      };
      client.on('remoteSettings', () => {
        const req = client.request({ foo: 'bar' });
        req.on('error', (err) => {
          facts.reqError = errorFact(err);
        });
        req.on('response', (headers) => {
          facts.response = headers[':status'];
        });
        req.setEncoding('latin1');
        req.on('data', (chunk) => {
          facts.body += chunk;
        });
        req.on('close', () => {
          facts.rstCode = req.rstCode;
          facts.events.push('reqClose');
          finish();
        });
      });
    });
  } finally {
    if (client) {
      client.destroy();
    }
    await closeServer(server);
  }
  return facts;
}

test('upstream too-many-headers: a field-count refusal is pinned from node', async () => {
  const native = await arm(http2);
  const ours = await arm(h2lean);
  const expected = {
    events: ['reqClose'],
    errors: [],
    sawStream: false,
    sawRequest: false,
    response: null,
    body: '',
    reqError: {
      name: 'Error',
      code: 'ERR_HTTP2_STREAM_ERROR',
      message: 'Stream closed with error code NGHTTP2_ENHANCE_YOUR_CALM'
    },
    rstCode: ENHANCE_YOUR_CALM
  };
  assert.deepStrictEqual(native, expected,
    'the refusal, error and reset code were read off the running node binary');

  assert.deepStrictEqual(ours, native);
});

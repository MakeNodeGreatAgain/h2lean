// Port of node's `test/parallel/test-http2-too-large-headers.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: for each of the two setting names maxHeaderListSize and
// maxHeaderSize, a server advertises a 100-octet header-list cap and must never
// see a stream. A client sends an ordinary field whose value is a thousand
// bytes; the request is refused with RST_STREAM(ENHANCE_YOUR_CALM), errors with
// ERR_HTTP2_STREAM_ERROR and closes with req.rstCode 11. The two blocks check
// that the deprecated maxHeaderSize alias governs the same inbound limit.
//
// Adaptations: `common`, `common.mustCall` and `common.expectsError` are replaced
// by recorded facts and `localhost` by a loopback port; no certificate is needed
// for h2c. Each arm uses the same client/server script, records the peer's
// advertised settings, whether the handler was reached, the request error, the
// reset code and the response. The wait is bounded and records HANG on timeout;
// error sinks are installed on every client, server and stream and everything
// is destroyed or closed in a finally block. The generated `date` header is not
// recorded: only :status and the body are read.
//
// Node values pinned (read off the running v26.12.1 binary with
// out/probe-port-headers.js): with either setting name the server advertises
// 100 for both maxHeaderListSize and maxHeaderSize, never sees the stream, the
// request errors with Error/ERR_HTTP2_STREAM_ERROR "Stream closed with error
// code NGHTTP2_ENHANCE_YOUR_CALM" and closes with rstCode 11. h2lean agrees for
// maxHeaderListSize; the deprecated maxHeaderSize alias now maps onto the same
// initial setting and inbound guard, so both names produce the same transcript.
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

async function arm(impl, settingName) {
  const facts = {
    events: [], errors: [], sawStream: false, sawRequest: false,
    response: null, body: ''
  };
  const server = impl.createServer({ settings: { [settingName]: 100 } }, (req, res) => {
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
      client.on('remoteSettings', (settings) => {
        facts.advertised = {
          maxHeaderListSize: settings.maxHeaderListSize,
          maxHeaderSize: settings.maxHeaderSize
        };
        const req = client.request({ foo: 'a'.repeat(1000) });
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

test('upstream too-large-headers: maxHeaderListSize is refused on both stacks', async () => {
  const native = await arm(http2, 'maxHeaderListSize');
  const ours = await arm(h2lean, 'maxHeaderListSize');
  const expected = {
    events: ['reqClose'],
    errors: [],
    sawStream: false,
    sawRequest: false,
    advertised: { maxHeaderListSize: 100, maxHeaderSize: 100 },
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
    'the 100-octet refusal was read off the running node binary');
  assert.deepStrictEqual(ours, expected);
});

test('upstream too-large-headers: the maxHeaderSize alias is honoured by h2lean', async () => {
  const native = await arm(http2, 'maxHeaderSize');
  const ours = await arm(h2lean, 'maxHeaderSize');
  assert.deepStrictEqual(native, {
    events: ['reqClose'],
    errors: [],
    sawStream: false,
    sawRequest: false,
    advertised: { maxHeaderListSize: 100, maxHeaderSize: 100 },
    response: null,
    body: '',
    reqError: {
      name: 'Error',
      code: 'ERR_HTTP2_STREAM_ERROR',
      message: 'Stream closed with error code NGHTTP2_ENHANCE_YOUR_CALM'
    },
    rstCode: ENHANCE_YOUR_CALM
  }, 'the alias refusal was read off the running node binary');

  assert.deepStrictEqual(ours, native);
});

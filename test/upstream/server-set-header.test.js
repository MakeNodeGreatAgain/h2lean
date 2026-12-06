// Port of node's `test/parallel/test-http2-server-set-header.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: a compat server sets 'foobar', 'X-POWERED-BY' and the forbidden
// HTTP/1 'connection' header, then ends with a body. Upstream asserts the two custom
// headers arrive lowercased, the body is intact and an UnsupportedWarning is emitted
// for the dropped connection header.
//
// Adaptations: `common.expectWarning` becomes a process 'warning' listener recorded by
// name and message; `common.mustCall` becomes recorded facts; the client is fixed to
// node:http2 and only the server is varied so the wire result is attributable to the
// server. The generated `date` header is deleted from the response comparison. The
// client is destroyed and the server closed in a finally block; the wait is bounded.
//
// Node values pinned (read off the running v26.12.1 binary with out/probe-setheader-
// variant.js): response headers { ':status': 200, foobar: 'baz',
// 'x-powered-by': 'node-test' }, events ['response', 'end', 'close'], the exact body,
// and one UnsupportedWarning "The provided connection header is not valid, the value
// will be dropped from the header and will never be in use." h2lean now drops the
// field with the same once-per-process warning and matches the whole transcript.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

const BODY = '<html><head></head><body><h1>this is some data</h2></body></html>';
const WARNING = {
  name: 'UnsupportedWarning',
  message: 'The provided connection header is not valid, the value will be dropped ' +
    'from the header and will never be in use.'
};

function verdict(err) {
  return err === null || err === undefined ? null : {
    name: err.name, code: err.code, message: err.message
  };
}

async function arm(serverLib) {
  const facts = {
    warnings: [], serverErrors: [], clientErrors: [], reqErrors: [],
    events: [], headers: null, body: null, timedOut: false
  };
  const onWarning = (warning) => {
    facts.warnings.push({ name: warning.name, message: warning.message });
  };
  process.on('warning', onWarning);
  const srv = serverLib.createServer();
  srv.on('error', (err) => facts.serverErrors.push(verdict(err)));
  srv.on('request', (req, res) => {
    res.setHeader('foobar', 'baz');
    res.setHeader('X-POWERED-BY', 'node-test');
    res.setHeader('connection', 'connection-test');
    res.end(BODY);
  });
  let client;
  try {
    const port = await listen(srv);
    client = http2.connect(`http://127.0.0.1:${port}`);
    client.on('error', (err) => facts.clientErrors.push(verdict(err)));
    const req = client.request({ ':path': '/' });
    for (const ev of ['response', 'end', 'close']) {
      req.on(ev, () => facts.events.push(ev));
    }
    req.on('response', (headers) => {
      // Object.keys drops node's sensitiveHeaders symbol as well as the date header.
      const copy = {};
      for (const key of Object.keys(headers)) {
        copy[key] = headers[key];
      }
      delete copy.date;
      facts.headers = copy;
    });
    req.on('error', (err) => facts.reqErrors.push(verdict(err)));
    req.setEncoding('utf8');
    let data = '';
    req.on('data', (chunk) => {
      data += chunk;
    });
    req.on('end', () => {
      facts.body = data;
    });
    req.end();
    await new Promise((resolve) => {
      const timer = setTimeout(() => {
        facts.timedOut = true;
        resolve();
      }, 6000);
      req.on('close', () => {
        clearTimeout(timer);
        resolve();
      });
    });
    await new Promise((resolve) => setTimeout(resolve, 20));
  } finally {
    process.removeListener('warning', onWarning);
    if (client) {
      client.destroy();
    }
    await closeServer(srv);
  }
  return facts;
}

test('upstream server-set-header: the two custom headers and the warning', async () => {
  const native = await arm(http2);
  assert.deepStrictEqual(native.warnings, [WARNING]);
  assert.deepStrictEqual(native.serverErrors, []);
  assert.deepStrictEqual(native.headers, {
    ':status': 200, foobar: 'baz', 'x-powered-by': 'node-test'
  }, 'the header block was read off the running node binary');

  const ours = await arm(h2lean);
  assert.deepStrictEqual(ours.warnings, native.warnings);
  assert.deepStrictEqual(ours.serverErrors, native.serverErrors);
  assert.deepStrictEqual(ours.headers, native.headers);
});

test('upstream server-set-header: body and event order', async () => {
  const native = await arm(http2);
  assert.deepStrictEqual({
    events: native.events, body: native.body,
    clientErrors: native.clientErrors, reqErrors: native.reqErrors, timedOut: native.timedOut
  }, {
    events: ['response', 'end', 'close'], body: BODY,
    clientErrors: [], reqErrors: [], timedOut: false
  }, 'the body transcript was read off the running node binary');

  const ours = await arm(h2lean);
  assert.deepStrictEqual({
    events: ours.events, body: ours.body,
    clientErrors: ours.clientErrors, reqErrors: ours.reqErrors, timedOut: ours.timedOut
  }, {
    events: ['response', 'end', 'close'], body: BODY,
    clientErrors: [], reqErrors: [], timedOut: false
  });
});

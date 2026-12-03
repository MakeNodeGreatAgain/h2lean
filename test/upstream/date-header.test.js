// Port of node's `test/parallel/test-http2-date-header.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: a server calls `stream.respond()` with no headers and `stream.end()`;
// the client checks that the stack filled in a usable `date` header. Upstream's own assertion
// (`new Date().toString() !== 'Invalid Date'`) does not inspect the received header at all,
// so this port asserts the observable fact it was aiming at: the response block carries a
// `date` field, its value is a string, it parses as a date and it is an IMF-fixdate in GMT.
//
// Adaptations: `common.mustCall` becomes recorded facts and `common.hasCrypto` is irrelevant
// for h2c; `localhost` becomes the harness's fixed 127.0.0.1 loopback port. The same script
// runs against node:http2 and against h2lean with each stack's own client. The clock reading
// itself is deliberately NOT pinned -- only its presence, type, parseability and shape are;
// no other port compares this generated field. Client and server are destroyed/closed in a
// finally block, the wait is bounded and error sinks are installed before the request.
//
// Node values pinned (read off the running v26.12.1 binary): the response keys are
// [':status', 'date'] with status 200; `date` is a string matching
// /^[A-Z][a-z]{2}, \d{2} [A-Z][a-z]{2} \d{4} \d{2}:\d{2}:\d{2} GMT$/ and `Date.parse(date)`
// is a finite number; the body is empty and no error was emitted. The value changes with the
// clock, so no exact timestamp is a valid expectation.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

const IMF_FIXDATE = /^[A-Z][a-z]{2}, \d{2} [A-Z][a-z]{2} \d{4} \d{2}:\d{2}:\d{2} GMT$/;

function withTimeout(promise, label) {
  let timer;
  const guard = new Promise((_, reject) => {
    timer = setTimeout(() => reject(new Error(`timeout: ${label}`)), 6000);
    timer.unref();
  });
  return Promise.race([promise, guard]).finally(() => clearTimeout(timer));
}

async function dateHeaderArm(lib) {
  const facts = {
    keys: null, status: null, dateType: null, dateIsFixdate: null,
    dateParses: null, body: null, error: null
  };
  const fail = (err) => {
    if (facts.error === null) {
      facts.error = err.code || err.message;
    }
  };
  const srv = lib.createServer();
  srv.on('stream', (stream) => {
    stream.on('error', fail);
    stream.respond();
    stream.end();
  });
  srv.on('error', fail);
  const port = await listen(srv);
  const client = lib.connect(`http://127.0.0.1:${port}`);
  client.on('error', fail);
  try {
    const req = client.request();
    req.on('error', fail);
    req.on('response', (h) => {
      facts.keys = Object.keys(h).sort();
      facts.status = h[':status'];
      facts.dateType = typeof h.date;
      facts.dateIsFixdate = typeof h.date === 'string' && IMF_FIXDATE.test(h.date);
      facts.dateParses = typeof h.date === 'string' && Number.isFinite(Date.parse(h.date));
    });
    req.setEncoding('utf8');
    let body = '';
    req.on('data', (chunk) => {
      body += chunk;
    });
    req.on('end', () => {
      facts.body = body;
    });
    await withTimeout(new Promise((resolve) => req.once('close', resolve)), 'date-header close');
  } finally {
    client.destroy();
    await closeServer(srv);
  }
  return facts;
}

test('upstream date-header: respond() supplies a valid IMF-fixdate', async () => {
  const node = await dateHeaderArm(http2);
  const ours = await dateHeaderArm(h2lean);
  assert.deepStrictEqual(node, {
    keys: [':status', 'date'],
    status: 200,
    dateType: 'string',
    dateIsFixdate: true,
    dateParses: true,
    body: '',
    error: null
  }, 'presence, shape and parseability were read off the running v26.12.1 binary');
  assert.deepStrictEqual(ours, node);
});

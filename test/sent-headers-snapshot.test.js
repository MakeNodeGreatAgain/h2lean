// `stream.sentHeaders` snapshots an object header map inside respond(), the way
// node's prepareResponseHeadersObject() copies it into kSentHeaders at
// internal/http2/core.js:2666-2671 -- a later write to the caller's object is
// not visible. An array is kept raw (core.js:2664-2665, :2228-2256) and folded
// by the getter, so a later write there IS visible. The frozen-object case
// cannot be mutated either way; it is the shape the response-block cache keys
// by identity, and the view still resolves :status and date.
//
// Values below were measured on a live node v26.14.0 server. The same script
// runs against h2lean's default and against `lazySentHeaders: true`, which
// restores h2lean's old getter-time view for every form.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../index');
const { listen, closeServer } = require('./diff-harness');

async function snapshot(lib, options, shape) {
  const facts = {};
  const server = lib.createServer(options);
  server.on('stream', (stream) => {
    stream.on('error', () => {});
    let headers;
    if (shape === 'object') {
      headers = { ':status': 201, abc: 'one' };
    } else if (shape === 'frozen') {
      headers = Object.freeze({ ':status': 404, abc: 'one' });
    } else {
      headers = [':status', '201', 'abc', 'one'];
    }
    stream.respond(headers, { endStream: true });
    if (shape === 'object') {
      headers.abc = 'TWO';
      headers.late = 'LATE';
    } else if (shape === 'array') {
      headers[3] = 'TWO';
      headers.push('late', 'LATE');
    }
    const sent = stream.sentHeaders;
    facts.proto = Object.getPrototypeOf(sent) === null ? 'null' : 'other';
    facts.isCallerObject = sent === headers;
    facts.abc = sent.abc;
    facts.late = sent.late;
    facts.status = sent[':status'];
    facts.statusType = typeof sent[':status'];
    facts.dateType = typeof sent.date;
    facts.keys = Object.keys(sent).sort().join(',');
    facts.stable = stream.sentHeaders === sent;
  });
  const port = await listen(server);
  const client = http2.connect(`http://127.0.0.1:${port}`);
  client.on('error', () => {});
  await new Promise((resolve, reject) => {
    const req = client.request();
    req.on('error', reject);
    req.resume();
    req.on('end', resolve);
    req.end();
  });
  client.destroy();
  await closeServer(server);
  return facts;
}

const OBJECT_NODE = {
  proto: 'null', isCallerObject: false, abc: 'one', late: undefined,
  status: 201, statusType: 'number', dateType: 'string',
  keys: ':status,abc,date', stable: true
};
const FROZEN_NODE = {
  proto: 'null', isCallerObject: false, abc: 'one', late: undefined,
  status: 404, statusType: 'number', dateType: 'string',
  keys: ':status,abc,date', stable: true
};
const ARRAY_NODE = {
  proto: 'null', isCallerObject: false, abc: 'TWO', late: 'LATE',
  status: '201', statusType: 'string', dateType: 'string',
  keys: ':status,abc,date,late', stable: true
};

test('sentHeaders: an unfrozen object is copied in respond()', async () => {
  const node = await snapshot(http2, undefined, 'object');
  assert.deepStrictEqual(node, OBJECT_NODE);
  const ours = await snapshot(h2lean, undefined, 'object');
  assert.deepStrictEqual(ours, node);
  // The option is the old observable behaviour, not a second wire shape.
  const lazy = await snapshot(h2lean, { lazySentHeaders: true }, 'object');
  assert.strictEqual(lazy.abc, 'TWO');
  assert.strictEqual(lazy.late, 'LATE');
  assert.strictEqual(lazy.keys, ':status,abc,date,late');
  assert.deepStrictEqual({ ...lazy, abc: 'one', late: undefined,
    keys: ':status,abc,date' }, node);
});

test('sentHeaders: a frozen object still resolves :status in the view', async () => {
  const node = await snapshot(http2, undefined, 'frozen');
  assert.deepStrictEqual(node, FROZEN_NODE);
  assert.deepStrictEqual(await snapshot(h2lean, undefined, 'frozen'), node);
  assert.deepStrictEqual(await snapshot(h2lean, { lazySentHeaders: true }, 'frozen'), node);
});

test('sentHeaders: an array stays lazy on both stacks', async () => {
  const node = await snapshot(http2, undefined, 'array');
  assert.deepStrictEqual(node, ARRAY_NODE);
  assert.deepStrictEqual(await snapshot(h2lean, undefined, 'array'), node);
  assert.deepStrictEqual(await snapshot(h2lean, { lazySentHeaders: true }, 'array'), node);
});

// Port of node's `test/parallel/test-http2-createwritereq.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a (CONTRIBUTING.md §1: the upstream file is a
// scenario source, node's measured value is the expectation).
//
// Upstream scenario: a client request writes the same string with every encoding node's
// createWriteReq helper accepts -- buffer, ascii, latin1, binary, utf8, utf-8, ucs2,
// ucs-2, utf16le, utf-16le and the upper-case UTF8 fall-through -- and the server
// compares each received DATA chunk against Buffer.from(string, encoding). The request
// is a Writable with decodeStrings false, so the encoding reaches the write verbatim.
//
// Adaptations: `common.mustCall` becomes recorded per-encoding bytes; `--expose-gc`
// and the destroy() override that schedules a collection for an old node GC issue are
// not part of the observable scenario and are left out; the lower-level server handler
// becomes the compat 'request' handler so req.url names the encoding. The peer server
// is node:http2 in the pinned arm, and all four pairs run to attribute any difference.
// Every client is destroyed and every server closed in a finally block.
//
// Node values pinned (read off the running v26.12.1 binary): the bytes for 'a¡Ā😀'
// are 61c2a1c480f09f9880 for buffer/utf8/utf-8/UTF8, 61a1003d00 for
// ascii/latin1/binary and 6100a10000013dd800de for ucs2/ucs-2/utf16le/utf-16le;
// every write returns true and every request has _writableState.decodeStrings false.
//
// KNOWN DIVERGENCE: h2lean's client stream has a private _writableState object without
// a decodeStrings field (the getter reads undefined), while node's is explicitly
// false. The bytes on the wire agree on both stacks, so the comparison covers the
// observable surface and pins the private-field difference separately.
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
  });
  return Promise.race([promise, guard]).finally(() => clearTimeout(timer));
}

const testString = 'a\u00A1\u0100\uD83D\uDE00';
const encodings = {
  buffer: 'utf8',
  ascii: 'ascii',
  latin1: 'latin1',
  binary: 'latin1',
  utf8: 'utf8',
  'utf-8': 'utf8',
  ucs2: 'ucs2',
  'ucs-2': 'ucs2',
  utf16le: 'ucs2',
  'utf-16le': 'ucs2',
  UTF8: 'utf8'
};

async function writeArm(serverLib, clientLib) {
  const server = serverLib.createServer();
  const facts = { bytes: {}, decodeStrings: {}, writeReturns: {}, errors: [] };
  server.on('error', (err) => facts.errors.push(`server:${err.code || err.message}`));
  server.on('request', (req, res) => {
    const encoding = req.url.slice(1);
    const chunks = [];
    req.on('data', (chunk) => chunks.push(chunk));
    req.on('end', () => {
      facts.bytes[encoding] = Buffer.concat(chunks).toString('hex');
      res.end();
    });
  });
  const port = await listen(server);
  let client;
  try {
    client = clientLib.connect(`http://localhost:${port}`);
    client.on('error', (err) => facts.errors.push(`client:${err.code || err.message}`));
    await withTimeout(new Promise((resolve) => {
      client.once('connect', resolve);
      client.once('error', resolve);
    }), 'connect handshake');
    for (const encoding of Object.keys(encodings)) {
      const req = client.request({ ':path': `/${encoding}`, ':method': 'POST' });
      const state = req._writableState;
      facts.decodeStrings[encoding] = state && state.decodeStrings !== undefined
        ? state.decodeStrings : 'undefined';
      facts.writeReturns[encoding] = req.write(
        encoding !== 'buffer' ? testString : Buffer.from(testString),
        encoding !== 'buffer' ? encoding : undefined);
      req.resume();
      await withTimeout(new Promise((resolve) => {
        req.on('end', resolve);
        req.on('close', resolve);
        req.on('error', (err) => {
          facts.errors.push(`req:${encoding}:${err.code || err.message}`);
          resolve();
        });
        req.end();
      }), `write ${encoding}`);
    }
    return facts;
  } finally {
    if (client) {
      client.destroy();
    }
    for (const session of server.sessions || []) {
      session.destroy();
    }
    await closeServer(server);
  }
}

const NODE_BYTES = {
  buffer: '61c2a1c480f09f9880',
  ascii: '61a1003d00',
  latin1: '61a1003d00',
  binary: '61a1003d00',
  utf8: '61c2a1c480f09f9880',
  'utf-8': '61c2a1c480f09f9880',
  ucs2: '6100a10000013dd800de',
  'ucs-2': '6100a10000013dd800de',
  utf16le: '6100a10000013dd800de',
  'utf-16le': '6100a10000013dd800de',
  UTF8: '61c2a1c480f09f9880'
};
const TRUE = Object.fromEntries(Object.keys(NODE_BYTES).map((key) => [key, true]));
const FALSE = Object.fromEntries(Object.keys(NODE_BYTES).map((key) => [key, false]));
const UNDEFINED = Object.fromEntries(Object.keys(NODE_BYTES).map((key) => [key, 'undefined']));

test('upstream createwritereq: node transcript', async () => {
  const native = await writeArm(http2, http2);
  assert.deepStrictEqual(native.bytes, NODE_BYTES, 'read off the running v26.12.1 binary');
  assert.deepStrictEqual(native.writeReturns, TRUE, 'read off the running v26.12.1 binary');
  assert.deepStrictEqual(native.decodeStrings, FALSE, 'read off the running v26.12.1 binary');
  assert.deepStrictEqual(native.errors, []);
});

test('upstream createwritereq: all pairs agree on the wire', async () => {
  for (const [serverLib, clientLib] of [
    [http2, h2lean], [h2lean, http2], [h2lean, h2lean]
  ]) {
    const ours = await writeArm(serverLib, clientLib);
    assert.deepStrictEqual(ours.bytes, NODE_BYTES,
      `client=${clientLib === h2lean ? 'h2lean' : 'node'} server=${serverLib === h2lean ? 'h2lean' : 'node'}`);
    assert.deepStrictEqual(ours.writeReturns, TRUE);
    assert.deepStrictEqual(ours.errors, []);
    if (clientLib === h2lean) {
      assert.deepStrictEqual(ours.decodeStrings, UNDEFINED);
    } else {
      assert.deepStrictEqual(ours.decodeStrings, FALSE);
    }
  }
});

// Port of node's `test/parallel/test-http2-respond-file-errors.js` at
// nodejs/node SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: inside one stream handler the test walks every wrong type
// for the offset, length and statCheck options, checks that statuses 204/205/
// 304 are refused as payload-forbidden, then checks the two state rules: a
// second response throws ERR_HTTP2_HEADERS_SENT and a response on a destroyed
// stream throws ERR_HTTP2_INVALID_STREAM. All are synchronous throws out of
// respondWithFile(); none is an 'error' event on the stream.
//
// Adaptations: node's fixtures/elipses.txt becomes a generated file in a
// temporary directory, `assert.throws` matchers become recorded {name, code,
// message} facts and mustCall becomes a bounded wait for the request's close.
// The generated `date` header is outside this scenario; the client is only
// used to drive the handler and to check that no late error appears. In
// particular the response block is not compared here: node v26 discards
// HEADERS queued when the handler destroys the stream in the same turn while
// h2lean frames them immediately (CONTRIBUTING.md §2, gated by
// SAME_TURN_HEADERS_DISCARDED), and that is not what this upstream test
// exercises. Clients are destroyed, servers closed and the directory removed
// in finally.
//
// Node values pinned (read off the running v26.12.1 binary with
// out/probe-respond-file.js): all 18 bad option values throw TypeError/
// ERR_INVALID_ARG_VALUE with "The property 'options.<name>' is invalid.
// Received <inspect(value)>"; the three statuses throw Error/
// ERR_HTTP2_PAYLOAD_FORBIDDEN with "Responses with <status> status must not
// have a payload"; headers-sent throws Error/ERR_HTTP2_HEADERS_SENT "Response
// has already been initiated."; a destroyed stream throws Error/
// ERR_HTTP2_INVALID_STREAM "The stream has been destroyed". h2lean produced
// the same 22 throws in the same session.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

const DATA = Buffer.from('a file with enough bytes to be sent\n');

function errorFact(err) {
  return err === null || err === undefined ? null : {
    name: err.name, code: err.code, message: err.message
  };
}

const TYPES = {
  boolean: true,
  function: () => {},
  number: 1,
  object: {},
  array: [],
  null: null,
  symbol: Symbol('test')
};

function observe(client) {
  return new Promise((resolve, reject) => {
    const facts = { close: false, errors: [] };
    const req = client.request();
    const timer = setTimeout(() => reject(new Error('timeout: validation request')), 6000);
    req.on('error', (err) => {
      facts.errors.push(errorFact(err));
    });
    req.on('close', () => {
      facts.close = true;
      clearTimeout(timer);
      resolve(facts);
    });
    req.end();
  });
}

async function arm(impl) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'h2-up-rerrs-'));
  const file = path.join(dir, 'file');
  fs.writeFileSync(file, DATA);
  const facts = { throws: [], errors: [] };
  const srv = impl.createServer();
  srv.on('error', (err) => facts.errors.push(`server:${errorFact(err)}`));
  srv.on('stream', (stream) => {
    stream.on('error', (err) => facts.errors.push(`stream:${errorFact(err)}`));
    const options = { offset: 'number', length: 'number', statCheck: 'function' };
    for (const option of Object.keys(options)) {
      for (const type of Object.keys(TYPES)) {
        if (type === options[option]) {
          continue;
        }
        try {
          stream.respondWithFile(file, { 'content-type': 'text/plain' },
            { [option]: TYPES[type] });
          facts.throws.push(`${option}/${type}:NO-THROW`);
        } catch (err) {
          facts.throws.push(`${option}/${type}:${JSON.stringify(errorFact(err))}`);
        }
      }
    }
    for (const status of [204, 205, 304]) {
      try {
        stream.respondWithFile(file, { 'content-type': 'text/plain', ':status': status });
        facts.throws.push(`status/${status}:NO-THROW`);
      } catch (err) {
        facts.throws.push(`status/${status}:${JSON.stringify(errorFact(err))}`);
      }
    }
    stream.respond({ ':status': 200 });
    try {
      stream.respondWithFile(file, { 'content-type': 'text/plain' });
      facts.throws.push('headersSent:NO-THROW');
    } catch (err) {
      facts.throws.push(`headersSent:${JSON.stringify(errorFact(err))}`);
    }
    stream.destroy();
    try {
      stream.respondWithFile(file, { 'content-type': 'text/plain' });
      facts.throws.push('destroyed:NO-THROW');
    } catch (err) {
      facts.throws.push(`destroyed:${JSON.stringify(errorFact(err))}`);
    }
  });
  let client;
  try {
    const port = await listen(srv);
    client = impl.connect(`http://127.0.0.1:${port}`);
    client.on('error', (err) => facts.errors.push(`client:${errorFact(err)}`));
    const observed = await observe(client);
    return JSON.parse(JSON.stringify({
      throws: facts.throws,
      clientClose: observed.close,
      clientErrors: observed.errors,
      errors: facts.errors
    }));
  } finally {
    if (client) {
      client.destroy();
    }
    await closeServer(srv);
    fs.rmSync(dir, { recursive: true, force: true });
  }
}

test('upstream respondWithFile: option, status and stream-state validation', async () => {
  const native = await arm(http2);
  const ours = await arm(h2lean);
  const invalid = (property, rendered) => JSON.stringify({
    name: 'TypeError',
    code: 'ERR_INVALID_ARG_VALUE',
    message: `The property 'options.${property}' is invalid. Received ${rendered}`
  });
  const expectedThrows = [];
  for (const property of ['offset', 'length', 'statCheck']) {
    const rendered = {
      boolean: 'true', function: '[Function: function]', number: '1',
      object: '{}', array: '[]', null: 'null', symbol: 'Symbol(test)'
    };
    for (const type of Object.keys(TYPES)) {
      if (type === { offset: 'number', length: 'number', statCheck: 'function' }[property]) {
        continue;
      }
      expectedThrows.push(`${property}/${type}:${invalid(property, rendered[type])}`);
    }
  }
  for (const status of [204, 205, 304]) {
    expectedThrows.push(`status/${status}:${JSON.stringify({
      name: 'Error',
      code: 'ERR_HTTP2_PAYLOAD_FORBIDDEN',
      message: `Responses with ${status} status must not have a payload`
    })}`);
  }
  expectedThrows.push(`headersSent:${JSON.stringify({
    name: 'Error', code: 'ERR_HTTP2_HEADERS_SENT',
    message: 'Response has already been initiated.'
  })}`);
  expectedThrows.push(`destroyed:${JSON.stringify({
    name: 'Error', code: 'ERR_HTTP2_INVALID_STREAM',
    message: 'The stream has been destroyed'
  })}`);
  const expected = { throws: expectedThrows, clientClose: true, clientErrors: [], errors: [] };
  assert.deepStrictEqual(native, expected,
    'the 22 synchronous throws were read off the running node binary');
  assert.deepStrictEqual(ours, native);
});

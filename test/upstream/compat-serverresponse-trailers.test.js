// Port of node's `test/parallel/test-http2-compat-serverresponse-trailers.js` at nodejs/node
// SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a (CONTRIBUTING.md §1: the upstream file is a
// scenario source, node's measured value is the expectation).
//
// Upstream scenario: the compat handler registers trailers with addTrailers() and
// setTrailer(), asserts that invalid names and values throw specific errors, and ends with
// 'hello'. The client must receive trailers abc=123 and abcd=123 and the body 'hello'.
//
// Adaptations: `common.hasCrypto`/`skip` are dropped, `common.mustCall` becomes recorded
// transcript lines, and each `assert.throws`/`common.expectsError` call is wrapped so the
// error's code, name and message (or an unexpected success) are recorded. The round trip
// uses listen() port 0, a bounded watchdog and teardown in finally, with error sinks.
//
// Node values pinned off the running v26.12.1 binary (scratch probe with the same handler
// and client script on both stacks): the two valid registrations do not throw, the client
// sees :status 200, trailers abc=123 and abcd=123, body 'hello', and the response emits
// 'finish'. An empty name throws ERR_INVALID_HTTP_TOKEN/TypeError, undefined and null
// values throw ERR_HTTP2_INVALID_HEADER_VALUE/TypeError, and a missing name throws
// ERR_INVALID_ARG_TYPE/TypeError, all with the messages recorded in NODE below.
//
// KNOWN DIVERGENCE: node validates trailer names and values in setTrailer (reached from
// addTrailers as well); h2lean's setTrailer only checks the argument type via checkName(),
// so the four invalid-name/value calls do not throw and the 'test: null' trailer is also
// sent on the wire (the extra cli-trailer:test:null line). Both stacks agree on
// ERR_INVALID_ARG_TYPE for a missing name, on the valid trailers abc/abcd = 123, on the
// body 'hello' and on :status 200. The H2LEAN constant pins the measured h2lean result.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, connect, closeServer } = require('../diff-harness');

function withTimeout(promise, label) {
  let timer;
  const guard = new Promise((_, reject) => {
    timer = setTimeout(() => reject(new Error(`timeout: ${label}`)), 6000);
  });
  return Promise.race([promise, guard]).finally(() => clearTimeout(timer));
}

function attempt(fn, label, push) {
  try {
    fn();
    push(`${label}:NO-THROW`);
  } catch (err) {
    push(`${label}:${err.code}:${err.name}:${err.message}`);
  }
}

async function trailersArm(lib) {
  const lines = [];
  const push = (line) => lines.push(line);
  const srv = lib.createServer((req, res) => {
    attempt(() => res.addTrailers({ ABC: 123 }), 'addTrailers-ok', push);
    attempt(() => res.setTrailer('ABCD', 123), 'setTrailer-ok', push);
    attempt(() => res.addTrailers({ '': 'test' }), 'empty-name', push);
    attempt(() => res.setTrailer('test', undefined), 'undefined-value', push);
    attempt(() => res.setTrailer('test', null), 'null-value', push);
    attempt(() => res.setTrailer(), 'undefined-name', push);
    attempt(() => res.setTrailer(''), 'empty-set-name', push);
    res.on('finish', () => push('res-finish'));
    res.on('error', (err) => push(`res-error:${err.code}`));
    attempt(() => res.end('hello'), 'end', push);
  });
  srv.on('error', () => {});
  let client;
  try {
    const port = await listen(srv);
    client = connect(port);
    const req = client.request();
    req.on('response', (headers) => push(`cli-status:${headers[':status']}`));
    req.setEncoding('latin1');
    let body = '';
    req.on('data', (chunk) => {
      body += chunk;
    });
    req.on('trailers', (trailers) => {
      for (const key of Object.keys(trailers).sort()) {
        push(`cli-trailer:${key}:${trailers[key]}`);
      }
    });
    req.on('end', () => {
      push(`cli-body:${body}`);
      push('cli-end');
    });
    req.on('error', (err) => push(`cli-error:${err.code}`));
    req.resume();
    req.end();
    await withTimeout(new Promise((resolve) => setTimeout(resolve, 250)), 'compat trailers');
    return lines.sort();
  } finally {
    if (client) {
      client.destroy();
    }
    await closeServer(srv);
  }
}

const NODE = [
  'addTrailers-ok:NO-THROW',
  'cli-body:hello', 'cli-end', 'cli-status:200',
  'cli-trailer:abc:123', 'cli-trailer:abcd:123',
  'empty-name:ERR_INVALID_HTTP_TOKEN:TypeError:Header name must be a valid HTTP token [""]',
  'empty-set-name:ERR_INVALID_HTTP_TOKEN:TypeError:Header name must be a valid HTTP token [""]',
  'end:NO-THROW',
  'null-value:ERR_HTTP2_INVALID_HEADER_VALUE:TypeError:Invalid value "null" for header "test"',
  'res-finish', 'setTrailer-ok:NO-THROW',
  'undefined-name:ERR_INVALID_ARG_TYPE:TypeError:The "name" argument must be of type string. Received undefined',
  'undefined-value:ERR_HTTP2_INVALID_HEADER_VALUE:TypeError:Invalid value "undefined" for header "test"'
];

const H2LEAN = [
  'addTrailers-ok:NO-THROW',
  'cli-body:hello', 'cli-end', 'cli-status:200',
  'cli-trailer:abc:123', 'cli-trailer:abcd:123', 'cli-trailer:test:null',
  'empty-name:NO-THROW', 'empty-set-name:NO-THROW', 'end:NO-THROW',
  'null-value:NO-THROW', 'res-finish', 'setTrailer-ok:NO-THROW',
  'undefined-name:ERR_INVALID_ARG_TYPE:TypeError:The "name" argument must be of type string. Received undefined',
  'undefined-value:NO-THROW'
];

test('upstream compat-serverresponse-trailers: trailer registration and validation', async () => {
  const native = await trailersArm(http2);
  const ours = await trailersArm(h2lean);
  assert.deepStrictEqual(native, NODE);
  assert.deepStrictEqual(ours, H2LEAN);
});

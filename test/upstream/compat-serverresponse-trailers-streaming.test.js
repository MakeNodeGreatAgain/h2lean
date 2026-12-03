// Port of node's `test/parallel/test-http2-compat-serverresponse-trailers-streaming.js` at
// nodejs/node SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a (CONTRIBUTING.md §1: the
// upstream file is a scenario source, node's measured value is the expectation).
//
// Upstream scenario: regression test for the auto-empty-trailers optimisation. In one
// request the handler writes the headers and part of the body, then registers trailers via
// setTrailer() and addTrailers() before ending; in the other it never registers trailers.
// The client must receive x-checksum and x-count on the first response and no 'trailers'
// event on the second, with bodies 'helloworld' and 'notrailers'.
//
// Adaptations: `common.hasCrypto`/`skip` are dropped, `common.mustCall` becomes recorded
// transcript lines, and `common.mustNotCall()` is enforced by the absence of any
// `cli-plain:trailer:` line in the pinned transcript. Both requests are awaited with
// Promise.all before the snapshot; the round trip uses listen() port 0, a bounded watchdog
// and teardown in finally, with error sinks on both sides.
//
// Node values pinned off the running v26.12.1 binary (scratch probe with the same handler
// and client script on both stacks): status 200 on both responses, body 'helloworld' with
// trailers x-checksum=abc and x-count=2 on /trailers, body 'notrailers' and no trailers on
// /plain; the client sees 'end' on each and the server handles both paths.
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

function trailerRequest(client, path, prefix, push) {
  return new Promise((resolve) => {
    const req = client.request({ ':path': path });
    req.on('response', (headers) => push(`${prefix}:status:${headers[':status']}`));
    req.setEncoding('latin1');
    let body = '';
    req.on('data', (chunk) => {
      body += chunk;
    });
    req.on('trailers', (trailers) => {
      for (const key of Object.keys(trailers).sort()) {
        push(`${prefix}:trailer:${key}:${trailers[key]}`);
      }
    });
    req.on('end', () => {
      push(`${prefix}:body:${body}`);
      push(`${prefix}:end`);
      resolve();
    });
    req.on('error', (err) => push(`${prefix}:error:${err.code}`));
    req.end();
  });
}

async function trailersStreamingArm(lib) {
  const lines = [];
  const push = (line) => lines.push(line);
  const srv = lib.createServer((req, res) => {
    res.on('error', (err) => push(`res-error:${err.code}`));
    if (req.url === '/trailers') {
      push('handler:trailers');
      res.writeHead(200);
      res.write('hello');
      attempt(() => res.setTrailer('x-checksum', 'abc'), 'setTrailer', push);
      attempt(() => res.addTrailers({ 'x-count': 2 }), 'addTrailers', push);
      res.end('world');
    } else {
      push('handler:plain');
      res.writeHead(200);
      res.write('no');
      res.end('trailers');
    }
  });
  srv.on('error', () => {});
  let client;
  try {
    const port = await listen(srv);
    client = connect(port);
    await withTimeout(Promise.all([
      trailerRequest(client, '/trailers', 'cli-trailers', push),
      trailerRequest(client, '/plain', 'cli-plain', push)
    ]), 'compat trailers streaming');
    await withTimeout(new Promise((resolve) => setTimeout(resolve, 100)), 'compat trailers streaming settle');
    return lines.sort();
  } finally {
    if (client) {
      client.destroy();
    }
    await closeServer(srv);
  }
}

const NODE = [
  'addTrailers:NO-THROW',
  'cli-plain:body:notrailers', 'cli-plain:end', 'cli-plain:status:200',
  'cli-trailers:body:helloworld', 'cli-trailers:end', 'cli-trailers:status:200',
  'cli-trailers:trailer:x-checksum:abc', 'cli-trailers:trailer:x-count:2',
  'handler:plain', 'handler:trailers', 'setTrailer:NO-THROW'
];

test('upstream compat-serverresponse-trailers-streaming: trailers after headers are flushed', async () => {
  const native = await trailersStreamingArm(http2);
  const ours = await trailersStreamingArm(h2lean);
  assert.deepStrictEqual(native, NODE);
  assert.deepStrictEqual(ours, native);
});

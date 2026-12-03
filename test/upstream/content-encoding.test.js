// Port of node's `test/parallel/test-http2-content-encoding.js` at nodejs/node
// SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a (CONTRIBUTING.md §1: the upstream file is a
// scenario source, node's measured value is the expectation).
//
// Upstream scenario: Content-Encoding is a list (RFC 9110 section 8.4). For each
// strictSingleValueFields option (default, true, false) and each value ('gzip', 'gzip, br',
// ['gzip', 'br'], ['br', 'gzip'], ['gzip', 'gzip']), the server 'stream' handler and the client
// 'response' handler check the decoded field and the raw field pairs, then the server responds
// with the same value and ends the stream.
//
// Adaptations: the two check() assertions become recorded transcript lines; `common.mustCall`
// becomes those lines too; `once(server, 'listening')` is replaced by the harness listen(), and
// the end wait is bounded by a watchdog; an array value that node refuses at request() time is
// caught and recorded as err.code instead of aborting the arm. Port 0, client.destroy() and
// await closeServer(srv) in finally, with error sinks on the server, client and stream. Raw pairs
// are normalised with JSON.stringify; an absent rawHeaders argument is recorded as NO-RAW.
//
// Node values pinned off the running v26.12.1 binary (scratch probe with the same handler and
// client script on both stacks): the 24-line NODE constant below. With the default and with
// strictSingleValueFields: true, array values throw ERR_HTTP2_HEADER_SINGLE_VALUE at request(),
// before any stream is opened; with strictSingleValueFields: false they travel as two raw pairs
// and the decoded field is the first one ('gzip' or 'br'). Single string values keep one raw
// pair in all three option cases. Node passes rawHeaders as the fourth 'stream' argument and the
// third 'response' argument.
//
// KNOWN DIVERGENCE (measured on the same two arms): h2lean does not build the rawHeaders array,
// so the server's fourth 'stream' argument is null and the client's third 'response' argument is
// undefined in every case, where node passes ['content-encoding', <value>, ...]. Decoded values,
// field order and the strict-single-value throw match. The NODE constant pins node's behaviour;
// H2LEAN records what h2lean actually does.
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

function rawPairs(rawHeaders) {
  if (!Array.isArray(rawHeaders)) {
    return `NO-RAW:${rawHeaders}`;
  }
  const raw = [];
  for (let i = 0; i < rawHeaders.length; i += 2) {
    if (rawHeaders[i] === 'content-encoding') {
      raw.push(rawHeaders[i], rawHeaders[i + 1]);
    }
  }
  return JSON.stringify(raw);
}

async function one(lib, options, value, tag) {
  const lines = [];
  const push = (line) => lines.push(`${tag}:${line}`);
  let srv;
  let client;
  try {
    srv = lib.createServer(options);
    srv.on('error', () => {});
    let streamDone;
    const streamP = new Promise((r) => {
      streamDone = r;
    });
    srv.on('stream', (stream, headers, flags, rawHeaders) => {
      push(`srv:${JSON.stringify(headers['content-encoding'])}:${rawPairs(rawHeaders)}`);
      stream.on('error', () => {});
      try {
        stream.respond({ 'content-encoding': value });
        stream.end();
      } catch (err) {
        push(`srv-throw:${err.code || err.name}`);
      }
      streamDone();
    });
    const port = await listen(srv);
    client = lib.connect(`http://127.0.0.1:${port}`, options);
    client.on('error', () => {});
    let req;
    try {
      req = client.request({ 'content-encoding': value });
    } catch (err) {
      push(`req-throw:${err.code || err.name}`);
      await withTimeout(new Promise((r) => setTimeout(r, 30)), 'encoding-throw-settle');
      return lines.sort();
    }
    req.on('error', (err) => push(`req-error:${err.code || err.name}`));
    req.on('response', (headers, flags, rawHeaders) => {
      push(`cli:${JSON.stringify(headers['content-encoding'])}:${rawPairs(rawHeaders)}`);
    });
    req.resume();
    const done = new Promise((r) => req.once('end', r));
    await withTimeout(Promise.all([done, streamP]), 'encoding-one');
    await withTimeout(new Promise((r) => setTimeout(r, 30)), 'encoding-settle');
    return lines.sort();
  } finally {
    if (client) {
      client.destroy();
    }
    if (srv) {
      await closeServer(srv);
    }
  }
}

async function arm(lib) {
  const lines = [];
  for (const options of [{}, { strictSingleValueFields: true },
    { strictSingleValueFields: false }]) {
    const otag = JSON.stringify(options);
    for (const value of ['gzip', 'gzip, br', ['gzip', 'br'],
      ['br', 'gzip'], ['gzip', 'gzip']]) {
      lines.push(...await one(lib, options, value, `${otag}/${JSON.stringify(value)}`));
    }
  }
  return lines;
}

const NODE = [
  '{}/"gzip":cli:"gzip":["content-encoding","gzip"]',
  '{}/"gzip":srv:"gzip":["content-encoding","gzip"]',
  '{}/"gzip, br":cli:"gzip, br":["content-encoding","gzip, br"]',
  '{}/"gzip, br":srv:"gzip, br":["content-encoding","gzip, br"]',
  '{}/["gzip","br"]:req-throw:ERR_HTTP2_HEADER_SINGLE_VALUE',
  '{}/["br","gzip"]:req-throw:ERR_HTTP2_HEADER_SINGLE_VALUE',
  '{}/["gzip","gzip"]:req-throw:ERR_HTTP2_HEADER_SINGLE_VALUE',
  '{"strictSingleValueFields":true}/"gzip":cli:"gzip":["content-encoding","gzip"]',
  '{"strictSingleValueFields":true}/"gzip":srv:"gzip":["content-encoding","gzip"]',
  '{"strictSingleValueFields":true}/"gzip, br":cli:"gzip, br":["content-encoding","gzip, br"]',
  '{"strictSingleValueFields":true}/"gzip, br":srv:"gzip, br":["content-encoding","gzip, br"]',
  '{"strictSingleValueFields":true}/["gzip","br"]:req-throw:ERR_HTTP2_HEADER_SINGLE_VALUE',
  '{"strictSingleValueFields":true}/["br","gzip"]:req-throw:ERR_HTTP2_HEADER_SINGLE_VALUE',
  '{"strictSingleValueFields":true}/["gzip","gzip"]:req-throw:ERR_HTTP2_HEADER_SINGLE_VALUE',
  '{"strictSingleValueFields":false}/"gzip":cli:"gzip":["content-encoding","gzip"]',
  '{"strictSingleValueFields":false}/"gzip":srv:"gzip":["content-encoding","gzip"]',
  '{"strictSingleValueFields":false}/"gzip, br":cli:"gzip, br":["content-encoding","gzip, br"]',
  '{"strictSingleValueFields":false}/"gzip, br":srv:"gzip, br":["content-encoding","gzip, br"]',
  '{"strictSingleValueFields":false}/["gzip","br"]:cli:"gzip":["content-encoding","gzip","content-encoding","br"]',
  '{"strictSingleValueFields":false}/["gzip","br"]:srv:"gzip":["content-encoding","gzip","content-encoding","br"]',
  '{"strictSingleValueFields":false}/["br","gzip"]:cli:"br":["content-encoding","br","content-encoding","gzip"]',
  '{"strictSingleValueFields":false}/["br","gzip"]:srv:"br":["content-encoding","br","content-encoding","gzip"]',
  '{"strictSingleValueFields":false}/["gzip","gzip"]:cli:"gzip":["content-encoding","gzip","content-encoding","gzip"]',
  '{"strictSingleValueFields":false}/["gzip","gzip"]:srv:"gzip":["content-encoding","gzip","content-encoding","gzip"]'
];

// H2LEAN is the measured h2lean transcript for the same script. It differs from
// NODE only in the KNOWN DIVERGENCE cases described in the header.
const H2LEAN = [
  '{}/"gzip":cli:"gzip":NO-RAW:undefined',
  '{}/"gzip":srv:"gzip":NO-RAW:null',
  '{}/"gzip, br":cli:"gzip, br":NO-RAW:undefined',
  '{}/"gzip, br":srv:"gzip, br":NO-RAW:null',
  '{}/["gzip","br"]:req-throw:ERR_HTTP2_HEADER_SINGLE_VALUE',
  '{}/["br","gzip"]:req-throw:ERR_HTTP2_HEADER_SINGLE_VALUE',
  '{}/["gzip","gzip"]:req-throw:ERR_HTTP2_HEADER_SINGLE_VALUE',
  '{"strictSingleValueFields":true}/"gzip":cli:"gzip":NO-RAW:undefined',
  '{"strictSingleValueFields":true}/"gzip":srv:"gzip":NO-RAW:null',
  '{"strictSingleValueFields":true}/"gzip, br":cli:"gzip, br":NO-RAW:undefined',
  '{"strictSingleValueFields":true}/"gzip, br":srv:"gzip, br":NO-RAW:null',
  '{"strictSingleValueFields":true}/["gzip","br"]:req-throw:ERR_HTTP2_HEADER_SINGLE_VALUE',
  '{"strictSingleValueFields":true}/["br","gzip"]:req-throw:ERR_HTTP2_HEADER_SINGLE_VALUE',
  '{"strictSingleValueFields":true}/["gzip","gzip"]:req-throw:ERR_HTTP2_HEADER_SINGLE_VALUE',
  '{"strictSingleValueFields":false}/"gzip":cli:"gzip":NO-RAW:undefined',
  '{"strictSingleValueFields":false}/"gzip":srv:"gzip":NO-RAW:null',
  '{"strictSingleValueFields":false}/"gzip, br":cli:"gzip, br":NO-RAW:undefined',
  '{"strictSingleValueFields":false}/"gzip, br":srv:"gzip, br":NO-RAW:null',
  '{"strictSingleValueFields":false}/["gzip","br"]:cli:"gzip":NO-RAW:undefined',
  '{"strictSingleValueFields":false}/["gzip","br"]:srv:"gzip":NO-RAW:null',
  '{"strictSingleValueFields":false}/["br","gzip"]:cli:"br":NO-RAW:undefined',
  '{"strictSingleValueFields":false}/["br","gzip"]:srv:"br":NO-RAW:null',
  '{"strictSingleValueFields":false}/["gzip","gzip"]:cli:"gzip":NO-RAW:undefined',
  '{"strictSingleValueFields":false}/["gzip","gzip"]:srv:"gzip":NO-RAW:null'
];

test('upstream content-encoding: list-valued Content-Encoding and raw field pairs', async () => {
  const native = await arm(http2);
  const ours = await arm(h2lean);
  assert.deepStrictEqual(native, NODE);
  assert.deepStrictEqual(ours, H2LEAN);
});

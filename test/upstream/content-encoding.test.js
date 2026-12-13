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
// Measured on 22.23.5, 24.22.3 and 26.12.1 in the same session: node 22 has no
// strictSingleValueFields option (absent from its internal/http2/core.js) and refuses array
// values with ERR_HTTP2_HEADER_SINGLE_VALUE even at strictSingleValueFields:false; from 24 the
// option exists and false sends the array as repeated fields. Three runs per binary produced
// identical transcripts, so the older node verdict is pinned rather than skipped.
//
// Re-measured on the installed 22.24.0, 24.24.0, 26.13.1, 26.14.0 and 26.15.0: three
// runs per binary again produced identical transcripts. The 22, 24 and 26.13.1 verdicts
// are unchanged, but 26.14.0 joins array values in every option case, including
// strictSingleValueFields:true, and the decoded field is the comma-space join
// ('gzip, br'), not the first element. The change is in node's own source:
// internal/http2/util's kSingleValueFields lists HTTP2_HEADER_CONTENT_ENCODING in
// 26.13.1 but not in 26.14.0. The node arm follows the measured 26.13->26.14 boundary.
//
// A hand-built frame sender (out/probe-ce-join.js, three rounds per binary, both
// directions and all three option cases) measured the inbound join directly: two
// lines 'gzip' and 'br' decode to 'gzip, br' on request and response alike on
// 26.14.0 and 26.15.0; the older binaries keep 'gzip'. Three lines join in order,
// an empty-valued copy keeps its separator, the control field 'age' still delivers
// the first copy, and strictSingleValueFields changes none of those verdicts.
//
// h2lean follows the v26.14 outbound verdict on every major: an array value is written
// as two field lines and no synchronous refusal happens in any option case. The inbound
// decode joins those lines the same way, so the h2lean transcript is version-independent
// and agrees with 26.14.0 and 26.15.0 on both the wire and the decoded field.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');
const { NODE_MAJOR } = require('../node-version');

// v26.14.0 is the first measured binary that joins array-valued content-encoding in every
// option case; v22.24.0, v24.24.0, v26.12.1 and v26.13.1 refuse it in the default and
// strict:true cases. Three runs per binary. Only node-side pins are gated; h2lean's verdict
// does not depend on the runtime version: it always writes and joins the two field lines.
const NODE_MINOR = Number(process.versions.node.split('.')[1]);
const NODE_JOINS_ARRAY_CONTENT_ENCODING = NODE_MAJOR > 26 ||
  (NODE_MAJOR === 26 && NODE_MINOR >= 14);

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

// node 22.23.5: no strictSingleValueFields option, so false still refuses array values.
const NODE_BEFORE_24 = [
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
  '{"strictSingleValueFields":false}/["gzip","br"]:req-throw:ERR_HTTP2_HEADER_SINGLE_VALUE',
  '{"strictSingleValueFields":false}/["br","gzip"]:req-throw:ERR_HTTP2_HEADER_SINGLE_VALUE',
  '{"strictSingleValueFields":false}/["gzip","gzip"]:req-throw:ERR_HTTP2_HEADER_SINGLE_VALUE'
];
// node 26.15.0: array values travel as repeated fields in all three option cases and decode
// to the joined field value; read off the running binary, three identical runs.
const NODE_JOINS_ALL = [
  '{}/"gzip":cli:"gzip":["content-encoding","gzip"]',
  '{}/"gzip":srv:"gzip":["content-encoding","gzip"]',
  '{}/"gzip, br":cli:"gzip, br":["content-encoding","gzip, br"]',
  '{}/"gzip, br":srv:"gzip, br":["content-encoding","gzip, br"]',
  '{}/["gzip","br"]:cli:"gzip, br":["content-encoding","gzip","content-encoding","br"]',
  '{}/["gzip","br"]:srv:"gzip, br":["content-encoding","gzip","content-encoding","br"]',
  '{}/["br","gzip"]:cli:"br, gzip":["content-encoding","br","content-encoding","gzip"]',
  '{}/["br","gzip"]:srv:"br, gzip":["content-encoding","br","content-encoding","gzip"]',
  '{}/["gzip","gzip"]:cli:"gzip, gzip":["content-encoding","gzip","content-encoding","gzip"]',
  '{}/["gzip","gzip"]:srv:"gzip, gzip":["content-encoding","gzip","content-encoding","gzip"]',
  '{"strictSingleValueFields":true}/"gzip":cli:"gzip":["content-encoding","gzip"]',
  '{"strictSingleValueFields":true}/"gzip":srv:"gzip":["content-encoding","gzip"]',
  '{"strictSingleValueFields":true}/"gzip, br":cli:"gzip, br":["content-encoding","gzip, br"]',
  '{"strictSingleValueFields":true}/"gzip, br":srv:"gzip, br":["content-encoding","gzip, br"]',
  '{"strictSingleValueFields":true}/["gzip","br"]:cli:"gzip, br":["content-encoding","gzip","content-encoding","br"]',
  '{"strictSingleValueFields":true}/["gzip","br"]:srv:"gzip, br":["content-encoding","gzip","content-encoding","br"]',
  '{"strictSingleValueFields":true}/["br","gzip"]:cli:"br, gzip":["content-encoding","br","content-encoding","gzip"]',
  '{"strictSingleValueFields":true}/["br","gzip"]:srv:"br, gzip":["content-encoding","br","content-encoding","gzip"]',
  '{"strictSingleValueFields":true}/["gzip","gzip"]:cli:"gzip, gzip":["content-encoding","gzip","content-encoding","gzip"]',
  '{"strictSingleValueFields":true}/["gzip","gzip"]:srv:"gzip, gzip":["content-encoding","gzip","content-encoding","gzip"]',
  '{"strictSingleValueFields":false}/"gzip":cli:"gzip":["content-encoding","gzip"]',
  '{"strictSingleValueFields":false}/"gzip":srv:"gzip":["content-encoding","gzip"]',
  '{"strictSingleValueFields":false}/"gzip, br":cli:"gzip, br":["content-encoding","gzip, br"]',
  '{"strictSingleValueFields":false}/"gzip, br":srv:"gzip, br":["content-encoding","gzip, br"]',
  '{"strictSingleValueFields":false}/["gzip","br"]:cli:"gzip, br":["content-encoding","gzip","content-encoding","br"]',
  '{"strictSingleValueFields":false}/["gzip","br"]:srv:"gzip, br":["content-encoding","gzip","content-encoding","br"]',
  '{"strictSingleValueFields":false}/["br","gzip"]:cli:"br, gzip":["content-encoding","br","content-encoding","gzip"]',
  '{"strictSingleValueFields":false}/["br","gzip"]:srv:"br, gzip":["content-encoding","br","content-encoding","gzip"]',
  '{"strictSingleValueFields":false}/["gzip","gzip"]:cli:"gzip, gzip":["content-encoding","gzip","content-encoding","gzip"]',
  '{"strictSingleValueFields":false}/["gzip","gzip"]:srv:"gzip, gzip":["content-encoding","gzip","content-encoding","gzip"]'
];
// h2lean on every runtime: the array becomes two field lines in all three option
// cases, and both directions decode their joined value in wire order, as on node
// v26.14.0 and later. Version-independent: the runtime does not gate this pin.
const H2LEAN = [
  '{}/"gzip":cli:"gzip":["content-encoding","gzip"]',
  '{}/"gzip":srv:"gzip":["content-encoding","gzip"]',
  '{}/"gzip, br":cli:"gzip, br":["content-encoding","gzip, br"]',
  '{}/"gzip, br":srv:"gzip, br":["content-encoding","gzip, br"]',
  '{}/["gzip","br"]:cli:"gzip, br":["content-encoding","gzip","content-encoding","br"]',
  '{}/["gzip","br"]:srv:"gzip, br":["content-encoding","gzip","content-encoding","br"]',
  '{}/["br","gzip"]:cli:"br, gzip":["content-encoding","br","content-encoding","gzip"]',
  '{}/["br","gzip"]:srv:"br, gzip":["content-encoding","br","content-encoding","gzip"]',
  '{}/["gzip","gzip"]:cli:"gzip, gzip":["content-encoding","gzip","content-encoding","gzip"]',
  '{}/["gzip","gzip"]:srv:"gzip, gzip":["content-encoding","gzip","content-encoding","gzip"]',
  '{"strictSingleValueFields":true}/"gzip":cli:"gzip":["content-encoding","gzip"]',
  '{"strictSingleValueFields":true}/"gzip":srv:"gzip":["content-encoding","gzip"]',
  '{"strictSingleValueFields":true}/"gzip, br":cli:"gzip, br":["content-encoding","gzip, br"]',
  '{"strictSingleValueFields":true}/"gzip, br":srv:"gzip, br":["content-encoding","gzip, br"]',
  '{"strictSingleValueFields":true}/["gzip","br"]:cli:"gzip, br":["content-encoding","gzip","content-encoding","br"]',
  '{"strictSingleValueFields":true}/["gzip","br"]:srv:"gzip, br":["content-encoding","gzip","content-encoding","br"]',
  '{"strictSingleValueFields":true}/["br","gzip"]:cli:"br, gzip":["content-encoding","br","content-encoding","gzip"]',
  '{"strictSingleValueFields":true}/["br","gzip"]:srv:"br, gzip":["content-encoding","br","content-encoding","gzip"]',
  '{"strictSingleValueFields":true}/["gzip","gzip"]:cli:"gzip, gzip":["content-encoding","gzip","content-encoding","gzip"]',
  '{"strictSingleValueFields":true}/["gzip","gzip"]:srv:"gzip, gzip":["content-encoding","gzip","content-encoding","gzip"]',
  '{"strictSingleValueFields":false}/"gzip":cli:"gzip":["content-encoding","gzip"]',
  '{"strictSingleValueFields":false}/"gzip":srv:"gzip":["content-encoding","gzip"]',
  '{"strictSingleValueFields":false}/"gzip, br":cli:"gzip, br":["content-encoding","gzip, br"]',
  '{"strictSingleValueFields":false}/"gzip, br":srv:"gzip, br":["content-encoding","gzip, br"]',
  '{"strictSingleValueFields":false}/["gzip","br"]:cli:"gzip, br":["content-encoding","gzip","content-encoding","br"]',
  '{"strictSingleValueFields":false}/["gzip","br"]:srv:"gzip, br":["content-encoding","gzip","content-encoding","br"]',
  '{"strictSingleValueFields":false}/["br","gzip"]:cli:"br, gzip":["content-encoding","br","content-encoding","gzip"]',
  '{"strictSingleValueFields":false}/["br","gzip"]:srv:"br, gzip":["content-encoding","br","content-encoding","gzip"]',
  '{"strictSingleValueFields":false}/["gzip","gzip"]:cli:"gzip, gzip":["content-encoding","gzip","content-encoding","gzip"]',
  '{"strictSingleValueFields":false}/["gzip","gzip"]:srv:"gzip, gzip":["content-encoding","gzip","content-encoding","gzip"]'
];
const NODE_EXPECTED = NODE_MAJOR < 24 ? NODE_BEFORE_24 :
  NODE_JOINS_ARRAY_CONTENT_ENCODING ? NODE_JOINS_ALL : NODE;

test('upstream content-encoding: list-valued Content-Encoding and raw field pairs', async () => {
  const native = await arm(http2);
  const ours = await arm(h2lean);
  assert.deepStrictEqual(native, NODE_EXPECTED,
    'read off the running binary; node 22 and 24 refuse arrays everywhere and node 26.14 joins them everywhere');
  assert.deepStrictEqual(ours, H2LEAN,
    'h2lean writes and joins two field lines on every major');
  if (NODE_EXPECTED !== NODE_JOINS_ALL) {
    assert.notDeepStrictEqual(ours, native,
      'the older node binaries refuse the array where h2lean writes two field lines');
  }
});

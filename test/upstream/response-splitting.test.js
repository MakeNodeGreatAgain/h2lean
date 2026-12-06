// Port of node's `test/parallel/test-http2-response-splitting.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: three responses carry values that a translator could read as HTTP/1.1
// line breaks -- a percent-encoded path whose 'lang' query parameter decodes to CRLF-ish
// octets, a value with a newline-like character followed by Set-Cookie and script markup,
// and a shorter variant. nghttp2's header validation is what upstream credits with making
// response splitting impossible, so the client must never observe those fields.
//
// Adaptations: common.mustCall/assert become recorded facts; the offending characters are
// written as escapes so the file contains no invisible or ambiguous glyphs. Four stack
// combinations are run, so the field can be attributed to the decoding side. Only the
// field names, the :status and three derived booleans are recorded, never the raw value and
// never the generated `date` header. Each request is bounded by one deadline, every client
// is destroyed and every server closed in a finally block.
//
// Node values pinned (read off the running v26.12.1 binary with scratch probes
// out/probe-port-response-splitting.js, out/probe-port-response-splitting-cross.js and
// out/probe-port-split-chars.js, 3/3 rounds): with a node client the only response field is
// :status (302, 200, 200) for all three values, whatever the server; with an h2lean client
// the first response also carries 'location' (CR, LF and soft-hyphen present, no Set-Cookie)
// and the next two carry 'foo' (LF and Set-Cookie present, no CR), whatever the server.
// The stripping therefore happens in nghttp2's receive path, not in the server.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

const SPLIT_PATH = '/welcome?lang=bar%c4%8d%c4%8aContent\u00adLength:%200%c4%8d%c4%8a%c' +
  '4%8d%c4%8aHTTP/1.1%20200%20OK%c4%8d%c4%8aContent\u00adLength:%202' +
  '0%c4%8d%c4%8aLast\u00adModified:%20Mon,%2027%20Oct%202003%2014:50:18' +
  '%20GMT%c4%8d%c4%8aContent\u00adType:%20text/html%c4%8d%c4%8a%c4%8' +
  'd%c4%8a%3chtml%3eGotcha!%3c/html%3e';
const SPLIT_VALUE = 'foo\u0d0aSet-Cookie: foo=bar\u0d0a\u0d0a<script>alert("Hi!")</script>';
const SHORT_VALUE = 'foo\u280aSet-Cookie: foo=bar';

async function arm(serverLib, clientLib) {
  const facts = { responses: [], errors: [] };
  let recording = true;
  const push = (array, line) => {
    if (recording) {
      array.push(line);
    }
  };
  const srv = serverLib.createServer();
  let served = 0;
  srv.on('error', (err) => {
    if (recording) {
      push(facts.errors, `srv:${err.code || err.message}`);
    }
  });
  srv.on('stream', (stream, headers) => {
    stream.on('error', (err) => {
      if (recording) {
        push(facts.errors, `stream:${err.code || err.message}`);
      }
    });
    const output = { __proto__: null };
    const url = new URL(`http://${headers[':authority']}${headers[':path']}`);
    const entry = served++;
    if (entry === 0) {
      output[':status'] = 302;
      output.Location = `/foo?lang=${url.searchParams.get('lang')}`;
    } else {
      output[':status'] = 200;
      output.foo = entry === 1 ? SPLIT_VALUE : SHORT_VALUE;
    }
    stream.respond(output);
    stream.end();
  });
  const port = await listen(srv);
  let client = null;
  let timer;
  let snapshot;
  try {
    client = clientLib.connect(`http://127.0.0.1:${port}`);
    client.on('error', (err) => {
      if (recording) {
        push(facts.errors, `client:${err.code || err.message}`);
      }
    });
    await new Promise((resolve) => {
      timer = setTimeout(resolve, 1200);
      let done = 0;
      const paths = [SPLIT_PATH, '/', '/'];
      for (const path of paths) {
        const req = client.request({ ':path': path });
        const entry = { status: null, keys: null, hasCR: false, hasLF: false, hasSetCookie: false };
        facts.responses.push(entry);
        req.on('response', (headers) => {
          entry.status = headers[':status'];
          const copy = { ...headers };
          delete copy.date;
          entry.keys = Object.keys(copy).sort();
          const value = headers.location === undefined ? headers.foo : headers.location;
          entry.hasCR = typeof value === 'string' && value.includes('\r');
          entry.hasLF = typeof value === 'string' && value.includes('\n');
          entry.hasSetCookie = typeof value === 'string' && value.includes('Set-Cookie');
        });
        req.on('error', (err) => {
          if (recording) {
            push(facts.errors, `req:${err.code || err.message}`);
          }
        });
        req.on('close', () => {
          if (++done === paths.length) {
            clearTimeout(timer);
            resolve();
          }
        });
        req.resume();
        req.end();
      }
    });
    snapshot = {
      responses: facts.responses.map((entry) => ({ ...entry })),
      errors: [...facts.errors]
    };
  } finally {
    recording = false;
    clearTimeout(timer);
    if (client) {
      client.destroy();
    }
    await closeServer(srv);
  }
  return snapshot;
}

const NODE_RESPONSES = [302, 200, 200].map((status) => ({
  status, keys: [':status'], hasCR: false, hasLF: false, hasSetCookie: false
}));
const PAIRS = [
  ['node server / node client', http2, http2],
  ['h2lean server / node client', h2lean, http2],
  ['node server / h2lean client', http2, h2lean],
  ['h2lean server / h2lean client', h2lean, h2lean]
];

test('upstream response-splitting: nghttp2 drops the fields on receive', async () => {
  for (const [label, serverLib, clientLib] of PAIRS) {
    const measured = await arm(serverLib, clientLib);
    assert.deepStrictEqual(measured.errors, [], `${label}: errors`);
    assert.deepStrictEqual(measured.responses, NODE_RESPONSES,
      `${label}: response fields`);
    assert.deepStrictEqual(measured.responses[0].keys, [':status'],
      'read off the running v26.12.1 binary');
  }
});

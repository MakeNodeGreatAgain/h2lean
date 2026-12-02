// res.writeEarlyHints(hints) on the compat layer: what node accepts, what it refuses,
// and what reaches the wire. node's shape (internal/http2/compat.js:944, v26.12.1):
// validateObject on the argument, a dedicated Link validation that runs before any
// other key is touched (internal/validators.js:528), the remaining keys trimmed and
// lowercased through assertValidHeader + checkIsHttpToken, then writeInformation(103).
// Every expectation below was measured against a live node server first; the test runs
// the same call against both stacks and requires the same answer from each.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const h2lean = require('../index');
const nodeHttp2 = require('node:http2');
const { listen, connect, request } = require('./diff-harness');

// One request handler call, and what it did: the thrown code and message if the API
// refused the hints, otherwise the return value plus what the client saw on the wire
// (every 103 block's Link, then the final status). The final res.end() after a refused
// call is deliberate: it keeps every case answerable, so a mistake in the API shows up
// as a wrong verdict rather than as a hung client.
async function callEarlyHints(impl, hints) {
  const srv = impl.createServer();
  const seen = [];
  srv.on('request', (req, res) => {
    res.on('error', () => {});
    try {
      seen.push('sync:' + res.writeEarlyHints(hints));
    } catch (e) {
      seen.push(`throw:${e.code}|${e.message}`);
    }
    if (res.headersSent === false) {
      try {
        res.end('body');
      } catch (e) {
        seen.push('end:' + e.code);
      }
    }
  });
  srv.on('error', () => {});
  const port = await listen(srv);
  const client = connect(port);
  const wire = [];
  let outcome;
  try {
    const req = client.request({ ':method': 'GET', ':path': '/' });
    req.on('headers', (h) => wire.push(`info:${h[':status']} link=${JSON.stringify(h.link)}`));
    req.on('response', (h) => wire.push(`status:${h[':status']}`));
    req.end();
    req.resume();
    await Promise.race([
      new Promise((resolve) => setTimeout(resolve, 400)),
      new Promise((resolve) => req.on('end', resolve))
    ]);
    outcome = `server[${seen.join(' ')}] client[${wire.join(',')}]`;
  } finally {
    client.destroy();
    await new Promise((resolve) => srv.close(resolve));
  }
  return outcome;
}

// The happy paths and the refusal paths, each pinned to node's measured answer. The
// message is part of the expectation: node's ERR_INVALID_ARG_VALUE formats the value
// with util.inspect ("Received 5", "Received 'x'"), and an application that catches
// these reads the wording.
const hintCases = [
  // a plain string link, and an array joined with ', '
  ['link string', { link: '</s.css>; rel=preload' },
    'server[sync:true] client[info:103 link="</s.css>; rel=preload",status:200]'],
  ['link array', { link: ['</a.css>; rel=preload', '</b.css>; rel=preload'] },
    'server[sync:true] client[info:103 link="</a.css>; rel=preload, </b.css>; rel=preload",status:200]'],
  // an extra field alongside link: trimmed, lowercased, carried on the same block.
  // node before v24 lowercases without trimming and without a token check, so ' X-Trace '
  // reports ERR_INVALID_HTTP_TOKEN there -- the LEGACY pattern below pins v24+.
  ['link plus field', { link: '</s.css>; rel=preload', ' X-Trace ': 'v' },
    'server[sync:true] client[info:103 link="</s.css>; rel=preload",status:200]',
    'server[throw:ERR_INVALID_HTTP_TOKEN|Header name must be a valid HTTP token [" x-trace "]] client[status:200]'],
  // an empty link array means "nothing to send": no frame, no throw
  ['link empty array', { link: [] },
    'server[sync:false] client[status:200]'],
  // refusals -- the code and the message are both part of the verdict; the 200 after
  // each refusal is the harness's res.end(), which keeps the case answerable
  ['null hints', null,
    'server[throw:ERR_INVALID_ARG_TYPE|The "hints" argument must be of type object. Received null] client[status:200]'],
  ['number hints', 5,
    'server[throw:ERR_INVALID_ARG_TYPE|The "hints" argument must be of type object. Received type number (5)] client[status:200]'],
  ['no link key', {},
    'server[throw:ERR_INVALID_ARG_VALUE|The argument \'hints\' must be an array or string of format "</styles.css>; rel=preload; as=style". Received undefined] client[status:200]'],
  ['bad link string', { link: 'not a link' },
    'server[throw:ERR_INVALID_ARG_VALUE|The argument \'hints\' must be an array or string of format "</styles.css>; rel=preload; as=style". Received \'not a link\'] client[status:200]'],
  ['link number', { link: 5 },
    'server[throw:ERR_INVALID_ARG_VALUE|The argument \'hints\' must be an array or string of format "</styles.css>; rel=preload; as=style". Received 5] client[status:200]'],
  ['link array bad item', { link: ['</a.css>; rel=preload', 'x'] },
    'server[throw:ERR_INVALID_ARG_VALUE|The argument \'hints\' must be an array or string of format "</styles.css>; rel=preload; as=style". Received \'x\'] client[status:200]'],
  ['name with space', { 'x y': 'v', link: '</s.css>; rel=preload' },
    'server[throw:ERR_INVALID_HTTP_TOKEN|Header name must be a valid HTTP token ["x y"]] client[status:200]'],
  ['name not a token', { 'x(y)': 'v', link: '</s.css>; rel=preload' },
    'server[throw:ERR_INVALID_HTTP_TOKEN|Header name must be a valid HTTP token ["x(y)"]] client[status:200]',
    'server[sync:true] client[info:103 link="</s.css>; rel=preload",status:200]'],
  ['pseudo header', { ':status': 200, link: '</s.css>; rel=preload' },
    'server[throw:ERR_HTTP2_PSEUDOHEADER_NOT_ALLOWED|Cannot set HTTP/2 pseudo-headers] client[status:200]',
    'server[sync:true] client[info:103 link="</s.css>; rel=preload",status:200]'],
  ['undefined value', { 'x-a': undefined, link: '</s.css>; rel=preload' },
    'server[throw:ERR_HTTP2_INVALID_HEADER_VALUE|Invalid value "undefined" for header "x-a"] client[status:200]',
    'server[sync:true] client[info:103 link="</s.css>; rel=preload",status:200]'],
  ['null value', { 'x-a': null, link: '</s.css>; rel=preload' },
    'server[throw:ERR_HTTP2_INVALID_HEADER_VALUE|Invalid value "null" for header "x-a"] client[status:200]',
    'server[sync:true] client[info:103 link="</s.css>; rel=preload",status:200]'],
  ['connection header', { connection: 'close', link: '</s.css>; rel=preload' },
    'server[throw:ERR_HTTP2_INVALID_CONNECTION_HEADERS|HTTP/1 Connection specific headers are forbidden: "connection"] client[status:200]']
];
for (const [name, hints, want, nodeWant] of hintCases) {
  test(`writeEarlyHints ${name} -> ${want.slice(0, 60)}`, async () => {
    const got = [];
    for (const impl of [h2lean, nodeHttp2]) {
      got.push(await callEarlyHints(impl, hints));
    }
    assert.ok(got[1] === want || got[1] === nodeWant, `node itself produced ${got[1]}`);
    assert.strictEqual(got[0], want, `h2lean produced ${got[0]}, node produced ${got[1]}`);
  });
}

test('writeEarlyHints after the response started returns false without a frame', async () => {
  // node's writeInformation returns false once headersSent is set, and writeEarlyHints
  // passes that through -- a late hints call is silently a no-op, not an error.
  // Measured on a live node server: `false` and only the 200 on the wire.
  const got = [];
  for (const impl of [h2lean, nodeHttp2]) {
    const srv = impl.createServer();
    let answer = null;
    srv.on('request', (req, res) => {
      res.on('error', () => {});
      res.writeHead(200);
      res.end('ok');
      answer = res.writeEarlyHints({ link: '</late.css>; rel=preload' });
    });
    srv.on('error', () => {});
    const port = await listen(srv);
    const client = connect(port);
    try {
      const r = await request(client, { ':method': 'GET', ':path': '/' });
      got.push([answer, r.headers[':status']]);
    } finally {
      client.destroy();
      await new Promise((resolve) => srv.close(resolve));
    }
  }
  assert.deepStrictEqual(got[1], [false, 200], `node itself produced ${got[1]}`);
  assert.deepStrictEqual(got[0], got[1], `h2lean produced ${got[0]}, node produced ${got[1]}`);
});

test('writeEarlyHints normalises the field name it sends', async () => {
  // 'X-Upper' is accepted and reaches the wire lowercased, like every compat setter.
  for (const impl of [h2lean, nodeHttp2]) {
    const name = impl === h2lean ? 'h2lean' : 'node';
    const srv = impl.createServer();
    const wire = [];
    srv.on('request', (req, res) => {
      res.on('error', () => {});
      res.writeEarlyHints({ 'X-Upper': 'v', link: '</s.css>; rel=preload' });
      res.end('ok');
    });
    srv.on('error', () => {});
    const port = await listen(srv);
    const client = connect(port);
    try {
      const req = client.request({ ':method': 'GET', ':path': '/' });
      req.on('headers', (h) => wire.push(h['x-upper']));
      req.end();
      req.resume();
      await Promise.race([
        new Promise((resolve) => setTimeout(resolve, 400)),
        new Promise((resolve) => req.on('end', resolve))
      ]);
    } finally {
      client.destroy();
      await new Promise((resolve) => srv.close(resolve));
    }
    assert.deepStrictEqual(wire, ['v'], `${name}: wire saw ${wire}`);
  }
});

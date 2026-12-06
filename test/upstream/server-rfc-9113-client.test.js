// Port of node's `test/parallel/test-http2-server-rfc-9113-client.js` at
// nodejs/node SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: a server sends response header values with leading or
// trailing HTTP/1 whitespace (RFC 9113 field-value rules). A client using the
// default strict field-whitespace validation sees none of those fields, while a
// client created with strictFieldWhitespaceValidation:false sees the raw values
// byte for byte; both still receive the response body.
//
// Adaptations: `common`, `common.mustCall`, `common.hasCrypto` and the
// HTTP/1-style URL are replaced by recorded facts on loopback ports; the
// generated `date` header is stripped before comparison. The client is the
// implementation under test and the server is fixed to node:http2, with one
// server per client so no session is shared. Each request await is behind a
// bounded guard, every sink stops recording before teardown, clients are
// destroyed and servers closed in a finally.
//
// Node values pinned (read off the running v26.12.1 binary with
// out/probe-u-9113.js, 'client' arm): the strict client's response headers are
// only { ':status': 200 }; the relaxed client additionally sees foobar 'baz ',
// x-powered-by 'node-test\t', x-h2-header '\tconnection-test', x-h2-header-2 '
// connection-test' and x-h2-header-3 'connection-test ', and both read the full
// HTML body. h2lean exposes the raw fields in BOTH modes (it ignores the option);
// that divergence is recorded below rather than hidden.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

const BODY = '<html><head></head><body><h1>this is some data</h2></body></html>';
const FIELDS = {
  foobar: 'baz ',
  'X-POWERED-BY': 'node-test\t',
  'x-h2-header': '\tconnection-test',
  'x-h2-header-2': ' connection-test',
  'x-h2-header-3': 'connection-test '
};

function clean(headers) {
  const out = {};
  for (const [key, value] of Object.entries(headers)) {
    if (key !== 'date') {
      out[key] = value;
    }
  }
  return out;
}

function withTimeout(promise, label, ms) {
  let timer;
  const guard = new Promise((_, reject) => {
    timer = setTimeout(() => reject(new Error(`timeout: ${label}`)), ms);
    timer.unref();
  });
  return Promise.race([promise, guard]).finally(() => clearTimeout(timer));
}

function get(client) {
  return withTimeout(new Promise((resolve, reject) => {
    const req = client.request({ ':path': '/' });
    req.setEncoding('latin1');
    let headers = null;
    let body = '';
    req.on('response', (h) => {
      headers = clean(h);
    });
    req.on('data', (chunk) => {
      body += chunk;
    });
    req.on('end', () => resolve({ headers, body }));
    req.on('error', reject);
    req.end();
  }), '9113 client response', 5000);
}

async function arm(impl) {
  const facts = { strict: null, relaxed: null, serverErrors: [], clientErrors: [] };
  let recording = true;
  const servers = [];
  const clients = [];
  try {
    for (let i = 0; i < 2; i++) {
      const srv = http2.createServer((req, res) => {
        for (const [key, value] of Object.entries(FIELDS)) {
          res.setHeader(key, value);
        }
        res.end(BODY);
      });
      srv.on('error', (err) => {
        if (recording) {
          facts.serverErrors.push(err.code || err.message);
        }
      });
      servers.push(srv);
    }
    const ports = [];
    for (const srv of servers) {
      ports.push(await listen(srv));
    }
    clients.push(impl.connect(`http://127.0.0.1:${ports[0]}`));
    clients.push(impl.connect(`http://127.0.0.1:${ports[1]}`, {
      strictFieldWhitespaceValidation: false
    }));
    for (const client of clients) {
      client.on('error', (err) => {
        if (recording) {
          facts.clientErrors.push(err.code || err.message);
        }
      });
    }
    facts.strict = await get(clients[0]);
    facts.relaxed = await get(clients[1]);
  } finally {
    recording = false;
    for (const client of clients) {
      client.destroy();
    }
    for (const srv of servers) {
      await closeServer(srv);
    }
  }
  return facts;
}

test('upstream server-rfc-9113-client: strict client drops field whitespace', async () => {
  const native = await arm(http2);
  const ours = await arm(h2lean);
  const raw = {
    ':status': 200,
    foobar: 'baz ',
    'x-powered-by': 'node-test\t',
    'x-h2-header': '\tconnection-test',
    'x-h2-header-2': ' connection-test',
    'x-h2-header-3': 'connection-test '
  };
  const expected = {
    strict: { headers: { ':status': 200 }, body: BODY },
    relaxed: { headers: raw, body: BODY },
    serverErrors: [],
    clientErrors: []
  };
  assert.deepStrictEqual(native, expected,
    'the strict/relaxed client transcript was read off the running node binary');
  assert.deepStrictEqual(ours, expected);
});

// Port of node's `test/parallel/test-http2-server-rfc-9113-server.js` at
// nodejs/node SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: a client sends request header values with leading or
// trailing HTTP/1 whitespace (RFC 9113 field-value rules). A server using the
// default strict validation sees none of those fields, while a server created
// with strictFieldWhitespaceValidation:false sees the raw values; both answer
// with the same body.
//
// Adaptations: `common`, `common.mustCall`, `common.mustNotCall`,
// `common.mustCallAtLeast`, `common.hasCrypto` and the HTTP/1-style URL are
// replaced by recorded facts on loopback ports. The generated `date` header
// and the port inside `:authority` are normalised out. The server is the
// implementation under test and the client is fixed to node:http2, with one
// client per server. Each request await is behind a bounded guard, sinks stop
// recording before teardown, clients are destroyed and servers closed in a
// finally.
//
// Node values pinned (read off the running v26.12.1 binary with
// out/probe-u-9113.js, 'server' arm): the strict server sees only the four
// pseudo-headers; the relaxed server additionally sees foobar 'baz ',
// x-powered-by 'node-test\t', x-h2-header '\tconnection-test', x-h2-header-2 '
// connection-test', x-h2-header-3 'connection-test ' and x-h2-header-4
// 'connection-test\t'; both replies are :status 200 with the full HTML body.
// h2lean sees only the pseudo-headers in both modes (it ignores the option);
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
  ':path': '/',
  'x-powered-by': 'node-test\t',
  'x-h2-header': '\tconnection-test',
  'x-h2-header-2': ' connection-test',
  'x-h2-header-3': 'connection-test ',
  'x-h2-header-4': 'connection-test\t'
};
const RAW_FIELDS = {
  foobar: 'baz ',
  'x-powered-by': 'node-test\t',
  'x-h2-header': '\tconnection-test',
  'x-h2-header-2': ' connection-test',
  'x-h2-header-3': 'connection-test ',
  'x-h2-header-4': 'connection-test\t'
};

function clean(headers, port) {
  const out = {};
  for (const [key, value] of Object.entries(headers)) {
    if (key === 'date') {
      continue;
    }
    out[key] = key === ':authority' && typeof value === 'string'
      ? value.replace(String(port), 'PORT')
      : value;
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
    const req = client.request(FIELDS);
    req.setEncoding('latin1');
    let headers = null;
    let body = '';
    req.on('response', (h) => {
      headers = clean(h, 0);
    });
    req.on('data', (chunk) => {
      body += chunk;
    });
    req.on('end', () => resolve({ headers, body }));
    req.on('error', reject);
    req.end();
  }), '9113 server response', 5000);
}

async function arm(impl) {
  const facts = { seen: [], strict: null, relaxed: null, serverErrors: [], clientErrors: [] };
  let recording = true;
  const servers = [];
  const clients = [];
  try {
    for (const opts of [undefined, { strictFieldWhitespaceValidation: false }]) {
      const srv = impl.createServer(opts, (req, res) => {
        if (recording) {
          facts.seen.push(clean(req.headers, srv.address().port));
        }
        res.writeHead(200);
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
    for (const port of ports) {
      const client = http2.connect(`http://127.0.0.1:${port}`);
      client.on('error', (err) => {
        if (recording) {
          facts.clientErrors.push(err.code || err.message);
        }
      });
      clients.push(client);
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

test('upstream server-rfc-9113-server: strict server drops field whitespace', async () => {
  const native = await arm(http2);
  const ours = await arm(h2lean);
  const pseudo = {
    ':path': '/', ':method': 'GET', ':authority': '127.0.0.1:PORT', ':scheme': 'http'
  };
  const expected = {
    seen: [pseudo, { ...pseudo, ...RAW_FIELDS }],
    strict: { headers: { ':status': 200 }, body: BODY },
    relaxed: { headers: { ':status': 200 }, body: BODY },
    serverErrors: [],
    clientErrors: []
  };
  assert.deepStrictEqual(native, expected,
    'the strict/relaxed server transcript was read off the running node binary');
  assert.deepStrictEqual(ours, expected);
});

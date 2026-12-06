// Port of node's `test/parallel/test-http2-respond-no-data.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: a server 'stream' handler calls respond() with :status 204, 205 and
// 304 in turn and never calls end(); the client resumes each request and expects 'end',
// and the server stream expects 'close' with destroyed true. The point is that those three
// statuses close the response inside respond() itself.
//
// Adaptations: common.mustCall and the assertions become recorded facts; the three
// requests share one client session and the transcript is snapshotted when all three
// client streams close or a bounded deadline fires, before teardown. Four stack
// combinations are run so the verdict can be attributed to a side. No header other than
// :status is recorded, so the generated `date` header never enters a comparison. Every
// client is destroyed and every server closed in a finally block; no timer outlives it.
//
// Node values pinned (read off the running v26.12.1 binary with scratch probes
// out/probe-port-respond-no-data.js, out/probe-port-respond-no-data2.js and
// out/probe-port-respond-no-data-cross.js): with a node server each client stream sees
// ['response', 'end', 'close'] with an empty body and each server stream sees
// ['stream', 'close'] with destroyed true, for 204, 205 and 304. h2lean's server sends the
// same three statuses but leaves both halves open: the client sees ['response'] only and
// the server stream sees ['stream'] only. The verdict is server-side: node server plus
// h2lean client agrees with node, h2lean server plus node client agrees with h2lean.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

const STATUSES = [204, 205, 304];

async function arm(serverLib, clientLib) {
  const facts = {
    client: STATUSES.map(() => ({ events: [], body: '' })),
    server: [],
    errors: []
  };
  let recording = true;
  const push = (array, line) => {
    if (recording) {
      array.push(line);
    }
  };
  const srv = serverLib.createServer();
  srv.on('error', (err) => {
    if (recording) {
      facts.errors.push(`srv:${err.code || err.message}`);
    }
  });
  srv.on('stream', (stream) => {
    const entry = { events: [], destroyed: null };
    facts.server.push(entry);
    push(entry.events, 'stream');
    stream.on('error', (err) => {
      if (recording) {
        facts.errors.push(`stream:${err.code || err.message}`);
      }
    });
    stream.on('close', () => {
      push(entry.events, 'close');
      entry.destroyed = stream.destroyed;
    });
    stream.respond({ ':status': STATUSES[facts.server.length - 1] });
  });
  const port = await listen(srv);
  let client = null;
  let timer;
  let snapshot;
  try {
    client = clientLib.connect(`http://127.0.0.1:${port}`);
    client.on('error', (err) => {
      if (recording) {
        facts.errors.push(`client:${err.code || err.message}`);
      }
    });
    let done = 0;
    await new Promise((resolve) => {
      timer = setTimeout(resolve, 1000);
      for (let i = 0; i < STATUSES.length; i++) {
        const entry = facts.client[i];
        const req = client.request();
        req.on('response', (headers) => push(entry.events, `status:${headers[':status']}`));
        req.setEncoding('latin1');
        req.on('data', (chunk) => {
          entry.body += chunk;
        });
        req.on('end', () => push(entry.events, 'end'));
        req.on('error', (err) => {
          if (recording) {
            facts.errors.push(`req:${err.code || err.message}`);
          }
        });
        req.on('close', () => {
          push(entry.events, 'close');
          if (++done === STATUSES.length) {
            clearTimeout(timer);
            resolve();
          }
        });
        req.end();
      }
    });
    snapshot = {
      client: facts.client.map((entry) => ({ events: [...entry.events], body: entry.body })),
      server: facts.server.map((entry) => ({ events: [...entry.events], destroyed: entry.destroyed })),
      errors: [...facts.errors]
    };
  } finally {
    recording = false;
    clearTimeout(timer);
    if (client) {
      client.destroy();
    }
    for (const session of srv.sessions || []) {
      session.destroy();
    }
    await closeServer(srv);
  }
  return snapshot;
}

const NODE_CLIENT = STATUSES.map((status) => ({
  events: [`status:${status}`, 'end', 'close'], body: ''
}));
const NODE_SERVER = STATUSES.map(() => ({ events: ['stream', 'close'], destroyed: true }));
const H2LEAN_CLIENT = STATUSES.map((status) => ({
  events: [`status:${status}`], body: ''
}));
const H2LEAN_SERVER = STATUSES.map(() => ({ events: ['stream'], destroyed: null }));

test('upstream respond-no-data: a node server ends 204, 205 and 304 inside respond()', async () => {
  for (const clientLib of [http2, h2lean]) {
    const measured = await arm(http2, clientLib);
    assert.deepStrictEqual(measured.client, NODE_CLIENT,
      'read off the running v26.12.1 binary: all three statuses end with an empty body');
    assert.deepStrictEqual(measured.server, NODE_SERVER,
      'read off the running v26.12.1 binary: every server stream closes destroyed');
    assert.deepStrictEqual(measured.errors, []);
  }
});

test('upstream respond-no-data: h2lean leaves those streams open (KNOWN DIVERGENCE)', async () => {
  for (const clientLib of [http2, h2lean]) {
    const measured = await arm(h2lean, clientLib);
    assert.deepStrictEqual(measured.client, H2LEAN_CLIENT);
    assert.deepStrictEqual(measured.server, H2LEAN_SERVER);
    assert.deepStrictEqual(measured.errors, []);
  }
});

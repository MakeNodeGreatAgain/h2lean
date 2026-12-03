// Port of node's `test/parallel/test-http2-client-promisify-connect.js`
// at nodejs/node SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream's scenario: a server answers each stream with `respond()` and 'ok';
// util.promisify(http2.connect) resolves a client, which makes a request and
// reads the body to 'end' before closing both ends. The asserted facts are the
// resolved client, the body string and both close callbacks.
//
// Adaptations: mustCall becomes recorded facts and bounded promises; the one
// node-only round trip is run with each server implementation on the node side
// and again with each server implementation on the h2lean side. The upstream
// server installs its handler with server.on('stream'), not createServer(fn),
// which would select the compat layer instead.
//
// Node values pinned (read out of node's bundled internal/http2/core.js --
// connect carries util.promisify.custom and resolves the session on 'connect'
// -- and confirmed on the running v26.12.1 binary): the resolved value is a
// ClientHttp2Session -- asserted here as the public shape (an object with
// request()) rather than the class name, which is an implementation detail --
// and the request body is 'ok'.
//
// h2lean.connect carries the same util.promisify.custom symbol, so both arms
// are promisified directly and the whole upstream round trip runs on either.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const util = require('node:util');
const nodeHttp2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

const NODE_FACTS = { resolved: true, data: 'ok' };

function withTimeout(promise, ms, label) {
  let timer;
  const deadline = new Promise((_, reject) => {
    timer = setTimeout(() => reject(new Error(`timeout: ${label}`)), ms);
  });
  return Promise.race([promise, deadline]).finally(() => clearTimeout(timer));
}

async function makeServer(serverLib) {
  const srv = serverLib.createServer();
  srv.on('stream', (stream) => {
    stream.respond();
    stream.end('ok');
  });
  srv.on('error', () => {});
  return { srv, port: await listen(srv) };
}

function readBody(client, ms, label) {
  const req = client.request();
  req.setEncoding('utf8');
  let data = '';
  req.on('data', (chunk) => {
    data += chunk;
  });
  return withTimeout(new Promise((resolve, reject) => {
    req.on('end', () => resolve(data));
    req.on('error', reject);
    req.end();
  }), ms, label);
}

async function nodeArm(serverLib) {
  const { srv, port } = await makeServer(serverLib);
  let client;
  try {
    client = await withTimeout(util.promisify(nodeHttp2.connect)(`http://127.0.0.1:${port}`),
      4000, 'node promisified connect');
    client.on('error', () => {});
    const data = await readBody(client, 4000, 'node promisified request');
    return { resolved: typeof client.request === 'function', data };
  } finally {
    if (client) {
      client.close();
      client.destroy();
    }
    await closeServer(srv);
  }
}

async function h2leanArm(serverLib) {
  const { srv, port } = await makeServer(serverLib);
  let client;
  try {
    client = await withTimeout(util.promisify(h2lean.connect)(`http://127.0.0.1:${port}`),
      4000, 'h2lean promisified connect');
    client.on('error', () => {});
    const data = await readBody(client, 4000, 'h2lean promisified request');
    return { resolved: typeof client.request === 'function', data };
  } finally {
    if (client) {
      client.close();
      client.destroy();
    }
    await closeServer(srv);
  }
}

test('upstream: promisified node connect reads ok from either server', async () => {
  for (const serverLib of [nodeHttp2, h2lean]) {
    assert.deepStrictEqual(await nodeArm(serverLib), NODE_FACTS,
      `server=${serverLib === h2lean ? 'h2lean' : 'node'}; read off the running v26.12.1 binary`);
  }
});

test('upstream: promisified h2lean connect reads ok from either server', async () => {
  for (const serverLib of [nodeHttp2, h2lean]) {
    assert.deepStrictEqual(await h2leanArm(serverLib), NODE_FACTS,
      `server=${serverLib === h2lean ? 'h2lean' : 'node'}; differential: the promisified `
      + 'connect resolves the session and the request reads the same body');
  }
});

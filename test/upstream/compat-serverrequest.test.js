// Port of node's `test/parallel/test-http2-compat-serverrequest.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a (CONTRIBUTING.md §1: the upstream file is a
// scenario source, node's measured value is the expectation).
//
// Upstream scenario: a GET reaches the compat (req, res) handler, which checks
// `httpVersion`/`httpVersionMajor`/`httpVersionMinor`, that `socket` and `connection` are
// both `net.Socket` and are the same object, and that `socket` is still present on a
// `process.nextTick` after the response's 'finish'. The client ends and resumes its
// request and closes when it ends.
//
// Adaptations: the assertions become a recorded fact object; `common.mustCall` is replaced
// by the facts themselves; `common.hasCrypto` is irrelevant for this h2c scenario; the arm
// is bounded by a watchdog and destroys its client and server in a finally block.
//
// Node values pinned off the running v26.12.1 binary (scratch probe with the same handler
// and client script on both stacks): '2.0', 2, 0, both socket getters are `net.Socket`,
// they are identical, the socket's constructor name is 'bound Socket' (node's session
// socket proxy), 'finish' fires, the socket survives the nextTick after it, and the
// client's own 'end' fires.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const net = require('node:net');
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

async function requestArm(lib) {
  const facts = {};
  let finish;
  const done = new Promise((resolve) => {
    finish = resolve;
  });
  const srv = lib.createServer((req, res) => {
    facts.httpVersion = req.httpVersion;
    facts.httpVersionMajor = req.httpVersionMajor;
    facts.httpVersionMinor = req.httpVersionMinor;
    facts.socketIsNet = req.socket instanceof net.Socket;
    facts.connectionIsNet = req.connection instanceof net.Socket;
    facts.sameSocket = req.socket === req.connection;
    facts.socketCtor = req.socket && req.socket.constructor.name;
    req.on('error', () => {
      facts.requestError = true;
    });
    res.on('error', () => {
      facts.responseError = true;
    });
    res.on('finish', () => {
      facts.finish = true;
      process.nextTick(() => {
        facts.socketAfterFinish = Boolean(req.socket);
        finish();
      });
    });
    res.end();
  });
  srv.on('error', () => {});
  let client;
  try {
    const port = await listen(srv);
    client = connect(port);
    const headers = {
      ':path': '/foobar', ':method': 'GET', ':scheme': 'http', ':authority': `localhost:${port}`
    };
    const req = client.request(headers);
    req.on('error', () => {});
    req.resume();
    req.on('end', () => {
      facts.clientEnd = true;
    });
    req.end();
    await withTimeout(done, 'compat server request');
    await new Promise((resolve) => setTimeout(resolve, 40));
    return facts;
  } finally {
    if (client) {
      client.destroy();
    }
    await closeServer(srv);
  }
}

const NODE = {
  httpVersion: '2.0',
  httpVersionMajor: 2,
  httpVersionMinor: 0,
  socketIsNet: true,
  connectionIsNet: true,
  sameSocket: true,
  socketCtor: 'bound Socket',
  finish: true,
  socketAfterFinish: true,
  clientEnd: true
};

test('upstream compat-serverrequest: convenience properties and socket identity', async () => {
  const native = await requestArm(http2);
  const ours = await requestArm(h2lean);
  assert.deepStrictEqual(native, NODE);
  assert.deepStrictEqual(ours, native);
});

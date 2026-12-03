// Port of node's `test/parallel/test-http2-client-port-80.js`
// at nodejs/node SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream's scenario: patch net.connect, connect to 'http://localhost:80',
// assert the first argument's port is the string '80', ignore any socket error
// (port 80 may or may not be served locally), close the client, restore the
// patch. The pared-down h2c connect path is what is under test.
//
// Adaptations: mustCall becomes a recorded calls array; the socket error stays
// a non-op as upstream has it; net.connect is restored in a finally block so a
// failed assertion cannot leak the patch into another test. No server is
// started: the scenario only observes the socket creation call.
//
// Node values pinned (read out of node's bundled internal/http2/core.js --
// `const port = '' + (...)` -- and confirmed on the running v26.12.1 binary):
// one net.connect call, object argument, port '80' as a string, host
// 'localhost'. h2lean derives the port the same way ('' + the URL port, or 80
// for an http: authority) and hands that string to net.connect untouched.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const net = require('node:net');
const nodeHttp2 = require('node:http2');
const h2lean = require('../../index');

const ORIGINAL_CONNECT = net.connect;

function withTimeout(promise, ms, label) {
  let timer;
  const deadline = new Promise((_, reject) => {
    timer = setTimeout(() => reject(new Error(`timeout: ${label}`)), ms);
  });
  return Promise.race([promise, deadline]).finally(() => clearTimeout(timer));
}

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function arm(lib) {
  const original = net.connect;
  const calls = [];
  net.connect = function (...args) {
    const options = args[0];
    calls.push({
      argType: typeof options,
      port: options && options.port,
      portType: typeof (options && options.port),
      host: options && options.host
    });
    return original.apply(this, args);
  };
  let client;
  try {
    await withTimeout(new Promise((resolve) => {
      client = lib.connect('http://localhost:80');
      client.on('error', () => {});
      client.close();
      resolve();
    }), 3000, 'connect to port 80');
    await sleep(20);
  } finally {
    net.connect = original;
    if (client) {
      client.destroy();
    }
  }
  return calls;
}

test('upstream: node connect passes the string port 80 to net.connect', async () => {
  assert.deepStrictEqual(await arm(nodeHttp2), [{
    argType: 'object', port: '80', portType: 'string', host: 'localhost'
  }], 'read off the running v26.12.1 binary');
  assert.strictEqual(net.connect, ORIGINAL_CONNECT, 'the net.connect patch is restored');
});

test('upstream: h2lean connect passes the string port 80 to net.connect', async () => {
  assert.deepStrictEqual(await arm(h2lean), [{
    argType: 'object', port: '80', portType: 'string', host: 'localhost'
  }], 'differential: h2lean passes the same string port to net.connect');
});

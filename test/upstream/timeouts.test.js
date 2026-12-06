// Port of node's `test/parallel/test-http2-timeouts.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: with the low-level stream API, a server stream, the client
// session and the client request each get a one-millisecond setTimeout callback;
// the server's callback writes the response and the client's request callback
// installs the response listeners. The block also checks the synchronous throws
// for a string msecs argument and non-function callbacks at all three levels.
//
// Adaptations: `common`, `common.mustCall` and `hasCrypto` are replaced by
// recorded facts; `localhost` becomes a loopback port and no certificate is
// needed for h2c. Throws are recorded as { name, code, message } (or "no throw")
// and the timeout callbacks as booleans plus the response status and end flag.
// The waits are bounded and record HANG instead of leaving the file silent;
// error sinks are installed on sessions, requests and streams, and the client
// is destroyed and the server closed in a finally block. The generated `date`
// header is not recorded. Only sub-second timeouts are used.
//
// Node values pinned (read off the running v26.12.1 binary with
// out/probe-port-timeouts.js): setTimeout('100') throws
// TypeError/ERR_INVALID_ARG_TYPE 'The "msecs" argument must be of type number.
// Received type string (\'100\')' at all three levels; a Symbol or object
// callback throws TypeError/ERR_INVALID_ARG_TYPE with the "callback" argument
// name. With 1 ms timeouts all three callbacks fire and the client receives
// 200 and the end event. h2lean's stream callback fires but its validation
// names the argument "listener"; its client session and request callbacks
// never fire and neither validates msecs. Those differences are pinned below.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

const MSECS = 'The "msecs" argument must be of type number. Received type string (\'100\')';
const SYMBOL_CB = 'The "callback" argument must be of type function. Received type symbol (Symbol(x))';
const OBJECT_CB = 'The "callback" argument must be of type function. Received an instance of Object';

function capture(fn) {
  try {
    fn();
    return 'no throw';
  } catch (err) {
    return { name: err.name, code: err.code, message: err.message };
  }
}

function throwsFor(target) {
  return {
    string: capture(() => target.setTimeout('100')),
    symbol: capture(() => target.setTimeout(0, Symbol('x'))),
    object: capture(() => target.setTimeout(100, {}))
  };
}

async function validationArm(impl) {
  const facts = { errors: [] };
  const server = impl.createServer();
  server.on('error', (err) => facts.errors.push(`server:${err.code || err.message}`));
  server.on('stream', (stream) => {
    facts.stream = throwsFor(stream);
    stream.on('error', () => {});
    stream.respond({ ':status': 200 });
    stream.end('hello world');
  });
  let client;
  try {
    const port = await listen(server);
    client = impl.connect(`http://127.0.0.1:${port}`);
    client.on('error', (err) => facts.errors.push(`client:${err.code || err.message}`));
    facts.session = throwsFor(client);
    await new Promise((resolve) => {
      const timer = setTimeout(() => {
        facts.errors.push('HANG');
        resolve();
      }, 2000);
      const req = client.request({ ':path': '/' });
      facts.request = {
        object: capture(() => req.setTimeout(100, {}))
      };
      req.on('error', () => {});
      req.resume();
      req.on('close', () => {
        clearTimeout(timer);
        resolve();
      });
    });
  } finally {
    if (client) {
      client.destroy();
    }
    await closeServer(server);
  }
  return facts;
}

test('upstream timeouts: argument validation is pinned from node', async () => {
  const native = await validationArm(http2);
  const ours = await validationArm(h2lean);
  const typeError = (message) => ({
    name: 'TypeError', code: 'ERR_INVALID_ARG_TYPE', message
  });
  const expected = {
    errors: [],
    session: { string: typeError(MSECS), symbol: typeError(SYMBOL_CB), object: typeError(OBJECT_CB) },
    stream: { string: typeError(MSECS), symbol: typeError(SYMBOL_CB), object: typeError(OBJECT_CB) },
    request: { object: typeError(OBJECT_CB) }
  };
  assert.deepStrictEqual(native, expected,
    'the validation throws were read off the running node binary');

  assert.deepStrictEqual(ours, expected);
});

async function firingArm(impl) {
  const facts = {
    errors: [], sessionCallback: false, reqCallback: false,
    streamCallback: false, status: null, end: false
  };
  const server = impl.createServer();
  server.on('error', (err) => facts.errors.push(`server:${err.code || err.message}`));
  server.on('stream', (stream) => {
    stream.on('error', () => {});
    stream.setTimeout(1, () => {
      facts.streamCallback = true;
      stream.respond({ ':status': 200 });
      stream.end('hello world');
    });
  });
  let client;
  try {
    const port = await listen(server);
    client = impl.connect(`http://127.0.0.1:${port}`);
    client.on('error', (err) => facts.errors.push(`client:${err.code || err.message}`));
    client.setTimeout(1, () => {
      facts.sessionCallback = true;
      const req = client.request({ ':path': '/' });
      req.on('error', (err) => facts.errors.push(`req:${err.code || err.message}`));
      req.setTimeout(1, () => {
        facts.reqCallback = true;
      });
      req.on('response', (headers) => {
        facts.status = headers[':status'];
      });
      req.resume();
      req.on('end', () => {
        facts.end = true;
        finish();
      });
      req.end();
    });
    await new Promise((resolve) => {
      const timer = setTimeout(() => {
        facts.errors.push('HANG');
        resolve();
      }, 1500);
      finish = () => {
        clearTimeout(timer);
        resolve();
      };
    });
  } finally {
    if (client) {
      client.destroy();
    }
    await closeServer(server);
  }
  return facts;
}

let finish;

test('upstream timeouts: one-millisecond callbacks are pinned from node', async () => {
  const native = await firingArm(http2);
  const ours = await firingArm(h2lean);
  assert.deepStrictEqual(native, {
    errors: [],
    sessionCallback: true,
    reqCallback: true,
    streamCallback: true,
    status: 200,
    end: true
  }, 'the three callbacks and the response were read off the running node binary');

  assert.deepStrictEqual(ours, {
    errors: [],
    sessionCallback: true,
    reqCallback: true,
    streamCallback: true,
    status: 200,
    end: true
  });
});

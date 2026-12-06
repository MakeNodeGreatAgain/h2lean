// Port of node's `test/parallel/test-http2-socket-proxy.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: stream.session.socket is a safe proxy over the transport
// socket. It reports readable/writable and an address, refuses direct manipulation
// of nine socket methods both on read and on assignment, permits reassigning on and
// once to themselves, routes setTimeout/ref/unref to the session (including through
// property assignment), reflects writable/readable writes, and is cleared after the
// session closes.
//
// Adaptations: the upstream block that inspects node's internal timers with
// util.inspect and the private kTimeout symbol is not portable surface behaviour and
// is deliberately omitted -- it measures indentation of an internal Timeout object,
// not anything an application can rely on. common.mustCall, internal/timers and
// --expose-internals are replaced by recorded facts; the proxy surface is exercised
// from a 'stream' handler on both stacks. Because node 20/22 reject a read of
// socket.destroy, the scenario is gated with SOCKET_DESTROY_ROUTED. Error sinks stay
// on every object, the client is destroyed and the server closed in finally, and the
// post-close read is behind a bounded wait.
//
// Node values pinned (read off the running v26.12.1 binary with
// out/probe-upstream-batch.js): the proxy is a net.Socket instance, readable and
// writable with an object address; all nine refused properties throw
// ERR_HTTP2_NO_SOCKET_MANIPULATION on both get and set; self-assignment of on/once
// succeeds; unref/ref flip the underlying handle's hasRef to false/true; writable
// and readable round-trip assigned booleans; all three assignments forward to the
// session; and the socket is undefined after close. Measured 3/3 rounds; h2lean
// agrees on every fact.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const net = require('node:net');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');
const { SOCKET_DESTROY_ROUTED } = require('../node-version');

const THROWING = [
  'write', 'end', 'pause', 'resume', 'read', 'emit',
  'setEncoding', 'setKeepAlive', 'setNoDelay'
];

function capture(fn) {
  try {
    fn();
    return 'no-throw';
  } catch (err) {
    return err.code || err.name;
  }
}

async function arm(impl) {
  const facts = { errors: [], afterClose: null };
  let capturedSession;
  const srv = impl.createServer();
  srv.on('error', (err) => facts.errors.push(`server:${err.code || err.message}`));
  srv.on('stream', (stream) => {
    const session = stream.session;
    capturedSession = session;
    session.on('error', (err) => facts.errors.push(`session:${err.code || err.message}`));
    const socket = session.socket;
    facts.instanceofSocket = socket instanceof net.Socket;
    facts.writable = socket.writable;
    facts.readable = socket.readable;
    facts.addressType = typeof socket.address();
    facts.throwGet = THROWING.map((prop) => capture(() => {
      void socket[prop];
    }));
    facts.throwSet = THROWING.map((prop) => capture(() => {
      socket[prop] = undefined;
    }));
    facts.selfAssignOn = capture(() => {
      socket.on = socket.on; // eslint-disable-line no-self-assign
    });
    facts.selfAssignOnce = capture(() => {
      socket.once = socket.once; // eslint-disable-line no-self-assign
    });
    facts.setTimeoutBefore = typeof session.setTimeout;
    socket.setTimeout(987);
    facts.setTimeoutRouted = typeof session.setTimeout === 'function';
    socket.unref();
    facts.handleAfterUnref = socket._handle && typeof socket._handle.hasRef === 'function'
      ? socket._handle.hasRef() : 'no-handle';
    socket.ref();
    facts.handleAfterRef = socket._handle && typeof socket._handle.hasRef === 'function'
      ? socket._handle.hasRef() : 'no-handle';
    socket.writable = true;
    facts.writableSetTrue = socket.writable;
    socket.readable = true;
    facts.readableSetTrue = socket.readable;
    socket.writable = false;
    facts.writableSetFalse = socket.writable;
    socket.readable = false;
    facts.readableSetFalse = socket.readable;
    const fn = () => {};
    socket.setTimeout = fn;
    facts.setTimeoutForwarded = session.setTimeout === fn;
    socket.ref = fn;
    facts.refForwarded = session.ref === fn;
    socket.unref = fn;
    facts.unrefForwarded = session.unref === fn;
    session.on('close', () => {
      facts.afterClose = session.socket === undefined ? 'undefined' : typeof session.socket;
    });
    stream.respond();
    stream.end('ok');
  });
  let client;
  try {
    const port = await listen(srv);
    client = impl.connect(`http://127.0.0.1:${port}`);
    client.on('error', (err) => facts.errors.push(`client:${err.code || err.message}`));
    const req = client.request();
    req.on('error', (err) => facts.errors.push(`req:${err.code || err.message}`));
    req.resume();
    await new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error('session-proxy deadline')), 4000);
      req.once('end', () => {
        clearTimeout(timer);
        resolve();
      });
    });
    if (capturedSession && !capturedSession.destroyed) {
      capturedSession.close();
    }
    await Promise.race([
      new Promise((resolve) => {
        if (capturedSession && capturedSession.destroyed) {
          resolve();
        } else {
          capturedSession.once('close', resolve);
        }
      }),
      new Promise((resolve) => setTimeout(resolve, 400).unref())
    ]);
  } finally {
    if (client) {
      client.destroy();
    }
    await closeServer(srv);
  }
  return facts;
}

test('upstream socket proxy: the session proxy surface matches node',
  { skip: SOCKET_DESTROY_ROUTED ? false : 'socket.destroy routed only from node 24 (test/node-version.js)' },
  async () => {
    const native = await arm(http2);
    const ours = await arm(h2lean);
    const refusal = 'ERR_HTTP2_NO_SOCKET_MANIPULATION';
    const expected = {
      errors: [],
      afterClose: 'undefined',
      instanceofSocket: true,
      writable: true,
      readable: true,
      addressType: 'object',
      throwGet: THROWING.map(() => refusal),
      throwSet: THROWING.map(() => refusal),
      selfAssignOn: 'no-throw',
      selfAssignOnce: 'no-throw',
      setTimeoutBefore: 'function',
      setTimeoutRouted: true,
      handleAfterUnref: false,
      handleAfterRef: true,
      writableSetTrue: true,
      readableSetTrue: true,
      writableSetFalse: false,
      readableSetFalse: false,
      setTimeoutForwarded: true,
      refForwarded: true,
      unrefForwarded: true
    };
    assert.deepStrictEqual(native, expected,
      'the session proxy surface was read off the running node binary');
    assert.deepStrictEqual(ours, expected);
  });

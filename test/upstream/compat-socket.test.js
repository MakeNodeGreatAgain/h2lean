// Port of node's `test/parallel/test-http2-compat-socket.js`
// at nodejs/node SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a (CONTRIBUTING.md §1: the
// upstream file is a scenario source, node's measured value is the expectation).
//
// Upstream scenario: the proxy exposed as `req.socket`/`res.socket` behaves like a net.Socket:
// shared identity, readable/writable state, forwarded setTimeout and unknown properties,
// refusal of read/write/pause/resume, custom event forwarding, destruction from the request
// 'end' event, and a 'close' state where the response socket is detached.
//
// Adaptations: the internal kTimeout symbol is not observable without --expose-internals, so the
// port records the return value of `setTimeout(987)` (the session on node) instead of reading the
// timer's private field; `common.mustCall` becomes recorded transcript lines; the client is the
// node client for both arms; every arm is bounded by a watchdog and destroys its client and
// server in a finally block.
//
// Node values pinned off the running v26.12.1 binary (scratch probe with the same handler and
// client script on both stacks): the proxy is a net.Socket instance shared by req and res,
// setTimeout returns the session, the four raw read/write/pause/resume calls throw
// Error/ERR_HTTP2_NO_SOCKET_MANIPULATION, the custom event reaches the socket listeners, and on
// 'close' the response socket is detached while the request socket stays destroyed and unreadable.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const net = require('node:net');
const h2lean = require('../../index');
const { listen, connect, closeServer } = require('../diff-harness');

function withTimeout(promise, label) {
  let timer;
  const guard = new Promise((_, reject) => {
    timer = setTimeout(() => reject(new Error(`timeout: ${label}`)), 6000);
  });
  return Promise.race([promise, guard]).finally(() => clearTimeout(timer));
}

async function socketArm(lib) {
  const lines = [];
  const push = (line) => lines.push(line);
  let finish;
  const done = new Promise((resolve) => {
    finish = resolve;
  });
  const srv = lib.createServer((req, res) => {
    push('handler');
    const socket = req.socket;
    const check = (label, value) => push(`${label}:${value}`);
    check('shared-socket', socket === res.socket);
    check('socket-is-net-socket', socket instanceof net.Socket);
    check('readable-initial', socket.readable === true);
    check('writable-initial', socket.writable === true);
    check('destroyed-initial', socket.destroyed === false);

    check('set-timeout-forwarded', socket.setTimeout(987) === req.stream.session);
    socket.setTimeout(0);

    for (const method of ['read', 'write', 'pause', 'resume']) {
      let threw = 'none';
      try {
        socket[method]();
      } catch (e) {
        threw = `${e.name}/${e.code}`;
      }
      push(`call-${method}:${threw}`);
    }

    check('address-present', socket.address() != null);
    check('remote-port-present', !!socket.remotePort);
    check('server-property-present', !!socket._server);
    check('connecting-false', socket.connecting === false);

    socket.on('close', () => push('socket-close-on'));
    socket.once('close', () => push('socket-close-once'));
    socket.on('testEvent', () => push('socket-test-event'));
    socket.emit('testEvent');

    req.on('error', (e) => push(`req-error:${e.code}`));
    res.on('error', (e) => push(`res-error:${e.code}`));

    req.on('end', () => {
      push('req-end');
      check('readable-after-end', socket.readable === false);
      res.socket.destroy();
      push('socket-destroy-called');
    });

    res.on('close', () => {
      push('res-close');
      check('req-socket-present', !!req.socket);
      check('res-socket-detached', res.socket === undefined);
      check('socket-destroyed-on-close', socket.destroyed === true);
      check('socket-unreadable-on-close', socket.readable === false);
      process.nextTick(() => {
        check('socket-unwritable-on-close', socket.writable === false);
        finish();
      });
    });

    req.resume();
  });
  srv.on('error', () => {});
  srv.on('session', (session) => session.on('error', () => {}));
  let client;
  try {
    const port = await listen(srv);
    client = connect(port);
    const req = client.request({ ':path': '/', ':method': 'GET' });
    req.on('error', () => {});
    req.resume();
    req.on('close', () => push(`cli-close:rst=${req.rstCode}`));
    req.end();
    await withTimeout(done, 'compat socket proxy');
    await new Promise((resolve) => setTimeout(resolve, 100));
    return lines.sort();
  } finally {
    if (client) {
      client.destroy();
    }
    await closeServer(srv);
  }
}

const NODE = [
  'address-present:true', 'call-pause:Error/ERR_HTTP2_NO_SOCKET_MANIPULATION',
  'call-read:Error/ERR_HTTP2_NO_SOCKET_MANIPULATION',
  'call-resume:Error/ERR_HTTP2_NO_SOCKET_MANIPULATION',
  'call-write:Error/ERR_HTTP2_NO_SOCKET_MANIPULATION', 'cli-close:rst=0',
  'connecting-false:true', 'destroyed-initial:true', 'handler',
  'readable-after-end:true', 'readable-initial:true', 'remote-port-present:true',
  'req-end', 'req-socket-present:true', 'res-close', 'res-socket-detached:true',
  'server-property-present:true', 'set-timeout-forwarded:true', 'shared-socket:true',
  'socket-close-on', 'socket-close-once', 'socket-destroy-called',
  'socket-destroyed-on-close:true', 'socket-is-net-socket:true', 'socket-test-event',
  'socket-unreadable-on-close:true', 'socket-unwritable-on-close:true',
  'writable-initial:true'
];

test('upstream compat socket: proxy identity, methods, events and close state', async () => {
  const native = await socketArm(http2);
  const ours = await socketArm(h2lean);
  assert.deepStrictEqual(native, NODE);
  assert.deepStrictEqual(ours, native);
});

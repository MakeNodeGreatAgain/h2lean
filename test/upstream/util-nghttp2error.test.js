// Port of node's `test/parallel/test-http2-util-nghttp2error.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: node's internal NghttpError wraps a negative nghttp2 errno
// as a JS error with code ERR_HTTP2_ERROR and an nghttp2 message, and its
// toString() uses the shaped 'Error [ERR_HTTP2_ERROR]: ...' form. The port
// reaches the same object through the public surface: a connection-level
// WINDOW_UPDATE that overflows the flow-control window makes the live server
// session emit the NghttpError, whose constructor, code, message, errno and
// string form are recorded on both stacks.
//
// Adaptations: `--expose-internals` and `internal/http2/util` cannot be required
// by a drop-in library, so there is no direct `new NghttpError(n)` call and the
// upstream -501 and 401 cases have no surface equivalent. `common` is dropped;
// the error object is recorded as plain fields and a raw loopback client sends
// the preface, SETTINGS ACK and one WINDOW_UPDATE frame. The wait resolves on
// the session's 'close' event as well as on a deadline, every socket is
// destroyed and the server closed in finally, and error sinks are installed.
//
// Node values pinned (read off the running v26.12.1 binary with scratch probe
// out/probe-up-ngerror.js): the session error is an instance whose constructor
// name is 'NghttpError', name 'Error', code 'ERR_HTTP2_ERROR', message 'Flow
// control error', errno -524, and String(err) is
// 'Error [ERR_HTTP2_ERROR]: Flow control error'; the server sends
// GOAWAY(last=0, error=3) and then closes. h2lean now builds the same
// NghttpError shape, with errno -524 and an empty GOAWAY debug field.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const net = require('node:net');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');
const MAGIC = Buffer.from('PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n');

async function arm(impl) {
  const facts = { error: null, goaway: null, closed: false, errors: [] };
  const srv = impl.createServer();
  srv.on('error', (err) => facts.errors.push(`server:${err.code || err.message}`));
  srv.on('session', (session) => {
    session.on('error', (err) => {
      facts.error = {
        constructor: err.constructor.name,
        name: err.name,
        code: err.code,
        message: err.message,
        errno: err.errno === undefined ? 'undefined' : err.errno,
        string: String(err)
      };
    });
    session.on('close', () => {
      facts.closed = true;
    });
  });
  const port = await listen(srv);
  const sock = net.connect(port, '127.0.0.1');
  sock.on('error', () => {});
  let answer = null;
  const settled = new Promise((resolve) => {
    const timer = setTimeout(resolve, 3000);
    srv.once('session', (session) => session.once('close', () => {
      clearTimeout(timer);
      setTimeout(resolve, 10).unref();
    }));
  });
  sock.on('data', (chunk) => {
    answer = Buffer.concat([answer === null ? Buffer.alloc(0) : answer, chunk]);
    while (answer.length >= 9) {
      const len = answer.readUIntBE(0, 3);
      if (answer.length < 9 + len) {
        break;
      }
      const type = answer[3];
      const payload = answer.subarray(9, 9 + len);
      if (type === 7) {
        facts.goaway = {
          last: payload.readUInt32BE(0) & 0x7fffffff,
          error: payload.readUInt32BE(4),
          debug: payload.subarray(8).toString('latin1')
        };
      } else if (type === 4 && !(answer[4] & 1)) {
        const ack = Buffer.alloc(9);
        ack[3] = 4;
        ack[4] = 1;
        sock.write(ack);
        const update = Buffer.alloc(13);
        update.writeUIntBE(4, 0, 3);
        update[3] = 8;
        update.writeUIntBE(0, 5, 4);
        update.writeUIntBE(0x7fffffff, 9, 4);
        sock.write(update);
      }
      answer = answer.subarray(9 + len);
    }
  });
  try {
    sock.write(MAGIC);
    const settings = Buffer.alloc(9);
    settings[3] = 4;
    sock.write(settings);
    await settled;
    return facts;
  } finally {
    sock.destroy();
    await closeServer(srv);
  }
}

test('upstream NghttpError: the live session error keeps its shaped string form', async () => {
  const native = await arm(http2);
  const ours = await arm(h2lean);
  assert.deepStrictEqual(native.error, {
    constructor: 'NghttpError',
    name: 'Error',
    code: 'ERR_HTTP2_ERROR',
    message: 'Flow control error',
    errno: -524,
    string: 'Error [ERR_HTTP2_ERROR]: Flow control error'
  }, 'the NghttpError fields were read off the running node binary');
  assert.deepStrictEqual(native.goaway, { last: 0, error: 3, debug: '' },
    'the GOAWAY that carries the error was read off the running node binary');
  assert.strictEqual(native.closed, true);
  assert.deepStrictEqual(native.errors, []);

  assert.deepStrictEqual(ours.goaway, { last: 0, error: 3, debug: '' });
  assert.strictEqual(ours.closed, true);
  assert.deepStrictEqual(ours.error, native.error);
});

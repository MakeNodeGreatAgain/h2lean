// node's compat layer hands req.socket/res.socket a Proxy over the stream, not
// the transport socket: raw socket writes are refused and destroy() ends only
// that stream. The Proxy is created on first read and cached on the stream, so
// a compat handler that never touches .socket allocates nothing. Every case
// below runs the same scenario on node:http2 and h2lean and pins node's value.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const net = require('node:net');
const http2 = require('node:http2');
const h2lean = require('../index');
const { kCompatSocket } = require('../lib/server/Http2ServerStream');
const { listen, closeServer } = require('./diff-harness');

const THROWING = ['write', 'read', 'pause', 'resume'];
const ROUTED = ['destroy', 'on', 'once', 'end', 'emit', 'setTimeout'];

function probeProp(obj, name) {
  try {
    void obj[name];
    return 'no-throw';
  } catch (e) {
    return e.code || e.name;
  }
}

async function surfaceArm(lib) {
  let facts;
  const srv = lib.createServer((req, res) => {
    const reqSocket = req.socket;
    const resSocket = res.socket;
    facts = {
      shared: reqSocket === resSocket,
      instanceofSocket: reqSocket instanceof net.Socket,
      remoteAddressType: typeof reqSocket.remoteAddress,
      throwing: THROWING.map((p) => probeProp(reqSocket, p)),
      routed: ROUTED.map((p) => typeof reqSocket[p]),
      writableType: typeof reqSocket.writable,
      readableType: typeof reqSocket.readable,
      destroyedType: typeof reqSocket.destroyed,
      bytesWrittenType: typeof reqSocket.bytesWritten
    };
    res.end('ok');
  });
  srv.on('error', () => {});
  const port = await listen(srv);
  const client = http2.connect(`http://127.0.0.1:${port}`);
  client.on('error', () => {});
  try {
    const req = client.request({ ':path': '/' });
    req.on('error', () => {});
    req.resume();
    await new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error('compat request deadline')), 4000);
      req.once('end', () => {
        clearTimeout(timer);
        resolve();
      });
    });
  } finally {
    client.destroy();
    await closeServer(srv);
  }
  return facts;
}

test('compat socket is a shared stream Proxy on both stacks', async () => {
  const native = await surfaceArm(http2);
  const ours = await surfaceArm(h2lean);
  assert.deepStrictEqual(ours, native);
  assert.deepStrictEqual(native, {
    shared: true,
    instanceofSocket: true,
    remoteAddressType: 'string',
    throwing: THROWING.map(() => 'ERR_HTTP2_NO_SOCKET_MANIPULATION'),
    routed: ROUTED.map(() => 'function'),
    writableType: 'boolean',
    readableType: 'boolean',
    destroyedType: 'boolean',
    bytesWrittenType: 'number'
  });
});

async function destroyArm(lib) {
  const facts = { sessionErrors: [] };
  const srv = lib.createServer((req, res) => {
    if (req.url === '/kill') {
      req.socket.destroy();
      return;
    }
    res.end('second-ok');
  });
  srv.on('error', () => {});
  const port = await listen(srv);
  const client = http2.connect(`http://127.0.0.1:${port}`);
  client.on('error', (err) => facts.sessionErrors.push(err.code));
  try {
    await new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error('connect deadline')), 4000);
      client.once('connect', () => {
        clearTimeout(timer);
        resolve();
      });
    });
    const first = client.request({ ':path': '/kill' });
    first.on('error', () => {});
    first.resume();
    await new Promise((resolve) => setTimeout(resolve, 60));
    const second = client.request({ ':path': '/second' });
    second.on('error', (err) => {
      facts.secondError = err.code;
    });
    let body = '';
    second.on('data', (chunk) => {
      body += chunk.toString();
    });
    facts.second = await Promise.race([
      new Promise((resolve) => second.once('end', () => resolve('end'))),
      new Promise((resolve) => setTimeout(() => resolve('HANG'), 900))
    ]);
    facts.body = body;
  } finally {
    client.destroy();
    await closeServer(srv);
  }
  return facts;
}

test('req.socket.destroy() ends one stream, not the session', async () => {
  const native = await destroyArm(http2);
  const ours = await destroyArm(h2lean);
  assert.deepStrictEqual(ours, native);
  // Read off the running node v26.12.1 binary: the second request on the same
  // session survives the first request's compat-socket destroy().
  assert.deepStrictEqual(native, {
    sessionErrors: [], second: 'end', body: 'second-ok'
  });
});

test('the Proxy slot is reserved at construction and filled on first read', async () => {
  const marks = [];
  const srv = h2lean.createServer((req, res) => {
    // node reserves kProxySocket in the stream constructor: filling it must not
    // add a property to a live object and change its hidden class.
    marks.push(req.stream[kCompatSocket] === null);
    const first = req.socket;
    marks.push(req.stream[kCompatSocket] === first);
    marks.push(first === req.socket);
    marks.push(first === res.socket);
    res.end('ok');
  });
  srv.on('error', () => {});
  const port = await listen(srv);
  const client = http2.connect(`http://127.0.0.1:${port}`);
  client.on('error', () => {});
  try {
    const req = client.request({ ':path': '/' });
    req.on('error', () => {});
    req.resume();
    await new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error('compat request deadline')), 4000);
      req.once('end', () => {
        clearTimeout(timer);
        resolve();
      });
    });
  } finally {
    client.destroy();
    await closeServer(srv);
  }
  assert.deepStrictEqual(marks, [true, true, true, true]);
});

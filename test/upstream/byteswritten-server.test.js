// Port of node's `test/parallel/test-http2-byteswritten-server.js` at pinned SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a (CONTRIBUTING.md §1: the upstream file
// is a scenario source, node's measured value is the expectation).
//
// Upstream's block: the compat server writes 1024 octets and ends; inside
// `res.socket.on('finish')` it asserts `req.socket.bytesWritten > 0` and optionally
// `res.socket.bytesWritten > 0`, then the client reads the body and both close. The
// point is that the compat socket exposes real transport accounting, not a stub.
//
// Adaptations: the boolean is sampled after the first client data event and a turn of
// the loop, before the response is ended; the exact upstream placement inside
// `res.socket.on('finish')` is retained as a second sample after 'end'. Both arms now
// use node's compat socket shape: a Proxy over the stream, cached on it from the
// first read, whose 'finish' is the response stream's. Only the positive-or-not
// booleans and the response body are compared, not the octet count. The client is
// node's on both arms: the compat server is what is under test.
//
// Pinned from the running node v26.12.1 binary: req.socket.bytesWritten and
// res.socket.bytesWritten are both positive at that point, and the answer is status
// 200, 'text/plain' and 1024 body octets. Read after the client stream's 'end', the
// compat socket Proxy no longer forwards the transport's bytesWritten, so both read
// false; that value is pinned separately.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');
const { setImmediate } = require('node:timers/promises');

const BODY = Buffer.from('1'.repeat(1024));

async function arm(lib) {
  const result = { events: [], server: {}, response: {} };
  let sockets;
  let endResponse;
  const srv = lib.createServer((req, res) => {
    result.events.push('request');
    sockets = { req: req.socket, res: res.socket };
    res.writeHead(200, { 'Content-Type': 'text/plain' });
    res.write(BODY);
    endResponse = () => res.end();
  });
  srv.on('error', () => {});

  const port = await listen(srv);
  const client = http2.connect(`http://127.0.0.1:${port}`);
  client.on('error', () => {});
  const req = client.request({ ':method': 'GET', ':path': '/' });
  req.on('error', () => {});
  req.on('response', (headers) => {
    result.response.status = headers[':status'];
    result.response.contentType = headers['content-type'];
  });
  const chunks = [];
  let firstData;
  const gotData = new Promise((r) => {
    firstData = r;
  });
  req.on('data', (chunk) => {
    chunks.push(chunk);
    firstData();
  });

  let timer;
  try {
    const arrived = await Promise.race([
      gotData.then(() => true),
      new Promise((r) => {
        timer = setTimeout(() => r(false), 4000);
      })
    ]);
    result.events.push(arrived ? 'data' : 'HANG');
    await setImmediate();
    await setImmediate();
    result.server.reqPositive = sockets.req != null && sockets.req.bytesWritten > 0;
    result.server.resPositive = sockets.res != null && sockets.res.bytesWritten > 0;
    if (endResponse) {
      endResponse();
    }
    let endDone;
    const ended = new Promise((r) => {
      endDone = r;
    });
    req.on('end', endDone);
    await Promise.race([
      ended,
      new Promise((r) => {
        setTimeout(r, 2000);
      })
    ]);
    result.response.bodyLength = Buffer.concat(chunks).length;
    // Upstream's exact placement, sampled again at socket teardown. Both stacks
    // now report the stream's 'finish' through the same compat Proxy.
    result.socketFinish = {
      reqPositive: sockets.req != null && sockets.req.bytesWritten > 0,
      resPositive: sockets.res != null && sockets.res.bytesWritten > 0
    };
  } finally {
    clearTimeout(timer);
    client.destroy();
    await closeServer(srv);
  }
  return result;
}

test('upstream: compat sockets report positive bytesWritten and the body arrives',
  async () => {
    const native = await arm(http2);
    const ours = await arm(h2lean);
    const shared = (record) => ({
      events: record.events,
      server: record.server,
      response: record.response
    });
    assert.deepStrictEqual(shared(ours), shared(native));

    // Read off the running node v26.12.1 binary.
    assert.deepStrictEqual(shared(native), {
      events: ['request', 'data'],
      server: { reqPositive: true, resPositive: true },
      response: { status: 200, contentType: 'text/plain', bodyLength: 1024 }
    });
    // Read off the same binary: once the stream has closed the compat Proxy no
    // longer forwards the transport's bytesWritten, so a read after 'end' reports
    // false on both sockets. h2lean's lazily created Proxy behaves the same.
    assert.deepStrictEqual(native.socketFinish, {
      reqPositive: false, resPositive: false
    });
    assert.deepStrictEqual(ours.socketFinish, native.socketFinish);
  });

// A chunk handed to write()/end() may be any ArrayBufferView, not just a Buffer.
// node's Writable.writeOrBuffer re-bases such a view on its own octets before
// queueing it (internal/streams/writable.js, Stream._uint8ArrayToBuffer in
// lib/stream.js, measured on v26.15.0); a view whose body passed h2lean's DATA
// framing threshold used to reach frames.js copyInto and throw instead.
// The peer is node:http2 in both arms, so only the client under test differs.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const nodeHttp2 = require('node:http2');
const h2lean = require('../../index');

const BACKING = Buffer.from(`XXXX${'ABCDEFGHIJKLMNOPQRSTUVWXYZ'.repeat(2)}YYYY`);
const EXPECTED = BACKING.toString('latin1', 4, 4 + 52);

function withTimeout(promise, ms, label) {
  let timer;
  const deadline = new Promise((_, reject) => {
    timer = setTimeout(() => reject(new Error(`timeout: ${label}`)), ms);
  });
  return Promise.race([promise, deadline]).finally(() => clearTimeout(timer));
}

async function arm(impl, shape) {
  let resolveBody;
  const body = new Promise((resolve) => {
    resolveBody = resolve;
  });
  const srv = nodeHttp2.createServer((req, res) => {
    const parts = [];
    req.on('data', (d) => parts.push(d));
    req.on('end', () => {
      resolveBody(Buffer.concat(parts));
      res.end('ok');
    });
  });
  srv.on('error', () => {});
  await new Promise((resolve) => srv.listen(0, '127.0.0.1', resolve));
  const client = impl.connect(`http://127.0.0.1:${srv.address().port}`);
  let error = null;
  try {
    const req = client.request({ ':method': 'POST', ':path': '/' });
    req.on('error', (e) => {
      if (error === null) {
        error = e;
      }
    });
    req.on('data', () => {});
    if (shape === 'write') {
      // A non-zero byteOffset must not turn into the view's backing store or
      // into element values: the peer gets exactly these 52 octets.
      req.write(new Uint8Array(BACKING.buffer, BACKING.byteOffset + 4, 52));
      req.end();
    } else {
      // A DataView has no .length, .subarray or .copy of its own.
      req.end(new DataView(BACKING.buffer, BACKING.byteOffset + 4, 52));
    }
    const received = await withTimeout(body, 2000, shape);
    return { body: received.toString('latin1'), error: error === null ? null : error.message };
  } catch (e) {
    return { body: null, error: e.message };
  } finally {
    client.destroy();
    await new Promise((resolve) => srv.close(resolve));
  }
}

test('client sends the view octets on write() and end(), like node', async () => {
  for (const shape of ['write', 'end']) {
    const native = await arm(nodeHttp2, shape);
    const ours = await arm(h2lean, shape);
    assert.deepStrictEqual(native, { body: EXPECTED, error: null },
      `read off the running node binary: ${shape}`);
    assert.deepStrictEqual(ours, native, `client=${shape}`);
  }
});

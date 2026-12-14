// Port of node's `test/parallel/test-http2-pipe-named-pipe.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: an HTTP/2 server listens on a named pipe (a Unix-domain
// socket path), the client uses a custom createConnection to reach that path,
// and a 256 KiB file is piped into the request. The server pipes the stream into
// a file and only responds from the stream's 'end' handler; the written file
// must be exactly as long as the source.
//
// Adaptations: the upstream fixture and `common` helpers are replaced by a
// generated file under the scratch `out/` directory and recorded facts; the
// socket path is created there and removed in the finally block.
// `common.hasCrypto` is not relevant to h2c. Both arms use the same client and
// server scripts, all handles are torn down, and the generated `date` header is
// excluded from the comparison.
//
// Node values pinned (read off the running v26.12.1 binary): server.address()
// is the socket path, pipe() returns the request, the response status is 200
// with an empty body, 'stream:end' precedes the response, and the written file
// is exactly 262144 bytes, matching the source. No errors appear on either
// side; h2lean measured the same facts.
//
// The destination's 'finish' is a disk-write-versus-wire race against the
// response round trip, not a protocol fact: the response arrives first on an
// idle machine, and under a loaded full-suite run the 256 KiB write completed
// first (measured both ways on the same binary). Its position is therefore not
// asserted; that it happens is what the poll below waits for, and
// `sizes.written` is only read from it.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const fs = require('node:fs');
const path = require('node:path');
const net = require('node:net');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { closeServer } = require('../diff-harness');

const SIZE = 256 * 1024;

async function arm(impl) {
  const dir = fs.mkdtempSync(path.join(__dirname, '../../out', 'upstream-named-pipe-'));
  const src = path.join(dir, 'source.bin');
  const dst = path.join(dir, 'written.bin');
  const sock = path.join(dir, 'server.sock');
  fs.writeFileSync(src, Buffer.alloc(SIZE, 'x'));
  const facts = { events: [], errors: [], sizes: {}, pipeReturn: null, addressIsPath: null };
  const server = impl.createServer();
  server.on('error', (err) => facts.errors.push(`server:${err.code || err.message}`));
  server.on('stream', (stream) => {
    facts.events.push('stream');
    const dest = fs.createWriteStream(dst);
    dest.on('finish', () => {
      facts.sizes.written = fs.statSync(dst).size;
    });
    dest.on('error', (err) => facts.errors.push(`dest:${err.code || err.message}`));
    stream.on('end', () => {
      facts.events.push('stream:end');
      stream.respond();
      stream.end();
    });
    stream.on('error', (err) => facts.errors.push(`stream:${err.code || err.message}`));
    stream.pipe(dest);
  });
  let client;
  let fileStream;
  try {
    const address = await new Promise((resolve, reject) => {
      server.listen(sock, () => resolve(server.address()));
      server.once('error', reject);
    });
    facts.addressIsPath = typeof address === 'string';
    client = impl.connect('http://localhost', { createConnection: () => net.connect(sock) });
    client.on('error', (err) => facts.errors.push(`client:${err.code || err.message}`));
    const req = client.request({ ':method': 'POST' });
    req.on('response', (headers) => facts.events.push(`response:${headers[':status']}`));
    req.setEncoding('latin1');
    let body = '';
    req.on('data', (chunk) => {
      body += chunk;
    });
    req.on('end', () => {
      facts.sizes.responseBody = body.length;
      facts.events.push('req:end');
    });
    req.on('error', (err) => facts.errors.push(`req:${err.code || err.message}`));
    await new Promise((resolve) => {
      let done = false;
      const finish = () => {
        if (done) {
          return;
        }
        done = true;
        clearTimeout(timer);
        resolve();
      };
      const timer = setTimeout(() => {
        facts.events.push('HANG');
        finish();
      }, 6000);
      timer.unref();
      req.once('close', () => {
        facts.events.push('req:close');
        finish();
      });
      fileStream = fs.createReadStream(src);
      fileStream.on('end', () => facts.events.push('file:end'));
      fileStream.on('error', (err) => facts.errors.push(`file:${err.code || err.message}`));
      facts.pipeReturn = fileStream.pipe(req) === req;
    });
    // The written size is only final after the destination's 'finish'.
    await new Promise((resolve) => {
      const timer = setTimeout(resolve, 6000);
      timer.unref();
      const poll = setInterval(() => {
        if (facts.sizes.written !== undefined) {
          clearInterval(poll);
          clearTimeout(timer);
          resolve();
        }
      }, 10);
      poll.unref();
    });
    facts.sizes.source = fs.statSync(src).size;
  } finally {
    if (fileStream) {
      fileStream.destroy();
    }
    if (client) {
      client.destroy();
    }
    await closeServer(server);
    fs.rmSync(dir, { recursive: true, force: true });
  }
  return facts;
}

test('upstream pipe over a named pipe: the piped body is written in full', async () => {
  const native = await arm(http2);
  const ours = await arm(h2lean);
  const expected = {
    events: [
      'stream', 'file:end', 'stream:end', 'response:200', 'req:end', 'req:close'
    ],
    errors: [],
    sizes: { source: SIZE, responseBody: 0, written: SIZE },
    pipeReturn: true,
    addressIsPath: true
  };
  assert.deepStrictEqual(native, expected, 'the facts were read off the running node binary');
  assert.deepStrictEqual(ours, expected);
});

// Port of node's `test/parallel/test-http2-zero-length-write.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream's single block: a Readable yields '', 'asdf', '', 'foo', '', 'bar', '' and
// is piped into the client request. The server reads the request body, and only on
// its 'end' event pipes a fresh copy of the same Readable back as the response.
// Both sides must observe 'asdffoobar': empty-string pushes are legal but carry no
// bytes and must not end the stream or disturb the data that follows.
//
// Adaptations: `common`, `common.mustCall`, `common.hasCrypto` and the connection to
// the named host are replaced by `node:test`, recorded facts and the harness helpers
// on a loopback port. The server's body and the client's body are both recorded and
// compared, with a bounded wait for the server side. Every client is destroyed and
// the server closed in `finally`; no `date` header is involved in the comparison.
//
// Node values pinned (read off the running v26.12.1 binary with
// out/probe-upstream-assign-lz.js): client body 'asdffoobar' and server body
// 'asdffoobar'. h2lean matches both.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const { Readable } = require('node:stream');
const h2lean = require('../../index');
const { listen, connect, closeServer } = require('../diff-harness');

function getSrc() {
  const chunks = ['', 'asdf', '', 'foo', '', 'bar', ''];
  return new Readable({
    read() {
      const chunk = chunks.shift();
      if (chunk !== undefined) {
        this.push(chunk);
      } else {
        this.push(null);
      }
    }
  });
}

async function arm(impl) {
  const facts = { serverBody: null };
  const srv = impl.createServer();
  srv.on('error', () => {});
  srv.on('stream', (stream) => {
    let actual = '';
    stream.respond();
    stream.setEncoding('utf8');
    stream.on('data', (chunk) => {
      actual += chunk;
    });
    stream.on('end', () => {
      getSrc().pipe(stream);
      facts.serverBody = actual;
    });
  });
  const port = await listen(srv);
  const client = connect(port);
  try {
    const clientBody = await new Promise((resolve, reject) => {
      let actual = '';
      const req = client.request({ ':method': 'POST' });
      req.on('response', () => {});
      req.setEncoding('utf8');
      req.on('data', (chunk) => {
        actual += chunk;
      });
      req.on('end', () => resolve(actual));
      req.on('error', reject);
      getSrc().pipe(req);
      const timer = setTimeout(() => reject(new Error('bounded wait: client body')), 6000);
      timer.unref();
    });
    if (facts.serverBody === null) {
      await new Promise((resolve) => {
        let settled = false;
        const finish = () => {
          if (settled) {
            return;
          }
          settled = true;
          clearInterval(poll);
          clearTimeout(timer);
          resolve();
        };
        const poll = setInterval(() => {
          if (facts.serverBody !== null) {
            finish();
          }
        }, 5);
        poll.unref();
        const timer = setTimeout(finish, 1500);
        timer.unref();
      });
    }
    return { clientBody, serverBody: facts.serverBody };
  } finally {
    client.destroy();
    await closeServer(srv);
  }
}

test('upstream zero-length-write: empty pushes do not change the body', async () => {
  const native = await arm(http2);
  const ours = await arm(h2lean);
  const expected = { clientBody: 'asdffoobar', serverBody: 'asdffoobar' };
  assert.deepStrictEqual(native, expected,
    'both bodies were read off the running node v26.12.1 binary');
  assert.deepStrictEqual(ours, expected);
});

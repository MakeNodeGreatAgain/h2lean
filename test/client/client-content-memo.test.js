// Client-side content memo for unfrozen request maps: reused maps replay encoded
// bytes while frozen maps stay on the identity-keyed _blocks path. Differential
// arm uses node:http2 v26.15.0.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

function send(client, headers) {
  return new Promise((resolve, reject) => {
    const req = client.request(headers, { endStream: true });
    req.on('response', (h) => resolve(h['x-echo']));
    req.on('error', reject);
    req.resume();
  });
}

test('client memo replays an unfrozen request map and follows mutations', async () => {
  const server = http2.createServer((req, res) => {
    res.stream.respond({ ':status': 200, 'x-echo': req.headers['x-value'] });
    res.stream.end('ok');
  });
  server.on('stream', (s) => s.on('error', () => {}));
  const port = await listen(server);
  const frozen = Object.freeze({ ':path': '/f', 'x-value': 'three' });
  const run = async (impl) => {
    const client = impl === http2
      ? http2.connect(`http://127.0.0.1:${port}`)
      : h2lean.connect(`http://127.0.0.1:${port}`);
    client.on('error', () => {});
    const headers = { ':path': '/', 'x-value': 'one' };
    const out = [];
    try {
      for (let i = 0; i < 4; i++) {
        if (i === 2) {
          headers['x-value'] = 'two';
        }
        out.push(await send(client, headers));
      }
      const frozenOut = [];
      for (let i = 0; i < 4; i++) {
        frozenOut.push(await send(client, frozen));
      }
      assert.deepStrictEqual(frozenOut, ['three', 'three', 'three', 'three']);
      if (impl === h2lean) {
        assert.strictEqual(client._memo.hit, true);
        assert.strictEqual(client._memo.disabled, false);
        assert.ok(client._memo.bytes !== null);
        assert.ok(client._blocks.get(frozen) !== undefined);
        assert.notStrictEqual(client._memo.src, frozen);
      }
      return out;
    } finally {
      client.destroy();
    }
  };
  try {
    const expected = ['one', 'one', 'two', 'two'];
    assert.deepStrictEqual(await run(http2), expected);
    assert.deepStrictEqual(await run(h2lean), expected);
  } finally {
    await closeServer(server);
  }
});

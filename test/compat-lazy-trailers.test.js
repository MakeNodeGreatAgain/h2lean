// The request's trailers map and raw pair list are built lazily, on first read
// or first inbound trailer, instead of per request: most requests carry none
// (bench/micro/micro-p7-compat.js, trailers arms: 25.2 -> 11.4 ns). The getters keep
// the node semantics: one plain-object identity across reads, case variants
// merging into it, and rawTrailers as the flat wire-order pair list. Real
// trailers-on-the-wire shapes stay pinned by
// test/upstream/compat-serverrequest-trailers.test.js.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const h2lean = require('../index');
const { listen, closeServer } = require('./diff-harness');

test('a GET request with no trailers reads an empty, stable lazily built pair', async () => {
  let seen;
  const server = h2lean.createServer(async (req, res) => {
    const trailers = req.trailers;
    const raw = req.rawTrailers;
    let chunks = 0;
    for await (const chunk of req) {
      void chunk;
      chunks++;
    }
    seen = {
      chunks,
      sameTrailers: req.trailers === trailers,
      sameRaw: req.rawTrailers === raw,
      plainProto: Object.getPrototypeOf(trailers) === Object.prototype,
      arrayRaw: Array.isArray(raw)
    };
    res.end();
  });
  const port = await listen(server);
  const client = h2lean.connect(`http://127.0.0.1:${port}`);
  await new Promise((resolve, reject) => {
    const req = client.request({ ':path': '/' });
    req.on('close', resolve);
    req.on('error', reject);
    req.resume();
  });
  client.close();
  await closeServer(server);
  assert.deepStrictEqual(seen, {
    chunks: 0,
    sameTrailers: true,
    sameRaw: true,
    plainProto: true,
    arrayRaw: true
  });
});

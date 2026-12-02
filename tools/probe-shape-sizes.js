// The size distribution the shape cache's hash actually sees: wrap _shapeSlot and
// _shapeSlotPieces on a live h2lean session, drive identical requests from a
// node:http2 client, and histogram the block byte length plus the whole-vs-pieces
// share. The first request of a shape arrives as HPACK literals (large), every
// repeat as indexed field lines (small) -- the repeat size is the shape the
// cache-hit path hashes per request. Cited by OPTIMIZATION.md item 51.
'use strict';
const http2 = require('node:http2');
const { Http2ServerSession } = require('../lib/server/Http2ServerSession.js');
const h2lean = require('../index.js');

const wholeSizes = [];
const pieceSizes = [];
const slot = Http2ServerSession.prototype._shapeSlot;
Http2ServerSession.prototype._shapeSlot = function (block) {
  wholeSizes.push(block.length);
  return slot.call(this, block);
};
const slotPieces = Http2ServerSession.prototype._shapeSlotPieces;
Http2ServerSession.prototype._shapeSlotPieces = function (pieces, from, to) {
  pieceSizes.push(to - from);
  return slotPieces.call(this, pieces, from, to);
};

const server = h2lean.createServer((req, res) => {
  res.end('ok');
});
const N = 2000;
server.listen(0, () => {
  const port = server.address().port;
  const client = http2.connect('http://127.0.0.1:' + port);
  client.on('error', () => {});
  const headers = {
    ':method': 'GET',
    ':path': '/',
    ':scheme': 'http',
    ':authority': '127.0.0.1:' + port,
    'user-agent': 'probe/1',
    'accept': '*/*',
    'x-hop': 'keep-alive'
  };
  const send = () => new Promise((resolve) => {
    const req = client.request(headers);
    req.on('response', () => {});
    req.on('data', () => {});
    req.on('end', resolve);
    req.on('error', resolve);
  });
  (async () => {
    for (let i = 0; i < N; i++) {
      await send();
    }
    client.close();
    server.close(() => {
      const hist = (sizes) => {
        const buckets = new Map();
        for (const s of sizes) {
          const key = s <= 8 ? '1-8' : s <= 12 ? '9-12' : s <= 16 ? '13-16'
            : s <= 24 ? '17-24' : s <= 32 ? '25-32' : s <= 64 ? '33-64'
              : s <= 128 ? '65-128' : '>128';
          buckets.set(key, (buckets.get(key) || 0) + 1);
        }
        return [...buckets.entries()].sort((a, b) => a[0] > b[0] ? 1 : -1)
          .map(([k, v]) => k + ':' + v).join('  ');
      };
      console.log('whole  calls=' + wholeSizes.length + '  ' + hist(wholeSizes));
      console.log('pieces calls=' + pieceSizes.length + '  ' + hist(pieceSizes));
      const uniq = [...new Set(wholeSizes)].sort((a, b) => a - b);
      console.log('distinct whole sizes: ' + uniq.join(', '));
      process.exit(0);
    });
  })().catch(() => process.exit(1));
});

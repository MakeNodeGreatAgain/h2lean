'use strict';
// The per-response cost of the client's eager response-header object: the
// shape-cache hit path still calls neverNames() + _toObject() on every response
// HEADERS (lib/client/Http2ClientSession.js _processBlock -> _toObject), which is the work
// a lazily-built headers object would defer. The build is measured through the
// real Http2ClientSession.prototype._toObject -- the method reads no `this` --
// with the field list a small static response carries, plus the pieces of the
// hit path around it (block hash, cache get, block compare).
//
//   node bench/micro/hdr-object-cost.js
const { Http2ClientSession } = require('../../lib/client/Http2ClientSession');
const { KSensitiveHeaders } = require('../../lib/headers');
const { hashBlock } = require('../../lib/server/Http2ServerSession');

// A small static response: nghttpd's file answer carries :status, date,
// content-type, content-length, last-modified, server -- six lines.
const FIELDS = [
  ':status', '200',
  'content-type', 'text/html',
  'content-length', '32',
  'date', 'Mon, 23 Nov 2026 12:00:00 GMT',
  'last-modified', 'Mon, 23 Nov 2026 11:00:00 GMT',
  'server', 'nghttpd/1.70.0'
];
const COUNT = FIELDS.length;

const toObject = Http2ClientSession.prototype._toObject;
const neverNames = require('../../lib/headers').neverNames;

function bench(name, f, n) {
  for (let i = 0; i < 200000; i++) {
    f();
  }
  const t0 = process.hrtime.bigint();
  let sink = 0;
  for (let i = 0; i < n; i++) {
    sink += f() === undefined ? 0 : 1;
  }
  const ns = Number(process.hrtime.bigint() - t0) / n;
  console.log(`${name.padEnd(46)} ${ns.toFixed(1)} ns/call  (sink ${sink & 1})`);
}

const block = Buffer.alloc(40, 7);
const shapes = new Map();
shapes.set(hashBlock(block), { block, flat: FIELDS.slice(), flags: null });

console.log('--- round 1');
bench('_toObject, 6-field response (the eager build)', () => {
  return toObject(FIELDS, COUNT, neverNames(FIELDS, COUNT, null));
}, 5000000);
bench('neverNames alone (flags null: the loop skipped)', () => {
  return neverNames(FIELDS, COUNT, null);
}, 5000000);
bench('shape-hit lookup: hash + Map.get + block.equals', () => {
  return shapes.get(hashBlock(block)).block.equals(block);
}, 5000000);
console.log('--- round 2');
bench('_toObject, 6-field response (the eager build)', () => {
  return toObject(FIELDS, COUNT, neverNames(FIELDS, COUNT, null));
}, 5000000);
bench('shape-hit lookup: hash + Map.get + block.equals', () => {
  return shapes.get(hashBlock(block)).block.equals(block);
}, 5000000);
// The sensitive-list symbol the build hangs on every object: sanity that the
// prototype method ran against the real module state.
const o = toObject(FIELDS, COUNT, []);
console.log(`object keys ${Object.keys(o).length}, :status ${o[':status']}, sensitive ${Array.isArray(o[KSensitiveHeaders])}`);

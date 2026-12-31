// Shared header-value corpus for the value-validator benches. Values are the shapes a real response
// carries: short tokens, content-types, URLs, etags, dates, high latin1 bytes
// (allowed), HTAB (allowed). The shipped validators are the verify oracle.

'use strict';

const real = require('../../lib/headers');

// VALUE_BAD_RE (lib/headers.js) is the shipped forbidden-byte oracle;
// hasBadValueByte() implements the length-gated hybrid over the same class.
const VALUE_BAD_RE = real.VALUE_BAD_RE;
const VALUE_EDGE_WS_RE = real.VALUE_EDGE_WS_RE;

const VALUES = {
  status: '200',
  ct: 'text/html; charset=utf-8',
  json: 'application/json',
  url: '/api/v1/users/12345?expand=profile&fields=name,email',
  etag: '"33a64df551425fcc59e4d42a148795d9f25f89d4"',
  date: 'Tue, 29 Dec 2026 12:00:00 GMT',
  long: 'a'.repeat(120),
  clean64: 'abcdefghijklmnopqrstuvwxyz0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ-_.',
  high: 'caf\u00e9 na\u00efve r\u00e9sum\u00e9',
  htab: 'a\tb',
  leadws: ' leading',
  trailws: 'trailing ',
  badctl: 'a\u0001b',
  badcr: 'a\rb'
};

// Deterministic fuzz: printable + control + high bytes + surrogates, len 0..80.
function fuzzValues(n) {
  const out = [];
  let seed = 0x9e3779b9;
  const rnd = () => {
    seed ^= seed << 13; seed ^= seed >>> 17; seed ^= seed << 5; seed >>>= 0;
    return seed;
  };
  const pool = [];
  for (let c = 0; c < 160; c++) {
    pool.push(c);
  } // controls + printable + low high
  pool.push(0x7f, 0xe9, 0x20ac, 0xd83d, 0xde00, 0x1f600); // DEL, latin1, euro, surrogate pair
  for (let i = 0; i < n; i++) {
    const len = rnd() % 81;
    let s = '';
    for (let j = 0; j < len; j++) {
      s += String.fromCharCode(pool[rnd() % pool.length]);
    }
    out.push(s);
  }
  return out;
}

module.exports = { VALUES, fuzzValues, VALUE_BAD_RE, VALUE_EDGE_WS_RE, real };

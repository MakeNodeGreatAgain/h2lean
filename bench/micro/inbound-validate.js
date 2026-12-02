// What does one inbound validation step cost, and can a cache of already-validated
// strings beat it? The site is _requestProblem (lib/server/Http2ServerSession.js), which runs per field
// line of every request: pseudo values against TOKEN_RE / SCHEME_RE / AUTHORITY_RE,
// names against HAS_UPPER + NAME_LOWER_RE, content-length against NUM_RE.
//
// bench/header-validate.js measured this trade for the outbound token check (item 7);
// this repeats it for the inbound checks with the strings a real request carries, and
// adds the adversarial shape (a fresh valid string every call) that bounds what the
// cache is allowed to cost. Everything is timed per call, ns, with the result fed into
// a sink so V8 cannot hoist the work out of the loop.
//
//   node bench/micro/inbound-validate.js
'use strict';

const SINK = { n: 0 };

// The regexes and the bound, byte for byte as lib/server/Http2ServerSession.js and lib/headers.js hold them.
const TOKEN_RE = /^[!#$%&'*+\-.^_`|~0-9A-Za-z]+$/;
const SCHEME_RE = /^[A-Za-z][A-Za-z0-9+\-.]*$/;
const NUM_RE = /^[0-9]+$/;
const AUTHORITY_RE = /^[A-Za-z0-9._~%!$&'()*+,;=:@[\]-]+$/;
const NAME_LOWER_RE = /^[!#$%&'*+\-.^_`|~0-9a-z]+$/;
const HAS_UPPER = /[A-Z]/;
const MAX_CACHE = 1024;

// Steady-state shapes: what real requests repeat. A few distinct values each, rotated.
const METHODS = ['GET', 'POST', 'HEAD', 'OPTIONS', 'PUT', 'DELETE'];
const SCHEMES = ['http', 'https'];
const AUTHORITIES = ['localhost:3000', 'example.com', 'api.example.com', 'cdn.example.net:443'];
const LONG_AUTHORITY = 'very-long-subdomain-chain.api.service.example-host-name.internal:8443';
const NAMES = ['content-type', 'accept', 'user-agent', 'host', 'content-length', 'cookie',
  'authorization', 'x-request-id', 'accept-encoding', 'if-none-match'];
const LENGTHS = ['0', '123', '4567', '16384'];

function time(label, iters, fn) {
  for (let i = 0; i < iters / 10; i++) {
    fn(i);
  } // warm up, let JIT settle
  const t0 = process.hrtime.bigint();
  for (let i = 0; i < iters; i++) {
    fn(i);
  }
  const t1 = process.hrtime.bigint();
  console.log(`  ${label.padEnd(44)} ${(Number(t1 - t0) / iters).toFixed(2)} ns`);
}

// ---- pseudo values -------------------------------------------------------------
function benchMethod(iters) {
  console.log(`:method against TOKEN_RE, ${METHODS.length} distinct values, ${iters} calls`);
  const cached = new Set();
  time('regex only (current)', iters, (i) => {
    SINK.n += TOKEN_RE.test(METHODS[i % METHODS.length]) ? 1 : 0;
  });
  time('Set.has', iters, (i) => {
    const v = METHODS[i % METHODS.length];
    if (cached.has(v)) {
      SINK.n++; return;
    }
    if (!TOKEN_RE.test(v)) {
      throw new Error('unreachable');
    }
    if (cached.size < MAX_CACHE) {
      cached.add(v);
    }
    SINK.n++;
  });
  // A method the peer invents once and never repeats pays the cache miss on top of
  // the regex. This is the shape the bound is there for; the miss never becomes a hit.
  const adversarial = (i) => `M${(i % 100000).toString(36)}${(i / 100000) | 0}`;
  const adv = new Set();
  time('Set.has, every value new (bounded)', iters / 10, (i) => {
    const v = adversarial(i);
    if (adv.has(v)) {
      SINK.n++; return;
    }
    if (!TOKEN_RE.test(v)) {
      throw new Error('unreachable');
    }
    if (adv.size < MAX_CACHE) {
      adv.add(v);
    }
    SINK.n++;
  });
  time('regex only, every value new', iters / 10, (i) => {
    SINK.n += TOKEN_RE.test(adversarial(i)) ? 1 : 0;
  });
}

function benchScheme(iters) {
  console.log(`\n:scheme against SCHEME_RE, ${SCHEMES.length} distinct values, ${iters} calls`);
  const cached = new Set();
  time('regex only (current)', iters, (i) => {
    SINK.n += SCHEME_RE.test(SCHEMES[i % SCHEMES.length]) ? 1 : 0;
  });
  time('Set.has', iters, (i) => {
    const v = SCHEMES[i % SCHEMES.length];
    if (cached.has(v)) {
      SINK.n++; return;
    }
    if (!SCHEME_RE.test(v)) {
      throw new Error('unreachable');
    }
    if (cached.size < MAX_CACHE) {
      cached.add(v);
    }
    SINK.n++;
  });
}

function benchAuthority(iters) {
  console.log(`\n:authority / host against AUTHORITY_RE, ${AUTHORITIES.length} distinct`
    + ` values, ${iters} calls`);
  const cached = new Set();
  time('regex only (current)', iters, (i) => {
    SINK.n += AUTHORITY_RE.test(AUTHORITIES[i % AUTHORITIES.length]) ? 1 : 0;
  });
  time('Set.has', iters, (i) => {
    const v = AUTHORITIES[i % AUTHORITIES.length];
    if (cached.has(v)) {
      SINK.n++; return;
    }
    if (!AUTHORITY_RE.test(v)) {
      throw new Error('unreachable');
    }
    if (cached.size < MAX_CACHE) {
      cached.add(v);
    }
    SINK.n++;
  });
  // The regex cost scales with length, the hash lookup does not: one long authority
  // seen on every request is the shape where the gap should be widest.
  const longCache = new Set();
  time('regex only, one long value', iters, () => {
    SINK.n += AUTHORITY_RE.test(LONG_AUTHORITY) ? 1 : 0;
  });
  time('Set.has, one long value', iters, () => {
    if (longCache.has(LONG_AUTHORITY)) {
      SINK.n++; return;
    }
    if (!AUTHORITY_RE.test(LONG_AUTHORITY)) {
      throw new Error('unreachable');
    }
    longCache.add(LONG_AUTHORITY);
    SINK.n++;
  });
}

// ---- field names ---------------------------------------------------------------
// The call site runs HAS_UPPER first and only reaches NAME_LOWER_RE when it passed,
// so the regex arm pays both tests for a clean name; the cache arm pays one lookup.
function benchName(iters) {
  console.log(`\nfield name against HAS_UPPER + NAME_LOWER_RE, ${NAMES.length} distinct`
    + ` names, ${iters} calls`);
  const cached = new Set();
  time('regexes only (current)', iters, (i) => {
    const n = NAMES[i % NAMES.length];
    if (HAS_UPPER.test(n)) {
      SINK.n += 2; return;
    }
    if (!NAME_LOWER_RE.test(n)) {
      SINK.n += 3; return;
    }
    SINK.n++;
  });
  time('Set.has', iters, (i) => {
    const n = NAMES[i % NAMES.length];
    if (cached.has(n)) {
      SINK.n++; return;
    }
    if (HAS_UPPER.test(n)) {
      SINK.n += 2; return;
    }
    if (!NAME_LOWER_RE.test(n)) {
      SINK.n += 3; return;
    }
    if (cached.size < MAX_CACHE) {
      cached.add(n);
    }
    SINK.n++;
  });
  const adversarial = (i) => `x-${(i % 100000).toString(36)}${(i / 100000) | 0}`;
  const adv = new Set();
  time('Set.has, every name new (bounded)', iters / 10, (i) => {
    const n = adversarial(i);
    if (adv.has(n)) {
      SINK.n++; return;
    }
    if (HAS_UPPER.test(n)) {
      SINK.n += 2; return;
    }
    if (!NAME_LOWER_RE.test(n)) {
      SINK.n += 3; return;
    }
    if (adv.size < MAX_CACHE) {
      adv.add(n);
    }
    SINK.n++;
  });
  time('regexes only, every name new', iters / 10, (i) => {
    const n = adversarial(i);
    if (HAS_UPPER.test(n)) {
      SINK.n += 2; return;
    }
    if (!NAME_LOWER_RE.test(n)) {
      SINK.n += 3; return;
    }
    SINK.n++;
  });
}

// ---- content-length ------------------------------------------------------------
function benchLength(iters) {
  console.log(`\ncontent-length against NUM_RE, ${iters} calls`);
  const cached = new Set();
  time('regex only, steady repeated sizes', iters, (i) => {
    SINK.n += NUM_RE.test(LENGTHS[i % LENGTHS.length]) ? 1 : 0;
  });
  time('Set.has, steady repeated sizes', iters, (i) => {
    const v = LENGTHS[i % LENGTHS.length];
    if (cached.has(v)) {
      SINK.n++; return;
    }
    if (!NUM_RE.test(v)) {
      throw new Error('unreachable');
    }
    if (cached.size < MAX_CACHE) {
      cached.add(v);
    }
    SINK.n++;
  });
  // The realistic shape of a content-diverse server: every response has its own
  // size, so the value is new on almost every request. A cache then costs the hash
  // miss on top of the regex forever, and its 1024 entries are spent on sizes that
  // will not recur -- which is why content-length is not cached in lib/server/Http2ServerSession.js.
  const rotating = (i) => (i % 100000).toString();
  const rot = new Set();
  time('Set.has, every size new (bounded)', iters / 10, (i) => {
    const v = rotating(i);
    if (rot.has(v)) {
      SINK.n++; return;
    }
    if (!NUM_RE.test(v)) {
      throw new Error('unreachable');
    }
    if (rot.size < MAX_CACHE) {
      rot.add(v);
    }
    SINK.n++;
  });
  time('regex only, every size new', iters / 10, (i) => {
    SINK.n += NUM_RE.test(rotating(i)) ? 1 : 0;
  });
}

// ---- the whole request ---------------------------------------------------------
// The per-request marginal: one GET with the ten steady names above, every step
// _requestProblem actually takes on the clean path, regex arms versus cached arms.
// This is the number the decision needs, not the per-step ones.
function benchRequestWalk(iters) {
  console.log(`\none request walk: method + scheme + authority + ${NAMES.length} names`
    + `, ${iters} calls`);
  const methodCache = new Set();
  const schemeCache = new Set();
  const authCache = new Set();
  const nameCache = new Set();

  time('regexes only (current)', iters, (i) => {
    let n = 0;
    if (!TOKEN_RE.test(METHODS[i % METHODS.length])) {
      n += 100;
    }
    if (!SCHEME_RE.test(SCHEMES[i % SCHEMES.length])) {
      n += 100;
    }
    if (!AUTHORITY_RE.test(AUTHORITIES[i % AUTHORITIES.length])) {
      n += 100;
    }
    for (let j = 0; j < NAMES.length; j++) {
      const name = NAMES[j];
      if (!HAS_UPPER.test(name) && NAME_LOWER_RE.test(name)) {
        n++;
      }
    }
    if (!NUM_RE.test(LENGTHS[i % LENGTHS.length])) {
      n += 100;
    }
    SINK.n += n;
  });
  time('Set.has for each step', iters, (i) => {
    let n = 0;
    const m = METHODS[i % METHODS.length];
    if (methodCache.has(m) ||
        (TOKEN_RE.test(m) && methodCache.size < MAX_CACHE && methodCache.add(m))) {
      n++;
    }
    const s = SCHEMES[i % SCHEMES.length];
    if (schemeCache.has(s) ||
        (SCHEME_RE.test(s) && schemeCache.size < MAX_CACHE && schemeCache.add(s))) {
      n++;
    }
    const a = AUTHORITIES[i % AUTHORITIES.length];
    if (authCache.has(a) ||
        (AUTHORITY_RE.test(a) && authCache.size < MAX_CACHE && authCache.add(a))) {
      n++;
    }
    for (let j = 0; j < NAMES.length; j++) {
      const name = NAMES[j];
      if (nameCache.has(name) || (!HAS_UPPER.test(name) && NAME_LOWER_RE.test(name) &&
          nameCache.size < MAX_CACHE && nameCache.add(name))) {
        n++;
      }
    }
    // content-length is NOT cached on the proposed arm either: see benchLength.
    if (NUM_RE.test(LENGTHS[i % LENGTHS.length])) {
      n++;
    }
    SINK.n += n;
  });
}

const ITERS = 2_000_000;
benchMethod(ITERS);
benchScheme(ITERS);
benchAuthority(ITERS);
benchName(ITERS);
benchLength(ITERS);
benchRequestWalk(ITERS);
console.log(`\n(sink ${SINK.n})`);

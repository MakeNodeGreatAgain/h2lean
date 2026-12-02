'use strict';
// Can building the header object be cheaper than the one-pass _toObject? The
// idea: create the object with every key pre-declared first
// (`o[name] = null`), then fill it in a second pass -- a store to an existing
// property is cheaper in V8 than the transition lookup a first write does.
// The fill pass needs a placeholder marker, so the first-write test becomes
// `have === null` (field values are strings, and :status is a number, so null
// is never a real value).
//
// The builder below mirrors _toObject (lib/server/Http2ServerSession.js) line for line except
// for the pre-pass and that marker; the incumbent arm calls the real
// Http2ClientSession.prototype._toObject. Field lists: the 6-field static
// response (ties to hdr-object-cost.js / OPTIMIZATION.md item 50), a typical
// 8-field GET request, and a 10-field POST with a repeated cookie line to
// exercise the merge branches.
//
//   node bench/micro/hdr-object-preshape.js
const { Http2ClientSession } = require('../../lib/client/Http2ClientSession');
const { nullProto, SINGLE_VALUE_FIELDS, KSensitiveHeaders } = require('../../lib/headers');

const RESP6 = [
  ':status', '200',
  'content-type', 'text/html',
  'content-length', '32',
  'date', 'Mon, 23 Nov 2026 12:00:00 GMT',
  'last-modified', 'Mon, 23 Nov 2026 11:00:00 GMT',
  'server', 'nghttpd/1.70.0'
];

const GET8 = [
  ':method', 'GET',
  ':scheme', 'https',
  ':authority', 'example.com',
  ':path', '/index.html',
  'user-agent', 'Mozilla/5.0 (X11; Linux x86_64) Firefox/140.0',
  'accept', 'text/html,application/xhtml+xml',
  'accept-language', 'en-US,en;q=0.9',
  'cookie', 'session=abc123'
];

// two cookie lines: the first fills, the second takes the `${have}; ${value}` branch
const POST10 = [
  ':method', 'POST',
  ':scheme', 'https',
  ':authority', 'api.example.com',
  ':path', '/v1/submit',
  'content-type', 'application/json',
  'content-length', '1234',
  'cookie', 'a=1',
  'cookie', 'b=2',
  'x-request-id', 'e4f9a1c2-7b3d-4e5f-8a9b-0c1d2e3f4a5b'
];

const toObject = Http2ClientSession.prototype._toObject;

// The candidate: pre-declare every key, then fill. Placeholder null doubles as
// the "first write" marker.
function preshape(fields, count, sensitive) {
  const o = nullProto();
  o[KSensitiveHeaders] = sensitive;
  for (let i = 0; i < count; i += 2) {
    o[fields[i]] = null;
  }
  for (let i = 0; i < count; i += 2) {
    const name = fields[i];
    let value = fields[i + 1];
    if (name === ':status') {
      value = value | 0;
    }
    const have = o[name];
    if (have === null) {
      o[name] = name === 'set-cookie' ? [value] : value;
    } else if (name === 'cookie') {
      o[name] = `${have}; ${value}`;
    } else if (name === 'set-cookie') {
      have.push(value);
    } else if (SINGLE_VALUE_FIELDS.has(name)) {
      // node keeps the first copy and ignores the rest -- see SINGLE_VALUE_FIELDS
      // for why joining here would hand the application a smuggled value.
    } else {
      o[name] = `${have}, ${value}`;
    }
  }
  return o;
}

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

// Both builders must agree on values, key order and the sensitive list.
function check(list) {
  const count = list.length;
  const a = toObject(list, count, ['x-a']);
  const b = preshape(list, count, ['x-a']);
  const ja = JSON.stringify(a);
  const jb = JSON.stringify(b);
  if (ja !== jb) {
    console.log(`MISMATCH values on ${count}-field list:\n  one-pass  ${ja}\n  two-pass  ${jb}`);
    return false;
  }
  if (Object.keys(a).join() !== Object.keys(b).join()) {
    console.log(`MISMATCH key order on ${count}-field list`);
    return false;
  }
  if (a[KSensitiveHeaders].join() !== b[KSensitiveHeaders].join()) {
    console.log(`MISMATCH sensitive list on ${count}-field list`);
    return false;
  }
  return true;
}

let ok = true;
for (const list of [RESP6, GET8, POST10]) {
  ok = check(list) && ok;
}
console.log(ok ? 'builders agree on all lists\n' : 'BUILDERS DISAGREE\n');

const CASES = [
  ['6-field response', RESP6],
  ['8-field GET request', GET8],
  ['10-field POST, repeated cookie', POST10]
];

// ABBA: two rounds in one arm order, two in the other.
for (let round = 1; round <= 4; round++) {
  console.log(`--- round ${round} (${round % 2 ? 'one-pass first' : 'two-pass first'})`);
  for (const [label, list] of CASES) {
    const count = list.length;
    const arms = round % 2
      ? [['one-pass _toObject', () => toObject(list, count, [])],
        ['two-pass pre-shape', () => preshape(list, count, [])]]
      : [['two-pass pre-shape', () => preshape(list, count, [])],
        ['one-pass _toObject', () => toObject(list, count, [])]];
    for (const [name, f] of arms) {
      bench(`${name}, ${label}`, f, 5000000);
    }
  }
}

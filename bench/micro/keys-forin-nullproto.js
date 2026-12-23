// Three null-prototype map enumerations/allocation sites, compared with an
// identical call shape: the alternate arm is generated from the real function
// source with only the one line under test replaced. A is the shipped form,
// B is the alternate; per case the ABBA order is A B B A.
//
//   node bench/micro/keys-forin-nullproto.js
//   node bench/micro/keys-forin-nullproto.js --verify
//
// Parent runs ABBA rounds in fresh child processes (A B B A per round), then
// reports the median with min..max for each arm. Every result lands in a sink
// that is read after the timed loop so the work cannot be eliminated.
'use strict';

const { execFileSync } = require('node:child_process');
const assert = require('node:assert/strict');
const { Http2ServerResponse } = require('../../lib/server/compat');
const { submissionValues, buildSubmission } = require('../../lib/Http2Session');
const { nullProto } = require('../../lib/headers');

const desc = Object.getOwnPropertyDescriptor(Http2ServerResponse.prototype, 'getHeaders');
const namesDesc = Object.getOwnPropertyDescriptor(Http2ServerResponse.prototype, 'getHeaderNames');
const armed = (src, from, to) => {
  assert.ok(src.includes(from), 'missing replacement anchor');
  return src.replace(from, to);
};

// A/B arms: getter source with only the enumeration changed.
globalThis.nullProto = nullProto;
const asFunction = (src) => new Function(
  `return (${src.replace(/^(\w+)\(\) \{/, 'function $1() {')});`)();

const getterShipped = asFunction(desc.value.toString());
const getterKeys = asFunction(armed(desc.value.toString(),
  'for (const key in source)',
  'for (const key of Object.keys(source))'));

const namesShipped = asFunction(namesDesc.value.toString());
const namesForIn = asFunction(armed(namesDesc.value.toString(),
  'return Object.keys(this._headers);',
  'const out = []; for (const key in this._headers) out.push(key); return out;'));

const valuesShipped = submissionValues;
const valuesNull = new Function('ID_BY_SETTING',
  `return (${armed(submissionValues.toString(),
    'const values = {};',
    'const values = Object.setPrototypeOf({}, null);')});`)(require('../../lib/Http2Session').ID_BY_SETTING);

const FIELDS = [
  'content-type', 'text/plain; charset=utf-8',
  'cache-control', 'no-cache, no-store',
  'server', 'h2lean',
  'x-request-id', '9f2c1d4e01ab23cd',
  'x-trace', '0123456789abcdef0123456789abcdef',
  'access-control-allow-origin', '*',
  'vary', 'accept-encoding'
];
const map = nullProto();
for (let i = 0; i < FIELDS.length; i += 2) {
  map[FIELDS[i]] = FIELDS[i + 1];
}
const receiver = { _headers: map };

const SETTINGS = [
  { headerTableSize: 4096, enablePush: false, initialWindowSize: 65535,
    maxFrameSize: 16384, maxConcurrentStreams: 100,
    maxHeaderListSize: 65535, enableConnectProtocol: false },
  { maxConcurrentStreams: 1000, maxHeaderListSize: 16384 },
  {}
];

const CASES = {
  getHeaders: {
    A: () => getterShipped.call(receiver),
    B: () => getterKeys.call(receiver),
    N: 600000
  },
  getHeaderNames: {
    A: () => namesShipped.call(receiver),
    B: () => namesForIn.call(receiver),
    N: 1000000
  },
  submissionValues: {
    A: () => buildSubmission(valuesShipped(SETTINGS[0]), undefined),
    B: () => buildSubmission(valuesNull(SETTINGS[0]), undefined),
    N: 200000
  }
};

function verify() {
  const aHead = getterShipped.call(receiver);
  const bHead = getterKeys.call(receiver);
  assert.deepEqual(aHead, bHead);
  assert.equal(Object.getPrototypeOf(aHead), null);
  assert.equal(Object.getPrototypeOf(bHead), null);

  const aNames = namesShipped.call(receiver);
  const bNames = namesForIn.call(receiver);
  assert.deepEqual(aNames, bNames);
  assert.deepEqual(aNames, Object.keys(map));

  for (let i = 0; i < SETTINGS.length; i++) {
    const a = buildSubmission(valuesShipped(SETTINGS[i]), undefined);
    const b = buildSubmission(valuesNull(SETTINGS[i]), undefined);
    assert.deepEqual(a.ackValues, b.ackValues);
    assert.deepEqual(a.rest, b.rest);
    assert.ok(a.body.equals(b.body));
    assert.equal(Object.getPrototypeOf(valuesNull(SETTINGS[i])), null);
  }
  console.log('verify: all arms produce identical outputs');
}

function measure(arm, name) {
  const fn = CASES[name][arm];
  let sink = null;
  for (let i = 0; i < 50000; i++) {
    sink = fn(i);
  }
  const t0 = process.hrtime.bigint();
  for (let i = 0; i < CASES[name].N; i++) {
    sink = fn(i);
  }
  const t1 = process.hrtime.bigint();
  const ns = Number(t1 - t0) / CASES[name].N;
  // Read the last result so the call cannot be hoisted or dropped.
  const size = sink && (sink.body ? sink.body.length :
    Array.isArray(sink) ? sink.length : Object.keys(sink).length);
  process.stdout.write(`${ns.toFixed(2)} ${size}\n`);
}

const med = (a) => a.slice().sort((x, y) => x - y)[Math.floor(a.length / 2)];

if (process.argv[2] === '--verify') {
  verify();
} else if (process.argv[2] === '--arm') {
  measure(process.argv[3], process.argv[4]);
} else {
  verify();
  const rounds = 6;
  for (const name of Object.keys(CASES)) {
    const A = [];
    const B = [];
    for (let r = 0; r < rounds; r++) {
      const order = ['A', 'B', 'B', 'A'];
      const sizes = new Set();
      const vals = [];
      for (const arm of order) {
        const out = execFileSync(process.execPath,
          [__filename, '--arm', arm, name], { encoding: 'utf8' }).trim().split(' ');
        sizes.add(out[1]);
        const ns = Number(out[0]);
        vals.push(ns.toFixed(2));
        (arm === 'A' ? A : B).push(ns);
      }
      assert.equal(sizes.size, 1, `${name} arms produced different sink sizes`);
      console.log(`${name.padEnd(18)} round ${r + 1}: ${vals.join('  ')}`);
    }
    const fmt = (a) => `${med(a).toFixed(2)} ns [${Math.min(...a).toFixed(2)}..${Math.max(...a).toFixed(2)}]`;
    const d = ((med(B) - med(A)) / med(A)) * 100;
    console.log(`${name.padEnd(18)} shipped ${fmt(A)}   candidate ${fmt(B)}   ${d.toFixed(1)}%`);
  }
}

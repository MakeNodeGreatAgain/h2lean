'use strict';
// Isolated cost of the plain-'stream' request header object (audit M1, item 49
// continuation). The accept path builds _toObject for every request that has a
// 'stream' listener, even when the handler never reads a header. Both arms here
// run the real Http2Session.prototype._toObject and the same four-field scan
// the accept path needs for :method/:path/content-length; only the delivery of
// the event argument differs.
//
//   a) eager build, listener reads no header
//   b) eager build, listener reads one header
//   c) lazy proxy, listener reads no header
//   d) lazy proxy, listener reads one header
//   e) lazy accessors, listener reads no header
//   f) lazy accessors, listener reads one header
//
// ABBA x ROUNDS, one process, GC=1. ns/call per block; medians and spread are
// printed at the end. The read arms read ':path' -- the same property a router
// that does look at headers would touch first.
const { Http2Session } = require('../../lib/Http2Session');
const { KSensitiveHeaders, neverNames } = require('../../lib/headers');

const FIELDS = [
  ':method', 'GET',
  ':scheme', 'http',
  ':path', '/abc/def?x=1',
  ':authority', 'localhost:8470',
  'accept', '*/*',
  'user-agent', 'nghttp2/1.64.0'
];
const COUNT = FIELDS.length;
const SENS = neverNames(FIELDS, COUNT, null);
const toObject = Http2Session.prototype._toObject;

let sink = 0;
function scan(fields) {
  let method;
  let path;
  let promised;
  for (let i = 0; i < fields.length; i += 2) {
    const name = fields[i];
    if (name === ':method') {
      method = fields[i + 1];
    } else if (name === ':path') {
      path = fields[i + 1];
    } else if (name === 'content-length' && promised === undefined) {
      promised = fields[i + 1];
    }
  }
  return [method, path, promised];
}

// The prototype lazy shape: a Proxy over an empty null-prototype target whose
// traps forward to the real _toObject object, built on the first observable
// operation. No property is copied: the target stays empty so every trap is
// free to report the built object's own keys, values and descriptors. State is
// held on the target under a private symbol; ownKeys hides it. The traps mirror
// lib/server/Http2ServerSession.js, including the freeze/seal path, so the read
// arms pay what the shipped shape pays.
const STATE = Symbol('lazy headers state');
const frozenBuilt = new WeakMap();
const handler = {
  get(target, key) {
    return build(target)[key];
  },
  set(target, key, value) {
    return Reflect.set(build(target), key, value);
  },
  has(target, key) {
    return Reflect.has(build(target), key);
  },
  ownKeys(target) {
    return Reflect.ownKeys(build(target));
  },
  getOwnPropertyDescriptor(target, key) {
    return Reflect.getOwnPropertyDescriptor(build(target), key);
  },
  deleteProperty(target, key) {
    return Reflect.deleteProperty(build(target), key);
  },
  defineProperty(target, key, desc) {
    const built = build(target);
    const ok = Reflect.defineProperty(built, key, desc);
    if (ok && desc.configurable === false) {
      Object.defineProperty(target, key, Object.getOwnPropertyDescriptor(built, key));
    }
    return ok;
  },
  getPrototypeOf(target) {
    return Reflect.getPrototypeOf(build(target));
  },
  setPrototypeOf(target, proto) {
    Reflect.setPrototypeOf(build(target), proto);
    return Reflect.setPrototypeOf(target, proto);
  },
  preventExtensions(target) {
    const built = build(target);
    frozenBuilt.set(target, built);
    delete target[STATE];
    Reflect.preventExtensions(built);
    for (const key of Reflect.ownKeys(built)) {
      Object.defineProperty(target, key, Object.getOwnPropertyDescriptor(built, key));
    }
    return Reflect.preventExtensions(target);
  },
  isExtensible(target) {
    return Reflect.isExtensible(target);
  }
};
function build(target) {
  const s = target[STATE];
  if (s === undefined) {
    return frozenBuilt.get(target);
  }
  return s.built === undefined
    ? (s.built = toObject(s.fields, s.count, s.sensitive)) : s.built;
}
function makeProxy(fields, count, sensitive) {
  const target = Object.create(null);
  target[STATE] = { fields, count, sensitive, built: undefined };
  return new Proxy(target, handler);
}

// The alternative lazy shape: a null-prototype object with one getter per field
// name, cached across requests. The first read replaces every accessor with the
// data properties _toObject would have built; afterwards reads are plain loads.
const states = new WeakMap();
const getters = new Map();
const setters = new Map();
function getterFor(name) {
  let fn = getters.get(name);
  if (fn === undefined) {
    fn = function () {
      materialize(this);
      return this[name];
    };
    getters.set(name, fn);
  }
  return fn;
}
function setterFor(name) {
  let fn = setters.get(name);
  if (fn === undefined) {
    fn = function (value) {
      materialize(this);
      this[name] = value;
    };
    setters.set(name, fn);
  }
  return fn;
}
function materialize(o) {
  const state = states.get(o);
  if (state.filled) {
    return;
  }
  state.filled = true;
  const built = toObject(state.fields, state.count, state.sensitive);
  for (const key of Reflect.ownKeys(built)) {
    Object.defineProperty(o, key, Object.getOwnPropertyDescriptor(built, key));
  }
}
function makeAccessors(fields, count, sensitive) {
  const o = Object.create(null);
  states.set(o, { fields, count, sensitive, filled: false });
  for (let i = 0; i < count; i += 2) {
    Object.defineProperty(o, fields[i], {
      get: getterFor(fields[i]), set: setterFor(fields[i]),
      enumerable: true, configurable: true
    });
  }
  return o;
}

function eagerNoRead() {
  const h = toObject(FIELDS, COUNT, SENS);
  sink += h[':method'] === 'GET' ? 0 : 1;
  return h;
}
function eagerRead() {
  const h = toObject(FIELDS, COUNT, SENS);
  sink += h[':path'] === '/abc/def?x=1' ? 0 : 1;
  return h;
}
function proxyNoRead() {
  const h = makeProxy(FIELDS, COUNT, SENS);
  const s = scan(FIELDS);
  sink += s[0] === 'GET' ? 0 : 1;
  return h;
}
function proxyRead() {
  const h = makeProxy(FIELDS, COUNT, SENS);
  const s = scan(FIELDS);
  sink += h[':path'] === s[1] ? 0 : 1;
  return h;
}
function accessorsNoRead() {
  const h = makeAccessors(FIELDS, COUNT, SENS);
  const s = scan(FIELDS);
  sink += s[0] === 'GET' ? 0 : 1;
  return h;
}
function accessorsRead() {
  const h = makeAccessors(FIELDS, COUNT, SENS);
  const s = scan(FIELDS);
  sink += h[':path'] === s[1] ? 0 : 1;
  return h;
}

const ARMS = [
  ['a eager no-read', eagerNoRead], ['b eager read', eagerRead],
  ['c proxy no-read', proxyNoRead], ['d proxy read', proxyRead],
  ['e accessors no-read', accessorsNoRead], ['f accessors read', accessorsRead]
];
const N = Number(process.env.N || 2000000);
const ROUNDS = Number(process.env.ROUNDS || 4);

function measure(fn) {
  for (let i = 0; i < 200000; i++) {
    fn();
  }
  const t0 = process.hrtime.bigint();
  for (let i = 0; i < N; i++) {
    fn();
  }
  return Number(process.hrtime.bigint() - t0) / N;
}

// Surface check before timing: every arm must produce the same visible object.
function view(o) {
  return {
    keys: Object.keys(o), proto: Object.getPrototypeOf(o),
    values: Object.keys(o).map((k) => o[k]),
    sensitive: o[KSensitiveHeaders],
    desc: Object.getOwnPropertyDescriptor(o, ':path')
  };
}
const views = ARMS.map(([name, fn]) => {
  const o = fn();
  return [name, view(o)];
});
const reference = JSON.stringify(views[0][1].values);
for (const [name, v] of views) {
  if (JSON.stringify(v.values) !== reference ||
      v.proto !== null || v.keys.length !== COUNT / 2 || !Array.isArray(v.sensitive)) {
    console.error(name, JSON.stringify(v.values) === reference, v.proto === null, v.keys.length, COUNT / 2, Array.isArray(v.sensitive));
    throw new Error(`surface mismatch: ${name}`);
  }
  if (v.desc.get !== undefined) {
    throw new Error(`lazy object not materialized on read: ${name}`);
  }
}

const samples = new Map(ARMS.map(([name]) => [name, []]));
for (let r = 0; r < ROUNDS; r++) {
  const order = r % 2 === 0 ? ARMS : ARMS.slice().reverse();
  for (const [name, fn] of order) {
    const ns = measure(fn);
    samples.get(name).push(ns);
    console.log(`round ${r + 1} ${name.padEnd(22)} ${ns.toFixed(1)} ns/call`);
  }
}
function median(a) {
  const b = a.slice().sort((x, y) => x - y);
  return b.length % 2 ? b[b.length >> 1] : (b[b.length / 2 - 1] + b[b.length / 2]) / 2;
}
console.log('--- median / min / max');
for (const [name] of ARMS) {
  const a = samples.get(name);
  console.log(`${name.padEnd(22)} ${median(a).toFixed(1)} / ${Math.min(...a).toFixed(1)} / ${Math.max(...a).toFixed(1)} ns/call`);
}
console.log(`sink ${sink & 1}`);

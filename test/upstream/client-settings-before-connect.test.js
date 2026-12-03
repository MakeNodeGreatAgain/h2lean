// Port of node's `test/parallel/test-http2-client-settings-before-connect.js` at nodejs/node SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream's scenario: in the server's listen callback, a client is connected and settings()
// is called before the socket connects. Seventeen invalid named settings, three invalid
// customSettings bags and four invalid callbacks must throw synchronously; one valid call
// naming a custom id must be submitted. The server session then sees two 'remoteSettings'
// events (the initial one
// and the explicit one), one stream is served, and the request closes.
//
// Adaptations: common.mustCall/mustNotCall become recorded counts and a bounded close promise;
// common.invalidArgTypeHelper is replaced by the exact message read off the running binary. The
// same script runs over all four server/client pairs. The 'remoteSettings' snapshots are compared
// without their customSettings key: a node server reports the raw custom id submitted by an
// h2lean client there, while an h2lean server does not surface it. That pre-existing difference
// is outside this scenario; the named settings and the event count are compared in full.
//
// Node values pinned (running v26.12.1): client.connecting is true while the calls are made;
// the 26 verdict strings below; two remoteSettings events whose second snapshot differs from
// the first only by maxFrameSize 16384 -> 1234567; response :status 200; one server stream.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const nodeHttp2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

function withTimeout(promise, ms, label) {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error(`timeout: ${label}`)), ms);
    timer.unref();
    promise.then(resolve, reject);
  });
}

function once(emitter, name) {
  return new Promise((resolve) => emitter.once(name, resolve));
}

const shape = (fn) => {
  try {
    return `ok ${typeof fn()}`;
  } catch (err) {
    return `${err.constructor.name} ${err.code || ''} "${err.message}" actual=${err.actual}`
      + ` min=${err.min} max=${err.max}`;
  }
};

const INVALID = [
  ['headerTableSize -1', { headerTableSize: -1 }],
  ['headerTableSize 2^32', { headerTableSize: 2 ** 32 }],
  ['initialWindowSize -1', { initialWindowSize: -1 }],
  ['initialWindowSize 2^32', { initialWindowSize: 2 ** 32 }],
  ['maxFrameSize 1', { maxFrameSize: 1 }],
  ['maxFrameSize 2^24', { maxFrameSize: 2 ** 24 }],
  ['maxConcurrentStreams -1', { maxConcurrentStreams: -1 }],
  ['maxConcurrentStreams 2^32', { maxConcurrentStreams: 2 ** 32 }],
  ['maxHeaderListSize -1', { maxHeaderListSize: -1 }],
  ['maxHeaderListSize 2^32', { maxHeaderListSize: 2 ** 32 }],
  ['maxHeaderSize -1', { maxHeaderSize: -1 }],
  ['maxHeaderSize 2^32', { maxHeaderSize: 2 ** 32 }],
  ['enablePush a', { enablePush: 'a' }],
  ['enablePush 1', { enablePush: 1 }],
  ['enablePush 0', { enablePush: 0 }],
  ['enablePush null', { enablePush: null }],
  ['enablePush {}', { enablePush: {} }],
  ['11 customs', { customSettings: {
    0x11: 5, 0x12: 5, 0x13: 5, 0x14: 5, 0x15: 5,
    0x16: 5, 0x17: 5, 0x18: 5, 0x19: 5, 0x1A: 5, 0x1B: 5
  } }],
  ['id 0x10000', { customSettings: { 0x10000: 5 } }],
  ['val 2^32', { customSettings: { 0x55: 0x100000000 } }],
  ['val -1', { customSettings: { 0x55: -1 } }]
];

const INVALID_CALLBACKS = [
  ['cb 1', 1], ['cb true', true], ['cb {}', {}], ['cb []', []]
];

const VALID = { maxFrameSize: 1234567, customSettings: { 0xbf: 12 } };

const NODE_VERDICTS = [
  'headerTableSize -1 RangeError ERR_HTTP2_INVALID_SETTING_VALUE "Invalid value for setting "headerTableSize": -1" actual=-1 min=0 max=4294967295',
  'headerTableSize 2^32 RangeError ERR_HTTP2_INVALID_SETTING_VALUE "Invalid value for setting "headerTableSize": 4294967296" actual=4294967296 min=0 max=4294967295',
  'initialWindowSize -1 RangeError ERR_HTTP2_INVALID_SETTING_VALUE "Invalid value for setting "initialWindowSize": -1" actual=-1 min=0 max=2147483647',
  'initialWindowSize 2^32 RangeError ERR_HTTP2_INVALID_SETTING_VALUE "Invalid value for setting "initialWindowSize": 4294967296" actual=4294967296 min=0 max=2147483647',
  'maxFrameSize 1 RangeError ERR_HTTP2_INVALID_SETTING_VALUE "Invalid value for setting "maxFrameSize": 1" actual=1 min=16384 max=16777215',
  'maxFrameSize 2^24 RangeError ERR_HTTP2_INVALID_SETTING_VALUE "Invalid value for setting "maxFrameSize": 16777216" actual=16777216 min=16384 max=16777215',
  'maxConcurrentStreams -1 RangeError ERR_HTTP2_INVALID_SETTING_VALUE "Invalid value for setting "maxConcurrentStreams": -1" actual=-1 min=0 max=4294967295',
  'maxConcurrentStreams 2^32 RangeError ERR_HTTP2_INVALID_SETTING_VALUE "Invalid value for setting "maxConcurrentStreams": 4294967296" actual=4294967296 min=0 max=4294967295',
  'maxHeaderListSize -1 RangeError ERR_HTTP2_INVALID_SETTING_VALUE "Invalid value for setting "maxHeaderListSize": -1" actual=-1 min=0 max=4294967295',
  'maxHeaderListSize 2^32 RangeError ERR_HTTP2_INVALID_SETTING_VALUE "Invalid value for setting "maxHeaderListSize": 4294967296" actual=4294967296 min=0 max=4294967295',
  'maxHeaderSize -1 RangeError ERR_HTTP2_INVALID_SETTING_VALUE "Invalid value for setting "maxHeaderSize": -1" actual=-1 min=0 max=4294967295',
  'maxHeaderSize 2^32 RangeError ERR_HTTP2_INVALID_SETTING_VALUE "Invalid value for setting "maxHeaderSize": 4294967296" actual=4294967296 min=0 max=4294967295',
  'enablePush a TypeError ERR_HTTP2_INVALID_SETTING_VALUE "Invalid value for setting "enablePush": a" actual=a min=undefined max=undefined',
  'enablePush 1 TypeError ERR_HTTP2_INVALID_SETTING_VALUE "Invalid value for setting "enablePush": 1" actual=1 min=undefined max=undefined',
  'enablePush 0 TypeError ERR_HTTP2_INVALID_SETTING_VALUE "Invalid value for setting "enablePush": 0" actual=0 min=undefined max=undefined',
  'enablePush null TypeError ERR_HTTP2_INVALID_SETTING_VALUE "Invalid value for setting "enablePush": null" actual=null min=undefined max=undefined',
  'enablePush {} TypeError ERR_HTTP2_INVALID_SETTING_VALUE "Invalid value for setting "enablePush": [object Object]" actual=[object Object] min=undefined max=undefined',
  '11 customs Error ERR_HTTP2_TOO_MANY_CUSTOM_SETTINGS "Number of custom settings exceeds MAX_ADDITIONAL_SETTINGS" actual=undefined min=undefined max=undefined',
  'id 0x10000 RangeError ERR_HTTP2_INVALID_SETTING_VALUE "Invalid value for setting "customSettings:id": 65536" actual=65536 min=0 max=65535',
  'val 2^32 RangeError ERR_HTTP2_INVALID_SETTING_VALUE "Invalid value for setting "customSettings:value": 4294967296" actual=4294967296 min=0 max=4294967295',
  'val -1 RangeError ERR_HTTP2_INVALID_SETTING_VALUE "Invalid value for setting "customSettings:value": -1" actual=-1 min=0 max=4294967295',
  'cb 1 TypeError ERR_INVALID_ARG_TYPE "The "callback" argument must be of type function. Received type number (1)" actual=undefined min=undefined max=undefined',
  'cb true TypeError ERR_INVALID_ARG_TYPE "The "callback" argument must be of type function. Received type boolean (true)" actual=undefined min=undefined max=undefined',
  'cb {} TypeError ERR_INVALID_ARG_TYPE "The "callback" argument must be of type function. Received an instance of Object" actual=undefined min=undefined max=undefined',
  'cb [] TypeError ERR_INVALID_ARG_TYPE "The "callback" argument must be of type function. Received an instance of Array" actual=undefined min=undefined max=undefined',
  'valid ok undefined'
];

const NODE_INITIAL_SETTINGS = {
  headerTableSize: 4096,
  enablePush: true,
  initialWindowSize: 65535,
  maxFrameSize: 16384,
  maxConcurrentStreams: 4294967295,
  maxHeaderListSize: 4294967295,
  maxHeaderSize: 4294967295,
  enableConnectProtocol: false
};

async function arm(serverLib, clientLib) {
  const srv = serverLib.createServer();
  srv.on('error', () => {});
  const sessions = [];
  const remoteSettings = [];
  srv.on('session', (session) => {
    sessions.push(session);
    session.on('error', () => {});
    session.on('remoteSettings', (settings) => {
      const snapshot = { ...settings };
      delete snapshot.customSettings;
      remoteSettings.push(snapshot);
    });
  });
  let serverStreams = 0;
  srv.on('stream', (stream) => {
    serverStreams++;
    stream.respond({ ':status': 200 });
    stream.end('ok');
  });
  const port = await listen(srv);
  const client = clientLib.connect(`http://127.0.0.1:${port}`);
  client.on('error', () => {});
  const facts = {
    connectingAtCall: client.connecting, verdicts: [], remoteSettings: [],
    response: null, streamErrors: [], serverStreams: 0
  };
  try {
    for (const [label, settings] of INVALID) {
      facts.verdicts.push(`${label} ${shape(() => client.settings(settings))}`);
    }
    for (const [label, callback] of INVALID_CALLBACKS) {
      facts.verdicts.push(`${label} ${shape(() => client.settings({}, callback))}`);
    }
    facts.verdicts.push(`valid ${shape(() => client.settings(VALID))}`);
    const req = client.request({ ':method': 'GET', ':path': '/' });
    req.on('response', (headers) => {
      facts.response = headers[':status'];
    });
    req.on('error', (err) => {
      facts.streamErrors.push(`${err.constructor.name}:${err.code || ''}`);
    });
    req.resume();
    await withTimeout(once(req, 'close'), 6000, 'request close');
    await new Promise((resolve) => setTimeout(resolve, 50));
    facts.remoteSettings = remoteSettings.map((settings) => ({ ...settings }));
    facts.serverStreams = serverStreams;
  } finally {
    client.destroy();
    for (const session of sessions) {
      session.destroy();
    }
    await closeServer(srv);
  }
  return facts;
}

test('upstream: settings() before connect validates and submits exactly as node does', async () => {
  const node = await arm(nodeHttp2, nodeHttp2);
  assert.deepStrictEqual(node, {
    connectingAtCall: true,
    verdicts: NODE_VERDICTS,
    remoteSettings: [NODE_INITIAL_SETTINGS, { ...NODE_INITIAL_SETTINGS, maxFrameSize: 1234567 }],
    response: 200,
    streamErrors: [],
    serverStreams: 1
  }, 'read off the running v26.12.1 binary');
  for (const [serverLib, clientLib] of [
    [h2lean, nodeHttp2], [nodeHttp2, h2lean], [h2lean, h2lean]
  ]) {
    assert.deepStrictEqual(await arm(serverLib, clientLib), node,
      `client=${clientLib === h2lean ? 'h2lean' : 'node'} server=${serverLib === h2lean ? 'h2lean' : 'node'}`);
  }
});

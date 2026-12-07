// Port of node's `test/parallel/test-http2-settings.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a (the `session-settings` scenario).
//
// Upstream scenario: server and client exchange custom settings (server 1244,
// client 55 and 155); both inspect `localSettings` and `remoteSettings` on their
// streams, check that the getter returns the same cached object on a second read,
// and check `client.pendingSettingsAck`. The server sends a maxConcurrentStreams
// update, so the client's `remoteSettings` event fires twice. The last block runs
// synchronous validation of every named setting's range, of custom-setting ids
// and values, and of non-boolean `enablePush` values.
//
// Adaptations: `common.mustCall` becomes recorded facts behind a bounded promise;
// `localhost` becomes a loopback port; throws are captured as { name, code,
// message } objects. Upstream reads the client state on the stream's 'ready'
// event; the request is therefore made while the session is still connecting on
// both stacks, so the listener is in place before the id is assigned, and the
// pendingSettingsAck read there is pinned alongside the one at 'connect'. The
// two initialWindowSize range cases above 2^31-1 are gated with
// `INITIAL_WINDOW_CEILING_2_31` from test/node-version.js: below 26 the native
// binary accepts the value in JS and then CHECK-fails when submitting it, so
// driving that case would abort the process rather than produce a throw. h2lean's
// own expectation is unchanged by the gate. Every client is destroyed and the
// server closed in a finally block; error sinks are installed and the one long
// await is bounded. The generated `date` header is not part of the comparison.
//
// Node values pinned (read off the running v26.12.1 binary with scratch probe
// out/probe-session-settings.js): on both ends every field of localSettings and
// remoteSettings has the type object/boolean/number as appropriate; the server's
// local customSettings is {1244:456} and its remote one {55:12}; the client's
// first localSettings event carries enablePush false, initialWindowSize 123456,
// maxFrameSize 16384 and customSettings[55] 12; its two remoteSettings events
// carry maxConcurrentStreams 4294967295 then 2; two localSettings events reach
// the client in total; pendingSettingsAck is true at 'connect' and at the
// request's 'ready' (id 1), which node emits after the deferred kInit; the
// cached settings objects compare identical on repeat reads. All
// twelve named range errors are RangeError/ERR_HTTP2_INVALID_SETTING_VALUE with
// messages naming the setting and value; the three custom-setting errors name
// "customSettings:id" or "customSettings:value"; the seven enablePush errors are
// TypeError/ERR_HTTP2_INVALID_SETTING_VALUE. h2lean agrees on all of those; it
// reports its server snapshot with the maxConcurrentStreams update already
// applied (2) where node still reports 4294967295 at the stream's first read —
// noted in the report, since upstream does not pin those raw numbers.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const nodeHttp2 = require('node:http2');
const h2lean = require('../../index');
const { INITIAL_WINDOW_CEILING_2_31 } = require('../node-version');
const { listen, closeServer } = require('../diff-harness');

function capture(fn) {
  try {
    fn();
    return null;
  } catch (err) {
    return { name: err.name, code: err.code, message: err.message };
  }
}

function shape(settings) {
  const out = {};
  for (const key of Object.keys(settings)) {
    out[key] = typeof settings[key];
  }
  return out;
}

async function arm(impl) {
  const facts = {
    errors: [],
    serverLocalShape: null,
    serverRemoteShape: null,
    serverCustom: null,
    cachedSettings: null,
    clientLocalEvents: [],
    clientRemoteEvents: [],
    clientLocalCount: 0,
    pendingAtConnect: null,
    readyEvents: [],
    validation: null,
    timedOut: false
  };
  const srv = impl.createServer({
    remoteCustomSettings: [55],
    settings: { customSettings: { 1244: 456 } }
  });
  srv.on('error', (err) => facts.errors.push(`server:${err.code || err.message}`));
  srv.on('session', (session) => {
    session.on('error', (err) => facts.errors.push(`session:${err.code || err.message}`));
    session.settings({ maxConcurrentStreams: 2 });
  });
  srv.on('stream', (stream) => {
    facts.serverLocalShape = shape(stream.session.localSettings);
    facts.serverRemoteShape = shape(stream.session.remoteSettings);
    facts.serverCustom = {
      local: stream.session.localSettings.customSettings,
      remote: stream.session.remoteSettings.customSettings
    };
    facts.cachedSettings = stream.session.localSettings === stream.session.localSettings &&
      stream.session.remoteSettings === stream.session.remoteSettings;
    stream.respond({ ':status': 200 });
    stream.end('hello world');
    stream.on('error', () => {});
  });
  const port = await listen(srv);
  let client;
  const timer = setTimeout(() => {
    facts.timedOut = true;
  }, 6000);
  try {
    client = impl.connect(`http://127.0.0.1:${port}`, {
      settings: {
        enablePush: false,
        initialWindowSize: 123456,
        customSettings: { 55: 12, 155: 144 }
      },
      remoteCustomSettings: [1244]
    });
    client.on('error', (err) => facts.errors.push(`client:${err.code || err.message}`));
    // Upstream reads the settings state on the request's 'ready'. Make the request
    // before 'connect' so node's deferred kInit runs after the listener is attached.
    const req = client.request({ ':path': '/' });
    req.on('ready', () => facts.readyEvents.push({
      pending: client.pendingSettingsAck, id: req.id
    }));
    req.on('error', (err) => facts.errors.push(`request:${err.code || err.message}`));
    client.on('localSettings', (settings) => {
      facts.clientLocalCount++;
      facts.clientLocalEvents.push(JSON.parse(JSON.stringify(settings)));
    });
    client.on('remoteSettings', (settings) => {
      facts.clientRemoteEvents.push(settings.maxConcurrentStreams);
    });
    await new Promise((resolve) => {
      const guard = setTimeout(resolve, 4000);
      client.once('connect', () => {
        clearTimeout(guard);
        resolve();
      });
    });
    facts.pendingAtConnect = client.pendingSettingsAck;

    const ranges = [
      ['headerTableSize', -1],
      ['headerTableSize', 2 ** 32],
      ['initialWindowSize', -1],
      ['initialWindowSize', 2 ** 31],
      ['initialWindowSize', 2 ** 32 - 1],
      ['initialWindowSize', 2 ** 32],
      ['maxFrameSize', 16383],
      ['maxFrameSize', 2 ** 24],
      ['maxHeaderListSize', -1],
      ['maxHeaderListSize', 2 ** 32],
      ['maxHeaderSize', -1],
      ['maxHeaderSize', 2 ** 32]
    ];
    facts.validation = {
      ranges: ranges.filter(([key, value]) => INITIAL_WINDOW_CEILING_2_31 ||
        !(key === 'initialWindowSize' && (value === 2 ** 31 || value === 2 ** 32 - 1)))
        .map(([key, value]) => capture(() => client.settings({ [key]: value }))),
      customIds: [capture(() => client.settings({ customSettings: { 0x10000: 5 } }))],
      customValues: [
        capture(() => client.settings({ customSettings: { 55: 0x100000000 } })),
        capture(() => client.settings({ customSettings: { 55: -1 } }))
      ],
      pushTypes: [1, {}, 'test', [], null, Infinity, NaN].map((value) =>
        capture(() => client.settings({ enablePush: value })))
    };

    await new Promise((resolve) => {
      const guard = setTimeout(resolve, 4000);
      let responded = false;
      let ended = false;
      const settle = () => {
        if (responded && ended) {
          clearTimeout(guard);
          resolve();
        }
      };
      req.resume();
      req.on('response', () => {
        responded = true;
        settle();
      });
      req.on('end', () => {
        ended = true;
        settle();
      });
    });
    client.settings({ maxHeaderListSize: 1 }, () => {});
    await new Promise((resolve) => setTimeout(resolve, 60));
    facts.clientLocalFinal = JSON.parse(JSON.stringify(client.localSettings));
    return facts;
  } finally {
    clearTimeout(timer);
    if (client) {
      client.destroy();
    }
    for (const session of srv.sessions || []) {
      session.destroy();
    }
    await closeServer(srv);
  }
}

const SETTINGS_SHAPE = {
  headerTableSize: 'number',
  enablePush: 'boolean',
  initialWindowSize: 'number',
  maxFrameSize: 'number',
  maxConcurrentStreams: 'number',
  maxHeaderListSize: 'number',
  maxHeaderSize: 'number',
  enableConnectProtocol: 'boolean',
  customSettings: 'object'
};

const rangeError = (key, value) => ({
  name: 'RangeError',
  code: 'ERR_HTTP2_INVALID_SETTING_VALUE',
  message: `Invalid value for setting "${key}": ${value}`
});

test('upstream: settings shapes, custom settings and the cached getters', async () => {
  for (const [name, impl] of [['node', nodeHttp2], ['h2lean', h2lean]]) {
    const facts = await arm(impl);
    assert.deepStrictEqual({
      errors: facts.errors,
      serverLocalShape: facts.serverLocalShape,
      serverRemoteShape: facts.serverRemoteShape,
      serverCustom: facts.serverCustom,
      cachedSettings: facts.cachedSettings,
      pendingAtConnect: facts.pendingAtConnect,
      readyEvents: facts.readyEvents,
      firstLocal: facts.clientLocalEvents[0],
      remoteEvents: facts.clientRemoteEvents,
      timedOut: facts.timedOut
    }, {
      errors: [],
      serverLocalShape: SETTINGS_SHAPE,
      serverRemoteShape: SETTINGS_SHAPE,
      serverCustom: { local: { 1244: 456 }, remote: { 55: 12 } },
      cachedSettings: true,
      pendingAtConnect: true,
      readyEvents: [{ pending: true, id: 1 }],
      firstLocal: {
        headerTableSize: 4096,
        enablePush: false,
        initialWindowSize: 123456,
        maxFrameSize: 16384,
        maxConcurrentStreams: 4294967295,
        maxHeaderListSize: 4294967295,
        maxHeaderSize: 4294967295,
        enableConnectProtocol: false,
        customSettings: { 55: 12, 155: 144 }
      },
      remoteEvents: [4294967295, 2],
      timedOut: false
    }, `${name}: the settings facts were read off the running node binary`);
  }
});

test('upstream: settings validation throws and localSettings event count', async () => {
  const allRanges = [
    ['headerTableSize', -1],
    ['headerTableSize', 2 ** 32],
    ['initialWindowSize', -1],
    ['initialWindowSize', 2 ** 31],
    ['initialWindowSize', 2 ** 32 - 1],
    ['initialWindowSize', 2 ** 32],
    ['maxFrameSize', 16383],
    ['maxFrameSize', 2 ** 24],
    ['maxHeaderListSize', -1],
    ['maxHeaderListSize', 2 ** 32],
    ['maxHeaderSize', -1],
    ['maxHeaderSize', 2 ** 32]
  ].filter(([key, value]) => INITIAL_WINDOW_CEILING_2_31 ||
    !(key === 'initialWindowSize' && (value === 2 ** 31 || value === 2 ** 32 - 1)));
  const expectedValidation = {
    ranges: allRanges.map(([key, value]) => rangeError(key, value)),
    customIds: [rangeError('customSettings:id', 65536)],
    customValues: [rangeError('customSettings:value', 4294967296),
      rangeError('customSettings:value', -1)],
    pushTypes: [1, {}, 'test', [], null, Infinity, NaN].map((value) => ({
      name: 'TypeError',
      code: 'ERR_HTTP2_INVALID_SETTING_VALUE',
      message: `Invalid value for setting "enablePush": ${value}`
    }))
  };

  const native = await arm(nodeHttp2);
  assert.deepStrictEqual(native.validation, expectedValidation,
    'the validation throws were read off the running node binary');
  assert.strictEqual(native.clientLocalCount, 2,
    'node emits a second localSettings event for the settings update');

  const ours = await arm(h2lean);
  assert.deepStrictEqual(ours.validation, expectedValidation);
  assert.strictEqual(ours.clientLocalCount, 2);
});

// Port of node's `test/parallel/test-http2-misc-util.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: direct unit coverage of four internal/http2/util helpers —
// sessionName() maps the two session kinds to 'server'/'client' and anything else
// to '<invalid>'; assertWithinRange() rejects a negative setting with
// ERR_HTTP2_INVALID_SETTING_VALUE; assertIsObject() rejects a string, a non-Date
// and a primitive with ERR_INVALID_ARG_TYPE while accepting an object; and
// assertIsArray() rejects strings, objects and numbers with the same code while
// accepting an array.
//
// Adaptations: `common`, `--expose-internals` and `internal/http2/util` are not
// available to a drop-in library, so each helper is exercised through the public
// path that calls it: session.type carries the session kind as a number (the
// internal name string has no public surface), session.settings() calls
// assertWithinRange and assertIsObject, and connect() option validation calls
// assertIsObject on settings and assertIsArray on remoteCustomSettings. The
// third argument of assertIsObject is represented by the 'customSettings'
// instance-of-Number check. Recorded { name, code, message } objects replace
// assert.throws predicates so both arms compare as plain data. LIMITATIONS: the
// '<invalid>' branch of sessionName and the Date-typed branch of assertIsObject
// have no public caller and are not exercised; connect({ settings: 'foo' }) was
// measured not to throw on either stack, so that upstream-shaped call carries no
// pin. Every client is destroyed and every server closed in a finally block.
//
// Node values pinned (read off the running v26.12.1 binary with scratch probes
// out/probe-api-misc-util.js and out/probe-api-misc-util-type.js): a server
// session's type is 0 and a client session's is 1; settings({ headerTableSize:
// -1 }) throws RangeError/ERR_HTTP2_INVALID_SETTING_VALUE with message
// 'Invalid value for setting "headerTableSize": -1' while the value 1 returns
// true; settings('foo') and settings([]) throw TypeError/ERR_INVALID_ARG_TYPE
// with the received string and received-Array messages; settings({ customSettings:
// 'foo' }) and settings({ customSettings: { 1: -1 } }) throw the instance-of-
// Number and 'customSettings:value' messages; connect() with remoteCustomSettings
// of 'foo', {} and 1 throws the instance-of-Array messages for those three
// received types. No race or noise was observed in the validation results.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

function capture(fn) {
  try {
    fn();
    return true;
  } catch (err) {
    return { name: err.name, code: err.code, message: err.message };
  }
}

async function withSession(impl, inspect) {
  const srv = impl.createServer(() => {});
  srv.on('error', () => {});
  const port = await listen(srv);
  const client = impl.connect(`http://127.0.0.1:${port}`);
  client.on('error', () => {});
  try {
    return await inspect(srv, client, port);
  } finally {
    client.destroy();
    await closeServer(srv);
  }
}

test('upstream sessionName: public session type numbers match node', async () => {
  async function arm(impl) {
    return withSession(impl, async (srv, client) => {
      let serverType = null;
      srv.on('session', (session) => {
        serverType = session.type;
      });
      await new Promise((resolve) => setTimeout(resolve, 30));
      return { serverType, clientType: client.type };
    });
  }
  const native = await arm(http2);
  const ours = await arm(h2lean);
  assert.deepStrictEqual(native, { serverType: 0, clientType: 1 },
    'the session type numbers were read off the running node binary');
  assert.deepStrictEqual(ours, native);
});

test('upstream assertWithinRange and assertIsObject: settings validation', async () => {
  async function arm(impl) {
    return withSession(impl, (srv, client) => ({
      negative: capture(() => client.settings({ headerTableSize: -1 })),
      positive: capture(() => client.settings({ headerTableSize: 1 })),
      string: capture(() => client.settings('foo')),
      array: capture(() => client.settings([])),
      customType: capture(() => client.settings({ customSettings: 'foo' })),
      customRange: capture(() => client.settings({ customSettings: { 1: -1 } }))
    }));
  }
  const native = await arm(http2);
  const ours = await arm(h2lean);
  assert.deepStrictEqual(native, {
    negative: {
      name: 'RangeError', code: 'ERR_HTTP2_INVALID_SETTING_VALUE',
      message: 'Invalid value for setting "headerTableSize": -1'
    },
    positive: true,
    string: {
      name: 'TypeError', code: 'ERR_INVALID_ARG_TYPE',
      message: 'The "settings" argument must be of type object. Received type string (\'foo\')'
    },
    array: {
      name: 'TypeError', code: 'ERR_INVALID_ARG_TYPE',
      message: 'The "settings" argument must be of type object. Received an instance of Array'
    },
    customType: {
      name: 'TypeError', code: 'ERR_INVALID_ARG_TYPE',
      message: 'The "customSettings" argument must be an instance of Number. Received type string (\'foo\')'
    },
    customRange: {
      name: 'RangeError', code: 'ERR_HTTP2_INVALID_SETTING_VALUE',
      message: 'Invalid value for setting "customSettings:value": -1'
    }
  }, 'the settings validation results were read off the running node binary');
  assert.deepStrictEqual(ours, native);
});

test('upstream assertIsArray: connect option validation', () => {
  function arm(impl) {
    const url = 'http://127.0.0.1:1';
    const attempt = (value) => capture(() => {
      const session = impl.connect(url, { remoteCustomSettings: value });
      session.on('error', () => {});
      session.destroy();
    });
    return {
      string: attempt('foo'),
      object: attempt({}),
      number: attempt(1)
    };
  }
  const native = arm(http2);
  const ours = arm(h2lean);
  assert.deepStrictEqual(native, {
    string: {
      name: 'TypeError', code: 'ERR_INVALID_ARG_TYPE',
      message: 'The "options.remoteCustomSettings" property must be an instance of Array. Received type string (\'foo\')'
    },
    object: {
      name: 'TypeError', code: 'ERR_INVALID_ARG_TYPE',
      message: 'The "options.remoteCustomSettings" property must be an instance of Array. Received an instance of Object'
    },
    number: {
      name: 'TypeError', code: 'ERR_INVALID_ARG_TYPE',
      message: 'The "options.remoteCustomSettings" property must be an instance of Array. Received type number (1)'
    }
  }, 'the option validation results were read off the running node binary');
  assert.deepStrictEqual(ours, native);
});

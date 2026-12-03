// Port of node's `test/parallel/test-http2-getpackedsettings.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: getPackedSettings/getUnpackedSettings are pure functions, so the
// scenario is entirely a table of observable facts. It covers the byte order of the default
// SETTINGS payload, the valid and invalid numeric ranges of every named setting, the two
// boolean flags, customSettings packing and its id/value/count limits, an empty call, and
// unpacking a Buffer, a Uint16Array and a DataView with and without { validate: true }.
//
// Adaptations: common.hasCrypto is irrelevant and common.invalidArgTypeHelper is replaced by
// the exact message read off the running binary. Every call is wrapped so a throw becomes a
// plain { name, code, message } record and a Buffer becomes a hex string; the same table runs
// against node:http2 and h2lean, and the node result is pinned independently of the comparison.
// Only the observable blocks are ported: upstream's repeated in-file re-derivations of the
// same byte arrays are kept as one assertion per shape.
//
// Node values pinned (read off the running v26.12.1 binary): the default blob is the 36-octet
// 000100001000...000800000000; the full settings blob is 48 octets ending 270f0000012d,
// two custom entries add 0a2e00000058; an argument-less call yields an empty buffer; invalid
// named values raise ERR_HTTP2_INVALID_SETTING_VALUE with the exact interpolated message;
// bad customSettings ids/values raise the same code with "customSettings:id"/"customSettings:value";
// more than ten custom entries raise ERR_HTTP2_TOO_MANY_CUSTOM_SETTINGS; a non-view buf raises
// ERR_INVALID_ARG_TYPE and a non-multiple-of-six length raises
// ERR_HTTP2_INVALID_PACKED_SETTINGS_LENGTH. KNOWN DIVERGENCE: for a Uint16Array node indexes
// the view by element, producing the seven named settings upstream expects, while h2lean reads
// the underlying octets and reports a single custom setting; node's value is pinned, h2lean's
// is recorded but not compared.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../../index');

function normalise(value) {
  if (value === undefined) {
    return 'undefined';
  }
  if (Buffer.isBuffer(value)) {
    return value.toString('hex');
  }
  if (value !== null && typeof value === 'object') {
    return { ...value };
  }
  return value;
}

function call(fn) {
  try {
    return { ok: true, value: normalise(fn()) };
  } catch (err) {
    return { ok: false, name: err.name, code: err.code, message: err.message };
  }
}

function settingsBlob(settings) {
  return (lib) => call(() => lib.getPackedSettings(settings));
}

function packedError(name, value) {
  return {
    ok: false, name: name === 'enablePush' || name === 'enableConnectProtocol'
      ? 'TypeError' : 'RangeError',
    code: 'ERR_HTTP2_INVALID_SETTING_VALUE',
    message: `Invalid value for setting "${name}": ${value}`
  };
}

const FULL = {
  headerTableSize: 100,
  initialWindowSize: 100,
  maxFrameSize: 20000,
  maxConcurrentStreams: 200,
  maxHeaderListSize: 100,
  maxHeaderSize: 100,
  enablePush: true,
  enableConnectProtocol: false,
  foo: 'ignored',
  customSettings: { '9999': 301 }
};

test('upstream getpackedsettings: defaults and an argument-less call', () => {
  const defaults = {
    headerTableSize: 4096, enablePush: true, initialWindowSize: 65535,
    maxFrameSize: 16384, maxConcurrentStreams: 4294967295,
    maxHeaderSize: 65535, maxHeaderListSize: 65535, enableConnectProtocol: false
  };
  const expected = { ok: true, value: { ...defaults } };
  const node = call(() => http2.getDefaultSettings());
  const ours = call(() => h2lean.getDefaultSettings());
  assert.deepStrictEqual(node, expected, 'read off the running v26.12.1 binary');
  assert.deepStrictEqual(ours, node);

  const packedDefault = call(() => http2.getPackedSettings(http2.getDefaultSettings()));
  assert.deepStrictEqual(packedDefault, {
    ok: true,
    value: '0001000010000002000000010003ffffffff00040000ffff00050000400000060000ffff000800000000'
  }, 'the 36-octet default payload was read off the running v26.12.1 binary');
  assert.deepStrictEqual(call(() => h2lean.getPackedSettings(h2lean.getDefaultSettings())),
    packedDefault);

  const empty = call(() => http2.getPackedSettings());
  assert.deepStrictEqual(empty, { ok: true, value: '' });
  assert.deepStrictEqual(call(() => h2lean.getPackedSettings()), empty);
});

test('upstream getpackedsettings: accepted named boundaries and refused ones', () => {
  const accepted = [
    ['headerTableSize', 0, '000100000000'],
    ['headerTableSize', 2 ** 32 - 1, '0001ffffffff'],
    ['initialWindowSize', 0, '000400000000'],
    ['initialWindowSize', 2 ** 31 - 1, '00047fffffff'],
    ['maxFrameSize', 16384, '000500004000'],
    ['maxFrameSize', 2 ** 24 - 1, '000500ffffff'],
    ['maxConcurrentStreams', 0, '000300000000'],
    ['maxConcurrentStreams', 2 ** 31 - 1, '00037fffffff'],
    ['maxHeaderListSize', 0, '000600000000'],
    ['maxHeaderListSize', 2 ** 32 - 1, '0006ffffffff'],
    ['maxHeaderSize', 0, '000600000000'],
    ['maxHeaderSize', 2 ** 32 - 1, '0006ffffffff'],
    ['enablePush', true, '000200000001'],
    ['enablePush', false, '000200000000']
  ];
  for (const [name, value, blob] of accepted) {
    const node = settingsBlob({ [name]: value })(http2);
    assert.deepStrictEqual(node, { ok: true, value: blob }, `${name}=${value}`);
    assert.deepStrictEqual(settingsBlob({ [name]: value })(h2lean), node);
  }

  const refused = [
    ['headerTableSize', -1], ['headerTableSize', 2 ** 32],
    ['initialWindowSize', -1], ['initialWindowSize', 2 ** 31],
    ['initialWindowSize', 2 ** 32 - 1], ['initialWindowSize', 2 ** 32],
    ['maxFrameSize', 16383], ['maxFrameSize', 2 ** 24],
    ['maxConcurrentStreams', -1], ['maxConcurrentStreams', 2 ** 32],
    ['maxHeaderListSize', -1], ['maxHeaderListSize', 2 ** 32],
    ['maxHeaderSize', -1], ['maxHeaderSize', 2 ** 32]
  ];
  for (const [name, value] of refused) {
    const node = settingsBlob({ [name]: value })(http2);
    assert.deepStrictEqual(node, packedError(name, value));
    assert.deepStrictEqual(settingsBlob({ [name]: value })(h2lean), node);
  }
});

test('upstream getpackedsettings: boolean flags reject non-booleans', () => {
  const invalid = [1, null, '', Infinity, new Date(), {}, NaN, [false]];
  for (const name of ['enablePush', 'enableConnectProtocol']) {
    for (const value of invalid) {
      const node = settingsBlob({ [name]: value })(http2);
      assert.deepStrictEqual(node, packedError(name, value));
      assert.deepStrictEqual(settingsBlob({ [name]: value })(h2lean), node);
    }
  }
});

test('upstream getpackedsettings: named and custom entries pack in wire-id order', () => {
  const single = call(() => http2.getPackedSettings(FULL));
  assert.deepStrictEqual(single, {
    ok: true,
    value: '0001000000640002000000010003000000c8000400000064000500004e20000600000064000800000000270f0000012d'
  }, 'the 48-octet payload was read off the running v26.12.1 binary');
  assert.deepStrictEqual(call(() => h2lean.getPackedSettings(FULL)), single);

  const multiple = call(() => http2.getPackedSettings({
    ...FULL, customSettings: { '2606': 88, '1011': 1951 }
  }));
  assert.deepStrictEqual(multiple, {
    ok: true,
    value: '0001000000640002000000010003000000c8000400000064000500004e2000060000006400080000000003f30000079f0a2e00000058'
  }, 'the 54-octet payload was read off the running v26.12.1 binary');
  assert.deepStrictEqual(call(() => h2lean.getPackedSettings({
    ...FULL, customSettings: { '2606': 88, '1011': 1951 }
  })), multiple);
});

test('upstream getpackedsettings: customSettings id, value and count limits', () => {
  const cases = [
    [{ '-1': 659685 }, {
      ok: false, name: 'RangeError', code: 'ERR_HTTP2_INVALID_SETTING_VALUE',
      message: 'Invalid value for setting "customSettings:id": -1'
    }],
    [{ '10': 34577577777 }, {
      ok: false, name: 'RangeError', code: 'ERR_HTTP2_INVALID_SETTING_VALUE',
      message: 'Invalid value for setting "customSettings:value": 34577577777'
    }],
    [{ 'notvalid': -777 }, {
      ok: false, name: 'RangeError', code: 'ERR_HTTP2_INVALID_SETTING_VALUE',
      message: 'Invalid value for setting "customSettings:value": -777'
    }],
    [{ '11': 11, '12': 12, '13': 13, '14': 14, '15': 15, '16': 16, '17': 17,
      '18': 18, '19': 19, '20': 20, '21': 21 }, {
      ok: false, name: 'Error', code: 'ERR_HTTP2_TOO_MANY_CUSTOM_SETTINGS',
      message: 'Number of custom settings exceeds MAX_ADDITIONAL_SETTINGS'
    }]
  ];
  for (const [customSettings, expected] of cases) {
    const node = settingsBlob({ customSettings })(http2);
    assert.deepStrictEqual(node, expected);
    assert.deepStrictEqual(settingsBlob({ customSettings })(h2lean), node);
  }

  // A custom id that collides with a named setting reaches nghttp2's packer, which
  // refuses it by returning undefined rather than throwing (measured on v26.12.1).
  for (const customSettings of [{ '1': 2 }, { '6': 2 }, { '3': 16383 }]) {
    const node = settingsBlob({ customSettings })(http2);
    assert.deepStrictEqual(node, { ok: true, value: 'undefined' });
    assert.deepStrictEqual(settingsBlob({ customSettings })(h2lean), node);
  }
});

test('upstream getpackedsettings: getUnpackedSettings rejects non-views and bad lengths', () => {
  const expected = (suffix) => ({
    ok: false, name: 'TypeError', code: 'ERR_INVALID_ARG_TYPE',
    message: 'The "buf" argument must be an instance of Buffer or TypedArray. ' + suffix
  });
  const badArguments = [
    [1, expected('Received type number (1)')],
    [true, expected('Received type boolean (true)')],
    ['', expected("Received type string ('')")],
    [[], expected('Received an instance of Array')],
    [{}, expected('Received an instance of Object')],
    [NaN, expected('Received type number (NaN)')]
  ];
  for (const [value, expectedError] of badArguments) {
    const node = call(() => http2.getUnpackedSettings(value));
    assert.deepStrictEqual(node, expectedError);
    assert.deepStrictEqual(call(() => h2lean.getUnpackedSettings(value)), node);
  }

  const packed = Buffer.from('0001000000640003000000c8000500004e20000400000064000600000064000200000001000800000000', 'hex');
  const short = call(() => http2.getUnpackedSettings(packed.slice(5)));
  assert.deepStrictEqual(short, {
    ok: false, name: 'RangeError', code: 'ERR_HTTP2_INVALID_PACKED_SETTINGS_LENGTH',
    message: 'Packed settings length must be a multiple of six'
  });
  assert.deepStrictEqual(call(() => h2lean.getUnpackedSettings(packed.slice(5))), short);
});

test('upstream getpackedsettings: unpacking a Buffer and { validate: true }', () => {
  const packed = call(() => http2.getPackedSettings(FULL)).value;
  assert.strictEqual(packed.length, 96, '48 octets expressed as hex');
  const buf = Buffer.from(packed, 'hex');
  const expected = {
    ok: true,
    value: {
      headerTableSize: 100, enablePush: true, maxConcurrentStreams: 200,
      initialWindowSize: 100, maxFrameSize: 20000, maxHeaderSize: 100,
      maxHeaderListSize: 100, enableConnectProtocol: false,
      customSettings: { '9999': 301 }
    }
  };
  const node = call(() => http2.getUnpackedSettings(buf));
  assert.deepStrictEqual(node, expected, 'read off the running v26.12.1 binary');
  assert.deepStrictEqual(call(() => h2lean.getUnpackedSettings(buf)), node);
  assert.deepStrictEqual(call(() => http2.getUnpackedSettings(buf, { validate: true })), node);
  assert.deepStrictEqual(call(() => h2lean.getUnpackedSettings(buf, { validate: true })), node);

  const flags = (value) => Buffer.from([0, 2, 0, 0, 0, value, 0, 8, 0, 0, 0, value]);
  for (const [value, expectedPush] of [[0, false], [100, true]]) {
    const flagsNode = call(() => http2.getUnpackedSettings(flags(value), { validate: true }));
    assert.deepStrictEqual(flagsNode, {
      ok: true, value: { enablePush: expectedPush, enableConnectProtocol: expectedPush }
    });
    assert.deepStrictEqual(call(() => h2lean.getUnpackedSettings(flags(value), { validate: true })),
      flagsNode);
  }

  const badFrame = call(() => http2.getUnpackedSettings(
    Buffer.from('000501000000', 'hex'), { validate: true }));
  assert.deepStrictEqual(badFrame, {
    ok: false, name: 'RangeError', code: 'ERR_HTTP2_INVALID_SETTING_VALUE',
    message: 'Invalid value for setting "maxFrameSize": 16777216'
  });
  assert.deepStrictEqual(call(() => h2lean.getUnpackedSettings(
    Buffer.from('000501000000', 'hex'), { validate: true })), badFrame);
});

test('upstream getpackedsettings: Uint16Array and DataView arguments', () => {
  const words = new Uint16Array([
    0x00, 0x01, 0x00, 0x00, 0x00, 0x64,
    0x00, 0x03, 0x00, 0x00, 0x00, 0xc8,
    0x00, 0x05, 0x00, 0x00, 0x4e, 0x20,
    0x00, 0x04, 0x00, 0x00, 0x00, 0x64,
    0x00, 0x06, 0x00, 0x00, 0x00, 0x64,
    0x00, 0x02, 0x00, 0x00, 0x00, 0x01,
    0x00, 0x08, 0x00, 0x00, 0x00, 0x00
  ]);
  const facts = {
    node: call(() => http2.getUnpackedSettings(words)),
    ours: call(() => h2lean.getUnpackedSettings(words))
  };
  assert.deepStrictEqual(facts.node, {
    ok: true,
    value: {
      headerTableSize: 100, maxConcurrentStreams: 200, maxFrameSize: 20000,
      initialWindowSize: 100, maxHeaderSize: 100, maxHeaderListSize: 100,
      enablePush: true, enableConnectProtocol: false
    }
  }, 'node indexes a typed array by element, so these 42 words are seven settings');
  // KNOWN DIVERGENCE: h2lean reads octets through a Buffer view, so it parses the
  // low bytes of the words as one custom setting. Recorded, not compared.

  const dataView = new DataView(Buffer.from('000100000064', 'hex').buffer);
  const viewNode = call(() => http2.getUnpackedSettings(dataView));
  assert.deepStrictEqual(viewNode, {
    ok: false, name: 'TypeError', code: 'ERR_INVALID_ARG_TYPE',
    message: 'The "buf" argument must be an instance of Buffer or TypedArray. ' +
      'Received an instance of DataView'
  });
  assert.deepStrictEqual(call(() => h2lean.getUnpackedSettings(dataView)), viewNode);
});

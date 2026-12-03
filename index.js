// h2lean -- a pure-JS HTTP/2 library with a node:http2-shaped API.
//
// Servers: h2c and h2s (prior-knowledge, ALPN 'h2'), the `stream` and compat
// (`request`) APIs. Client: `connect()` + `session.request()` over h2c and h2s
// (see lib/client/client.js); server push (pushStream / PUSH_PROMISE) on both sides.
// Deliberately reused from node:http2, because re-typing them would only create
// drift: the 240 protocol constants and the `sensitiveHeaders` symbol. A peer
// must see the same rstCode/goawayCode numbers as with node, and user code
// compares against those names.
'use strict';

const nodeHttp2 = require('node:http2');
const { createServer, createSecureServer, performServerHandshake, Http2Server, Http2SecureServer,
  Http2ServerRequest, Http2ServerResponse } = require('./lib/server/server');
const { Http2ServerSession: Http2Session, OUR_DEFAULTS, PEER_DEFAULTS, SETTINGS_BY_ID, ID_BY_SETTING,
  checkSettings, buildSubmission, submissionValues, extError, received } = require('./lib/server/Http2ServerSession');
const { DATA, HEADERS, PRIORITY, RST_STREAM, SETTINGS, PUSH_PROMISE, PING, GOAWAY,
  WINDOW_UPDATE, CONTINUATION } = require('./lib/frames');
const { Decoder, Encoder, HPackError } = require('./lib/hpack');
const { connect } = require('./lib/client/client');

// node's getPackedSettings (core.js): assertIsObject + validateSettings, then
// updateSettingsBuffer -- the same packer every submission uses -- so the blob carries
// the folded customSettings entries, refuses a custom id of 0 with the packer's
// RangeError and warns on the maxHeaderSize alias, all where node's do. The octet order
// is the C++ Http2Settings::Init's: named entries ascending by wire id, then the custom
// section in for-in order.
// nghttp2's own packer validates the settings it knows (nghttp2_pack_settings_payload,
// lib/nghttp2_session.c) and node's getPackedSettings surfaces a refusal as
// `undefined` rather than an error -- measured on v26.12.1: {customSettings: {1: 2}}
// (ENABLE_PUSH), {customSettings: {6: 2}} (ENABLE_CONNECT_PROTOCOL) and
// {customSettings: {3: 16383}} (MAX_FRAME_SIZE) all return undefined with no throw. The
// same values through session.settings() abort node natively instead; that divergence is
// the one lib/client/Http2ClientSession.js writes down. The named ranges are already enforced by
// checkSettings, so what can reach here out of definition is a value folded out of
// customSettings -- and a named value in the same call replaces its fold.
function nghttp2Accepts(folded) {
  for (const [name, value] of folded) {
    switch (name) {
      case 'enablePush':
      case 'enableConnectProtocol':
        if (value !== 0 && value !== 1) {
          return false;
        }
        break;
      case 'initialWindowSize':
        if (value > 0x7fffffff) {
          return false;
        }
        break;
      case 'maxFrameSize':
        if (value < 16384 || value > 0xffffff) {
          return false;
        }
        break;
    }
  }
  return true;
}

function getPackedSettings(settings) {
  checkSettings(settings);
  const built = buildSubmission(submissionValues(settings), settings?.customSettings);
  return nghttp2Accepts(built.folded) ? built.body : undefined;
}

// node's getUnpackedSettings walks the payload once: named ids turn into their settings,
// the two flags as booleans (`value !== 0`), id 6 fills maxHeaderListSize AND its
// maxHeaderSize mirror, and everything else -- including id 0, which no submission can
// produce -- lands in customSettings under its numeric id. The argument is any
// ArrayBufferView with a `length`, which is node's test (a Buffer or a TypedArray; a
// DataView has no length and is refused), and options.validate re-runs validateSettings
// on the result.
function getUnpackedSettings(buf, options) {
  if (!ArrayBuffer.isView(buf) || buf.length === undefined) {
    throw extError('ERR_INVALID_ARG_TYPE',
      'The "buf" argument must be an instance of Buffer or TypedArray. ' +
      `Received ${received(buf)}`);
  }
  if (buf.length % 6 !== 0) {
    const err = new RangeError('Packed settings length must be a multiple of six');
    err.code = 'ERR_HTTP2_INVALID_PACKED_SETTINGS_LENGTH';
    throw err;
  }
  // node passes the view straight to internal/buffer's readUInt16BE/readUInt32BE, which
  // index the view by element. For a Buffer (a Uint8Array) element and octet coincide; for
  // a wider typed array node reads word-sized values. Match that instead of wrapping the
  // view in a Buffer, which would change a Uint16Array's meaning (getpackedsettings.test.js).
  const out = {};
  for (let i = 0; i + 6 <= buf.length; i += 6) {
    const id = buf[i] * 2 ** 8 + buf[i + 1];
    const value = buf[i + 2] * 2 ** 24 + buf[i + 3] * 2 ** 16 +
      buf[i + 4] * 2 ** 8 + buf[i + 5];
    switch (id) {
      case 1: out.headerTableSize = value; break;
      case 2: out.enablePush = value !== 0; break;
      case 3: out.maxConcurrentStreams = value; break;
      case 4: out.initialWindowSize = value; break;
      case 5: out.maxFrameSize = value; break;
      case 6: out.maxHeaderListSize = out.maxHeaderSize = value; break;
      case 8: out.enableConnectProtocol = value !== 0; break;
      default: (out.customSettings ||= {})[id] = value;
    }
  }
  if (options !== undefined && options !== null && options.validate) {
    checkSettings(out);
  }
  return out;
}

module.exports = {
  constants: nodeHttp2.constants,
  sensitiveHeaders: nodeHttp2.sensitiveHeaders,
  createServer,
  createSecureServer,
  connect,
  performServerHandshake,
  getDefaultSettings: () => ({ ...OUR_DEFAULTS }),
  getPackedSettings,
  getUnpackedSettings,
  Http2Server,
  Http2SecureServer,
  Http2Session,
  // node exports exactly these two compat classes at the top level
  Http2ServerRequest,
  Http2ServerResponse,
  // internal pieces, exported because tests and benchmarks reach for them
  HPack: { Decoder, Encoder, HPackError },
  FrameType: { DATA, HEADERS, PRIORITY, RST_STREAM, SETTINGS, PUSH_PROMISE, PING,
    GOAWAY, WINDOW_UPDATE, CONTINUATION },
  PeerDefaults: PEER_DEFAULTS,
};

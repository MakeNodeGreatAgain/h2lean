// connect(): client front door. Mirrors node's `connect(authority, options,
// listener)` in internal/http2/core.js -- argument juggling, authority/protocol/port
// derivation, `createConnection` override -- so `require('h2lean').connect(url)`
// drops in for `require('node:http2').connect(url)`.
//
// Transports: h2c over `net`; h2s over `tls.connect` as core.js initializeTLSOptions
// builds it -- ALPN forced to ['h2'], protocol-owned, not application-owned: an
// application ALPNProtocols list ignored (node's is too; only options.ALPNCallback
// keeps it), servername defaulted to
// host when host is not an IP (net.isIP host: no SNI, tls.connect's default).
// Session stays transport-agnostic: handshake held until socket connected
// (client-session.js _start, deferred to 'secureConnect' under TLS as core.js
// defers setupHandle). Certificate validation delegated to node:tls -- no
// validation logic here.
'use strict';

const net = require('node:net');
const tls = require('node:tls');
const { promisify } = require('node:util');
const { Http2ClientSession } = require('./Http2ClientSession');
const { strictSingleValueFields, received, outOfRangeValue, validateRemoteCustomSettings,
  validateConnectionWindowSize, validateCreditUpdateThreshold } = require('../server/Http2ServerSession');
const { resolveSlab } = require('../socket-read');

function connect(authority, options, listener) {
  if (typeof options === 'function') {
    listener = options; options = undefined;
  }
  options = { ...options };

  if (typeof authority === 'string') {
    authority = new URL(authority);
  }
  if (authority === null || typeof authority !== 'object') {
    throw new TypeError('The "authority" argument must be of type string, an object, or a URL');
  }

  // validateSessionOptions runs BEFORE any socket exists: a bad option throws
  // cleanly out of connect(); validating after creation leaves a live socket with
  // no session to receive errors. Constructor re-checks (one typeof).
  strictSingleValueFields(options);

  // remoteCustomSettings in validateSessionOptions: non-array gives
  // ERR_INVALID_ARG_TYPE ('...must be an instance of Array'); more than
  // MAX_ADDITIONAL_SETTINGS entries the plain ERR_HTTP2_TOO_MANY_CUSTOM_SETTINGS;
  // array copied, node's [...remoteCustomSettings]. Per-entry checks wait for setup:
  // session 'error' path when connecting, uncaught throw when already connected
  // (both measured).
  validateRemoteCustomSettings(options);

  // core.js connect(): maxOriginSetSize is client-only, default 128 (min 0). Bounds
  // ORIGIN frames accumulated into originSet before self-destroy with
  // ERR_HTTP2_TOO_MANY_ORIGINS. Validated before the socket exists, as every option
  // is, then passed to the session. validateNumber(name, 0) splits two failures:
  // non-number gives ERR_INVALID_ARG_TYPE / TypeError; NaN or negative gives
  // ERR_OUT_OF_RANGE / RangeError. Both received-value strings are node's own
  // (determineSpecificType, ERR_OUT_OF_RANGE formatter, shared with
  // lib/server/Http2ServerSession.js): a paraphrase is visible -- `Received type object`
  // where node says `Received an instance of Array`. Measured against live node
  // connect() over the 16 values node's origin-set-max-size test passes plus
  // the huge ones.
  if (options.maxOriginSetSize != null) {
    const v = options.maxOriginSetSize;
    if (typeof v !== 'number') {
      const err = new TypeError(
        'The "options.maxOriginSetSize" property must be of type number. '
        + `Received ${received(v)}`);
      err.code = 'ERR_INVALID_ARG_TYPE';
      throw err;
    }
    if (Number.isNaN(v) || v < 0) {
      const err = new RangeError(
        'The value of "options.maxOriginSetSize" is out of range. It must be >= 0. '
        + `Received ${outOfRangeValue(v)}`);
      err.code = 'ERR_OUT_OF_RANGE';
      throw err;
    }
  } else {
    options.maxOriginSetSize = 128;
  }

  // core.js validateSessionOptions (after maxOriginSetSize) gates connectionWindowSize
  // with validateInt32(value, name, 1, 2^31-1). Shared helper keeps node's error class,
  // code and wording on both halves; undefined is the one value that skips it (null
  // reaches the type check).
  validateConnectionWindowSize(options);
  validateCreditUpdateThreshold(options);

  // One slab per connect() call (server: one per listener): true allocates the
  // default 64 KiB, a positive integer that many octets, a caller-owned Buffer as-is
  // (may be shared by several sessions -- parsing is synchronous inside one read
  // callback). Resolved before any socket exists, so a bad value throws cleanly out
  // of connect() as node validates its session options.
  options.ephemeralBuffers = resolveSlab(options.ephemeralBuffers);

  const protocol = authority.protocol || options.protocol || 'https:';
  const port = '' + (authority.port !== ''
    ? authority.port : (authority.protocol === 'http:' ? 80 : 443));
  let host = 'localhost';
  if (authority.hostname) {
    host = authority.hostname;
    if (host[0] === '[') {
      host = host.slice(1, -1);
    }
  } else if (authority.host) {
    host = authority.host;
  }

  let socket;
  if (typeof options.createConnection === 'function') {
    socket = options.createConnection(authority, options);
  } else if (protocol === 'http:') {
    socket = net.connect({ port, host, ...options });
  } else if (protocol === 'https:') {
    const tlsOptions = { ...options };
    if (!tlsOptions.ALPNCallback) {
      tlsOptions.ALPNProtocols = ['h2'];
    }
    if (!tlsOptions.servername && !net.isIP(host)) {
      tlsOptions.servername = host;
    }
    socket = tls.connect({ port, host, ...tlsOptions });
  } else {
    const err = new Error(`protocol "${protocol}" is unsupported.`);
    err.code = 'ERR_HTTP2_UNSUPPORTED_PROTOCOL';
    throw err;
  }

  const scheme = protocol === 'https:' ? 'https' : 'http';
  // core.js connect() derives kAuthority from the caller's `options.servername` or
  // host -- not from the name tls.connect uses for SNI. initializeTLSOptions defaults
  // servername on a copy, so only an explicitly supplied option wins here.
  // RFC 9113 8.3.1: :authority conveys the target URI's authority (RFC 3986 3.2),
  // where an IP-literal host is bracketed. host has its brackets stripped above for
  // the socket, so put them back here; a caller-supplied bracketed servername is left
  // alone (net.isIP returns 0 for it). node v26.15.0 sends "::1:<port>" unbracketed
  // for the same URL (measured), so this is an intentional RFC-over-node divergence.
  const name = options.servername || host;
  const authorityHeader = net.isIP(name) === 6 ? `[${name}]:${port}` : `${name}:${port}`;
  // The whole options bag rides to the session, so h2lean-only options flow unlisted;
  // maxOutBatch is resolved in the Http2Session constructor (default MAX_OUT_BATCH,
  // floor 16384).
  const session = new Http2ClientSession(socket, options, scheme, authorityHeader);

  if (typeof listener === 'function') {
    session.once('connect', listener);
  }
  return session;
}

// node's connect carries util.promisify.custom (internal/http2/core.js): resolves
// with the session on 'connect', rejects with the very same error object on first
// 'error'. Without it util.promisify installs the callback as a third-argument
// 'connect' listener and resolves undefined.
Object.defineProperty(connect, promisify.custom, {
  value: function connectAsync(authority, options) {
    return new Promise((resolve, reject) => {
      const session = connect(authority, options, () => {
        session.removeListener('error', reject);
        resolve(session);
      });
      session.once('error', reject);
    });
  }
});
// node names the custom function `connect` (assignFunctionName in core.js); the
// name shows through util.promisify(connect).name.
Object.defineProperty(connect[promisify.custom], 'name', {
  value: 'connect', configurable: true
});

module.exports = { connect };

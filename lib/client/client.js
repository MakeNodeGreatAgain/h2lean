// connect(): the client front door. Mirrors node's `connect(authority, options,
// listener)` in internal/http2/core.js -- same argument juggling, same
// authority/protocol/port derivation, same `createConnection` override -- so that
// `require('h2lean').connect(url)` is a drop-in for `require('node:http2').connect(url)`.
//
// Both transports are supported: h2c over `net`, and h2s over `tls.connect` the
// way core.js initializeTLSOptions builds it -- the ALPN list is forced to ['h2']
// (an application ALPNProtocols list is ignored, the way node's is; only an
// options.ALPNCallback keeps it), and servername is defaulted to the host when
// the host is not an IP. The session itself stays transport-agnostic; it holds
// its handshake back until the socket reports connected (client-session.js
// _start, deferred to 'secureConnect' under TLS the way core.js defers
// setupHandle), and certificate validation is delegated to node:tls -- no
// validation logic lives here.
'use strict';

const net = require('node:net');
const tls = require('node:tls');
const { promisify } = require('node:util');
const { Http2ClientSession } = require('./Http2ClientSession');
const { strictSingleValueFields, received, outOfRangeValue, validateRemoteCustomSettings,
  validateConnectionWindowSize } = require('../server/Http2ServerSession');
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

  // node validates the session options in validateSessionOptions BEFORE any socket
  // exists, so a bad option throws cleanly out of connect(); validating after the
  // socket was created would leave a live socket with no session attached to
  // receive its errors. The constructor re-checks, which costs one typeof.
  strictSingleValueFields(options);

  // remoteCustomSettings rides validateSessionOptions too: a non-array is
  // ERR_INVALID_ARG_TYPE ('...must be an instance of Array'), more than
  // MAX_ADDITIONAL_SETTINGS entries the plain ERR_HTTP2_TOO_MANY_CUSTOM_SETTINGS, and
  // the array is copied, node's [...remoteCustomSettings]. The per-entry checks wait
  // for the setup call -- the session 'error' path for a connecting socket, an
  // uncaught throw out of connect() for an already-connected one (both measured).
  validateRemoteCustomSettings(options);

  // core.js connect(): maxOriginSetSize is client-only and defaults to 128 (min 0).
  // It bounds how many ORIGIN frames the session accumulates into originSet before
  // destroying itself with ERR_HTTP2_TOO_MANY_ORIGINS. Validated here (before the
  // socket exists, as every other option is) and passed to the session.
  // Node runs this value through validateNumber(name, 0), which distinguishes
  // the two failure classes: a non-number is ERR_INVALID_ARG_TYPE / TypeError,
  // a number that is NaN or negative is ERR_OUT_OF_RANGE / RangeError. Both
  // received-value strings are node's own wording -- determineSpecificType and
  // the ERR_OUT_OF_RANGE formatter, shared with lib/server/Http2ServerSession.js -- because a
  // paraphrase is a visible difference: `Received type object` where node says
  // `Received an instance of Array`. Measured against a live node connect() over
  // the 16 values node's own origin-set-max-size test passes plus the huge ones.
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

  // core.js validateSessionOptions (called by connect after maxOriginSetSize) gates
  // connectionWindowSize with validateInt32(value, name, 1, 2^31-1). The shared helper
  // in the server session keeps node's error class, code and received-value wording on
  // both halves; undefined is the one value that skips it (null reaches the type check).
  validateConnectionWindowSize(options);

  // Unlike the server's one slab per listener, the client resolves one slab per
  // connect() call: true allocates the default 64 KiB, a positive integer that
  // many octets, and a caller-owned Buffer is used as-is (it may be shared by
  // several sessions -- parsing is synchronous inside one read callback).
  // Resolved here, before any socket exists, so a bad value throws cleanly out
  // of connect() the way node validates its session options.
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
    // core.js initializeTLSOptions: the ALPN list belongs to the protocol, not
    // to the application -- only an ALPNCallback keeps ours out. servername is
    // defaulted to the host for the SNI extension when the host is a name
    // (net.isIP host means no SNI, the same default tls.connect applies).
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
  // core.js connect() derives kAuthority from the caller's `options.servername`
  // or the host -- not from the name tls.connect uses for SNI. initializeTLSOptions
  // defaults servername on a copy, so only an explicitly supplied option wins here.
  const authorityHeader = `${options.servername || host}:${port}`;
  const session = new Http2ClientSession(socket, options, scheme, authorityHeader);

  if (typeof listener === 'function') {
    session.once('connect', listener);
  }
  return session;
}

// node's connect carries util.promisify.custom (internal/http2/core.js): the
// promisified form resolves with the session on 'connect' and rejects with the
// very same error object on its first 'error'. Without it util.promisify installs
// the callback as a third-argument 'connect' listener and resolves undefined.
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
// node names the custom function `connect` (assignFunctionName in core.js), and
// that name is visible through util.promisify(connect).name.
Object.defineProperty(connect[promisify.custom], 'name', {
  value: 'connect', configurable: true
});

module.exports = { connect };

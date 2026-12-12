'use strict';
// Opt-in socket read adapter: ONE slab per server, shared by every session it
// accepts, instead of a fresh FastBuffer per read. Installed only when
// ephemeralBuffers is enabled; the default path keeps node's own read allocator
// and its stable buffers.
//
// resolveSlab() runs once at server creation (or once per performServerHandshake
// session), so the slab is allocated once and every connection reads into it.
// Parsing is synchronous inside one read callback, so no two sessions need their
// bytes at the same time: the next read on ANY connection overwrites a view the
// application kept past its callback. That is the documented contract; streams
// that need to keep chunks set borrowBuffers = false and get a copy instead.
//
// node's public net.createServer({ onread }) option is applied once at socket
// construction and cannot be retrofitted onto an accepted socket, so the only
// server-side route is the private handle. Both TCPWrap and TLSWrap expose
// onread/useUserBuffer/readStart/readStop; on TLS the handle is the TLSWrap and
// sees DECRYPTED bytes (measured: a 9-byte plaintext body reports nread=9).
//
// The native callback is onread(arrayBuffer) -- ONE argument, undefined while a
// user buffer is installed. Returning true crashes native, so always return
// undefined. EOF is forwarded to the original callback with the slab.
//
// useUserBuffer(null) also crashes native (Buffer::HasInstance assertion), so
// detach only restores onread; it is called at socket close, when no further
// read can arrive. The slab stays installed on a dying handle.

const DEFAULT_SLAB_SIZE = 65536;

let warned = false;
function warnOnce() {
  if (!warned) {
    process.emitWarning(
      'ephemeralBuffers: socket handle does not support a user read buffer; ' +
      'falling back to the default read path',
      'UnsupportedWarning');
    warned = true;
  }
}

function describe(value) {
  if (value === null) {
    return 'null';
  }
  if (Buffer.isBuffer(value)) {
    return `a Buffer of length ${value.length}`;
  }
  if (Array.isArray(value)) {
    return 'an Array';
  }
  return `type ${typeof value}`;
}

function invalid(value) {
  const err = new TypeError(
    'The "options.ephemeralBuffers" property must be true, a positive integer, ' +
    `or a non-empty Buffer. Received ${describe(value)}`);
  err.code = 'ERR_INVALID_ARG_VALUE';
  return err;
}

// resolveSlab(option) -> Buffer | null. Called once per server, not per session:
// true allocates the default 64 KiB, a positive integer allocates that many
// octets with allocUnsafeSlow, a Buffer is used as-is (no allocation), and
// false/undefined/null keeps node's default read path.
function resolveSlab(option) {
  if (option === undefined || option === false || option === null) {
    return null;
  }
  if (option === true) {
    return Buffer.allocUnsafe(DEFAULT_SLAB_SIZE);
  }
  if (Buffer.isBuffer(option)) {
    if (option.length === 0) {
      throw invalid(option);
    }
    return option;
  }
  if (typeof option === 'number' && Number.isSafeInteger(option) && option > 0) {
    return Buffer.allocUnsafeSlow(option);
  }
  throw invalid(option);
}

// attachRead(socket, onData, slab) -> detach(), or null when the handle cannot
// take a user buffer (the caller then keeps its ordinary 'data' subscription).
function attachRead(socket, onData, slab) {
  const handle = socket && socket._handle;
  if (!handle || typeof handle.onread !== 'function' ||
      typeof handle.useUserBuffer !== 'function' ||
      typeof handle.readStop !== 'function' ||
      typeof handle.readStart !== 'function') {
    warnOnce();
    return null;
  }

  const orig = handle.onread;
  let last = socket.bytesRead;
  let detached = false;

  handle.useUserBuffer(slab);
  handle.onread = function onread() {
    if (detached) {
      return orig.call(this, slab);
    }
    const nread = socket.bytesRead - last;
    last = socket.bytesRead;
    if (nread > slab.length) {
      // Cannot happen with node's 64 KiB read size, but never hand out a view
      // past the slab if the accounting ever disagrees with the native read.
      warnOnce();
      onData(slab);
    } else if (nread > 0) {
      onData(slab.subarray(0, nread));
    } else {
      orig.call(this, slab);
    }
    return undefined;
  };
  if (!handle.reading) {
    handle.reading = true;
    handle.readStart();
  }

  return function detach() {
    if (detached) {
      return;
    }
    detached = true;
    handle.onread = orig;
  };
}

module.exports = { attachRead, resolveSlab };

'use strict';

// OPTIMIZATION.md item 99
function preshapeEvents(emitter, extra) {
  const events = {
    close: undefined,
    error: undefined,
    prefinish: undefined,
    finish: undefined,
    drain: undefined,
    data: undefined,
    end: undefined,
    readable: undefined
  };
  if (extra !== undefined) {
    for (let i = 0; i < extra.length; i++) {
      events[extra[i]] = undefined;
    }
  }
  emitter._events = events;
  emitter._eventsCount = 0;
}

// Header values safe to compare by strict equality: null and undefined included,
// arrays/objects/functions excluded (reference equality says nothing about contents).
function isPrimitive(v) {
  return v === null || (typeof v !== 'object' && typeof v !== 'function');
}

// node's internal/errors.js fixes the constructor by code; the default stays plain
// Error and callers opt into TypeError/RangeError where node uses one.
function errorOf(code, msg, Ctor = Error) {
  const err = new Ctor(msg);
  err.code = code;
  return err;
}

// TypeError shape for ORIGIN/ALTSVC validation: ERR_HTTP2_* are TypeErrors;
// ERR_INVALID_ARG_TYPE and ERR_OUT_OF_RANGE keep their codes and messages.
function extError(code, msg) {
  return errorOf(code, msg, TypeError);
}

module.exports = { preshapeEvents, isPrimitive, errorOf, extError };

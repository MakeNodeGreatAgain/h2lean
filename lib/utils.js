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

module.exports = { preshapeEvents, isPrimitive };

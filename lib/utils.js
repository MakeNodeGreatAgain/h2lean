'use strict';

// OPTIMIZATION.md item 99
function preshapeEvents(emitter) {
  emitter._events = {
    close: undefined,
    error: undefined,
    prefinish: undefined,
    finish: undefined,
    drain: undefined,
    data: undefined,
    end: undefined,
    readable: undefined
  };
  emitter._eventsCount = 0;
}

module.exports = { preshapeEvents };

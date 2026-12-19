// Readable techniques: the LONG-LIVED mixin beneath the readable half of both h2lean stream
// roles. This is permanent architecture, not a transitional shim: the session-side delivery
// gate and the role credit hook need session knowledge the node core does not have.
//
// Shape: methods only, copied onto Http2Stream.prototype by one Object.assign at module load.
// There is deliberately NO intermediate class in the prototype chain: Http2Stream extends
// native Readable directly. A measured intermediate class cost +0.0228 us/op on construction
// (x1.485; the extra constructor frame, half of it with the two reserved fields removed) --
// bench/micro/readable-layer-cost.js, same session, paired. The mixin keeps the techniques
// one-file owned while costing nothing per stream: an inherited prototype method is
// identical whether the class body declared it or Object.assign copied it.
//
// Deliberate differences from node's Readable, all loud rather than silent:
//   * stage A adds no pull-side technique: the only member is the no-op _read() stub, so
//     native machinery never throws ERR_METHOD_NOT_IMPLEMENTED through the server guard
//     (lib/server/Http2ServerStream.js) while the hand-rolled pull surface still runs.
//     Stage B replaces the stub with the session-queue pull and lands the gate here.
//   * Http2Stream's super() passes { autoDestroy: false, emitClose: false }: h2lean owns the
//     'end'/'close' emitters in lib/Http2Stream.js, so native autoDestroy and emitClose stay
//     off (ReadableState honours both keys, measured off v26.15.0 bundled readable.js).
//     allowHalfOpen is NOT a Readable option: each role sets the observable own property.
//   * technique state is instance fields, not mixin members: Http2Stream's constructor
//     reserves the _tick slot (session's tick route, never a global patch) and the gate
//     reset flag when stage B introduces them, keeping every stream on one hidden class.
'use strict';

const techniques = {
  _read() {}
};

module.exports = techniques;

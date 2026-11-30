// tools/probe-duplex-surface.js — measure node's ServerHttp2Stream Duplex surface.
//
// Prints a phase-by-phase transcript of every member the Duplex parity work has to
// reproduce (test/duplex-surface.test.js pins it): presence, getter values at each
// lifecycle moment, read()/push() semantics including the EOF error matrix,
// setEncoding, pipe/unpipe, and the readable iterator/helper set. Run against a live
// node:http2 server AND against h2lean in the same process:
//
//   node tools/probe-duplex-surface.js [h2lean]
//
// The output is a JSON object per section; diff the two arms by eye or through jq.
'use strict';

const impl = process.argv[2] === 'h2lean' ? require('../index') : require('node:http2');
const { Writable, Readable } = require('node:stream');

const NAMES = ['read', 'unpipe', 'setEncoding', 'setDefaultEncoding', 'push', 'writev',
  'compose', 'drop', 'every', 'filter', 'find', 'flatMap', 'forEach', 'iterator', 'map',
  'reduce', 'some', 'take', 'toArray', 'wrap', 'bufferSize', 'writableBuffer',
  'readableBuffer', 'readable', 'writable', 'writableEnded', 'writableFinished',
  'writableLength', 'writableNeedDrain', 'writableObjectMode', 'readableAborted',
  'readableDidRead', 'readableEncoding', 'readableEnded', 'readableFlowing',
  'readableHighWaterMark', 'readableLength', 'readableObjectMode', 'errored',
  'headRequest', 'cork', 'uncork', 'writableCorked', 'writableHighWaterMark',
  'asyncIterator', 'destroy', 'closed'];

const GETTERS = ['readable', 'writable', 'writableEnded', 'writableFinished',
  'writableLength', 'writableNeedDrain', 'writableObjectMode', 'readableAborted',
  'readableDidRead', 'readableEncoding', 'readableEnded', 'readableFlowing',
  'readableHighWaterMark', 'readableLength', 'readableObjectMode', 'errored',
  'headRequest', 'bufferSize', 'writableCorked', 'writableHighWaterMark'];

// One safe read per member: functions report "fn", values are JSON-clipped.
function snap(s) {
  const row = {};
  for (const n of GETTERS) {
    try {
      const v = s[n];
      row[n] = typeof v === 'function' ? 'fn'
        : v === undefined ? 'undef'
          : Buffer.isBuffer(v) ? 'buf:' + v.length
            : typeof v === 'object' && v !== null ? 'obj' : v;
    } catch (e) {
      row[n] = 'THROW ' + e.code;
    }
  }
  return row;
}

function tryCall(label, log, fn) {
  try {
    const v = fn();
    log[label] = v === undefined ? 'undefined' : String(v);
  } catch (e) {
    log[label] = 'THROW ' + e.code;
  }
}

async function sectionPresence() {
  // Every member's typeof, taken inside the 'stream' handler at the application point.
  return drive((s, log, finish) => {
    const pres = {};
    for (const n of NAMES) {
      try {
        pres[n] = typeof s[n];
      } catch (e) {
        pres[n] = 'THROW ' + e.code;
      }
    }
    pres[Symbol.asyncIterator] = typeof s[Symbol.asyncIterator];
    log.presence = pres;
    log.snapInitial = snap(s);
    s.destroy();
    setImmediate(finish);
  });
}

async function sectionPullPush() {
  // 'readable' + read()/read(n), then push before EOF, setEncoding, consume to end.
  // One pass only: pushing inside a repeating 'readable' handler re-fires the event.
  return drive((s, log, finish) => {
    const onReadable = () => {
      s.removeListener('readable', onReadable);
      tryCall('readWhole', log, () => {
        const c = s.read();
        return c === null ? 'null' : typeof c + ':' + c.length;
      });
      tryCall('readWhole2', log, () => {
        const c = s.read();
        return c === null ? 'null' : typeof c + ':' + c.length;
      });
      tryCall('read3', log, () => {
        const c = s.read(3);
        return c === null ? 'null' : typeof c + ':' + c.length;
      });
      log.snapAfterRead = snap(s);
      tryCall('pushBuf', log, () => s.push(Buffer.from('px')));
      tryCall('pushStr', log, () => s.push('pq'));
      log.snapAfterPush = snap(s);
      try {
        s.setEncoding('utf8');
        log.encApplied = String(s.readableEncoding);
      } catch (e) {
        log.encApplied = 'THROW ' + e.code;
      }
      const seen = [];
      s.on('data', (d) => seen.push(typeof d + ':' + d));
      s.on('end', () => {
        log.dataSeen = seen;
        log.snapEnd = snap(s);
        tryCall('pushAfterEnd', log, () => s.push(Buffer.from('zz')));
        tryCall('pushNullTwice', log, () => s.push(null));
        s.destroy();
      });
      s.on('error', (e) => {
        log.dataSeen = seen;
        log.pushErr = e.code;
        log.snapError = snap(s);
        s.destroy();
      });
      s.on('close', () => finish());
      s.resume();
    };
    s.on('readable', onReadable);
    s.respond({ ':status': 200 });
  }, 'aaa');
}

async function sectionWritable() {
  // write()/end() side: the writable getters around a real body and after end.
  return drive((s, log, finish) => {
    s.resume();
    s.on('readable', () => {});
    s.respond({ ':status': 200 });
    log.snapBare = snap(s);
    tryCall('wReturn', log, () => String(s.write(Buffer.alloc(4096, 'a'))));
    log.snapAfterWrite = snap(s);
    tryCall('setDefault', log, () => String(s.setDefaultEncoding('utf8')));
    tryCall('wStr', log, () => String(s.write('tail')));
    s.end();
    log.snapEnding = snap(s);
    s.on('finish', () => {
      log.snapFinish = snap(s);
      s.on('close', () => finish());
      s.destroy();
    });
    s.on('error', (e) => {
      log.err = e.code;
      s.on('close', () => finish());
    });
  });
}

async function sectionPipe() {
  // pipe to a Writable, unpipe after two chunks, timeline of dest events.
  return drive((s, log, finish) => {
    const chunks = [];
    const dest = new Writable({
      write(c, e, cb) {
        chunks.push(c.length);
        cb();
      }
    });
    dest.on('unpipe', () => log.destUnpiped = true);
    s.respond({ ':status': 200 });
    const r = s.pipe(dest);
    log.pipeReturnSame = r === dest;
    log.isPipedGetter = typeof dest.listenerCount === 'function';
    s.once('data', () => {
      // Stream.prototype.pipe owns the data listener; unpipe must detach it.
      tryCall('unpipe', log, () => {
        s.unpipe(dest);
        return 'ok';
      });
      log.destListenersAfter = dest.listenerCount('data');
      s.on('data', (d) => chunks.push('own:' + d.length));
      s.on('end', () => {
        s.destroy();
      });
      s.on('close', () => {
        log.chunkCount = chunks.length;
        finish();
      });
      s.resume();
    });
  }, 'hello again', { chunkAt: 2 });
}

async function sectionIterator() {
  // for-await, Symbol.asyncIterator, and the helper set on a known body.
  return drive(async (s, log, finish) => {
    s.respond({ ':status': 200 });
    log.hasAsyncIterator = typeof s[Symbol.asyncIterator];
    log.hasIteratorFn = typeof s.iterator;
    const got = [];
    try {
      for await (const c of s) {
        got.push(c.length !== undefined ? c.length : String(c).length);
      }
      log.forAwait = got;
    } catch (e) {
      log.forAwaitErr = e.code;
    }
    log.snapAfterAwait = snap(s);
    finish();
  }, 'iter body');
}

async function sectionMerge() {
  // read(n) across two queued chunks: merging, remainder, readableLength, nudge.
  // The body arrives as two DATA frames in one read batch, so by the first
  // 'readable' both chunks are queued.
  return drive((s, log, finish) => {
    let passes = 0;
    let timerFired = false;
    const dataEvents = [];
    const onReadable = () => {
      passes++;
      if (!timerFired) {
        log.nudgeOrArrivalAtPass = passes; // extra 'readable' BEFORE the timer = a nudge
      }
      log.snapReadablePass = snap(s);
      if (passes === 1) {
        // Attach the data sink only now: a 'data' listener before the first read
        // would put the stream in flowing mode and empty the buffer under read().
        s.on('data', (d) => dataEvents.push('buf:' + d.length));
        // Consume 4 of the queued octets and WAIT: if a partial consume nudges a
        // second 'readable', pass 2 runs on the nudge, otherwise the timer calls it.
        tryCall('read4a', log, () => {
          const c = s.read(4);
          return c === null ? 'null' : typeof c + ':' + c.length + ':' + c;
        });
        log.lenAfterRead4a = s.readableLength;
        setTimeout(() => {
          timerFired = true;
          log.dataAfterRead4a = dataEvents.slice();
          if (passes === 1) {
            onReadable();
          } else {
            log.timerLate = passes;
          }
        }, 100).unref();
        return;
      }
      if (passes === 2) {
        s.removeListener('readable', onReadable);
        log.lenAtPass2 = s.readableLength;
      }
      tryCall('read4b', log, () => {
        const c = s.read(4);
        return c === null ? 'null' : typeof c + ':' + c.length + ':' + c;
      });
      log.lenAfterRead4b = s.readableLength;
      tryCall('readRest', log, () => {
        const c = s.read();
        return c === null ? 'null' : typeof c + ':' + c.length + ':' + c;
      });
      log.lenAfterRest = s.readableLength;
      log.dataEvents = dataEvents.slice();
      log.snapFlowAfterReads = { flowing: s.readableFlowing, didRead: s.readableDidRead };
      log.snapAfterMerge = snap(s);
      s.on('end', () => {
        log.readablePasses = passes;
        s.destroy();
      });
      s.on('close', () => finish());
    };
    s.on('readable', onReadable);
    s.respond({ ':status': 200 });
  }, 'hello world body', { chunkAt: 5 });
}

async function sectionDestroyMid() {
  // Getters after destroy() with data half-read: readableAborted, errored, both halves.
  return drive((s, log, finish) => {
    s.on('data', () => {
      s.pause();
      tryCall('read1', log, () => {
        const c = s.read(1);
        return c === null ? 'null' : 'buf:' + c.length;
      });
      log.snapPaused = snap(s);
      s.destroy();
    });
    s.on('close', () => {
      log.snapDestroyed = snap(s);
      tryCall('readAfterDestroy', log, () => String(s.read()));
      tryCall('pushAfterDestroy', log, () => String(s.push(Buffer.from('x'))));
      finish();
    });
    s.respond({ ':status': 200 });
  }, 'mid body here');
}

async function sectionHelperShapes() {
  // What the non-consuming helpers RETURN (constructor names), without draining the stream.
  return drive((s, log, finish) => {
    s.resume();
    const sink = (o) => {
      if (o && typeof o.on === 'function') {
        o.on('error', () => {});
      }
      return o;
    };
    const name = (o) => (o === null || o === undefined) ? String(o)
      : (typeof o === 'function' ? 'fn' : o.constructor ? o.constructor.name : typeof o);
    tryCall('map', log, () => name(sink(s.map((x) => x))));
    tryCall('filter', log, () => name(sink(s.filter(() => true))));
    tryCall('drop', log, () => name(sink(s.drop(1))));
    tryCall('take', log, () => name(sink(s.take(1))));
    tryCall('flatMap', log, () => name(sink(s.flatMap((x) => [x]))));
    tryCall('iterator', log, () => {
      const it = s.iterator();
      return name(it) + '/asyncIt:' + typeof it[Symbol.asyncIterator];
    });
    tryCall('compose', log, () => name(sink(s.compose((src) => src))));
    tryCall('wrap', log, () => {
      try {
        const w = s.wrap(Readable.from([Buffer.from('qw')]));
        return name(sink(w)) + '/isS:' + (w === s);
      } catch (err) {
        return 'WRAP-ERR ' + err.message;
      }
    });
    log.snapAfterLazy = snap(s);
    s.destroy();
    setImmediate(finish);
  }, 'helper body');
}

async function sectionConsumers() {
  // Each draining helper needs its own stream: toArray, forEach, find, some, every, reduce.
  const shapes = {
    toArray: async (s) => {
      const a = await s.toArray();
      return 'arr:' + a.length + ':' + a.map((c) => c.constructor.name + ':' + c.length).join(',');
    },
    forEach: async (s) => {
      let n = 0;
      const r = s.forEach((c) => {
        n += c.length;
      });
      return name(r) + '/after:' + (typeof r.then === 'function' ? await r : r) + ':' + n;
    },
    find: (s) => s.find(() => true),
    some: (s) => s.some((c) => c.length > 0),
    every: (s) => s.every((c) => c.length > 100),
    reduce: (s) => s.reduce((a, c) => a + c.length, 0)
  };
  function name(o) {
    return o === null || o === undefined ? String(o) : (typeof o === 'function' ? 'fn' : o.constructor ? o.constructor.name : typeof o);
  }
  const out = {};
  for (const [key, fn] of Object.entries(shapes)) {
    out[key] = await drive((s, log, finish) => {
      s.resume();
      s.respond({ ':status': 200 });
      Promise.resolve(fn(s))
        .then((v) => {
          log.result = v === undefined ? 'undefined'
            : Buffer.isBuffer(v) ? 'buf:' + v.length + ':' + v
              : typeof v + ':' + String(v);
          log.snapAfter = snap(s);
        })
        .catch((e) => {
          log.err = e.code;
        })
        .finally(() => {
          s.destroy(); setImmediate(finish);
        });
    }, 'reduce over body');
    delete out[key].watchdog;
  }
  return out;
}

async function sectionHead() {
  // headRequest on a HEAD versus a GET request.
  return drive((s, log, finish) => {
    log.headRequestValue = s.headRequest;
    log.snapHead = snap(s);
    s.destroy();
    setImmediate(finish);
  }, null, { method: 'HEAD' });
}

// ---- the driver ------------------------------------------------------------

function drive(handler, body, opts = {}) {
  return new Promise((resolve) => {
    const log = {};
    let resolved = false;
    let client;
    const srv = impl.createServer();
    const finish = () => {
      if (resolved) {
        return;
      }
      resolved = true;
      srv.close();
      if (client) {
        client.destroy();
      }
      resolve(log);
    };
    srv.on('stream', (s) => {
      s.on('error', () => {});
      try {
        handler(s, log, finish);
      } catch (e) {
        log.handlerThrow = String(e && e.message);
        finish();
      }
    });
    srv.listen(0, '127.0.0.1', () => {
      client = impl.connect(`http://127.0.0.1:${srv.address().port}`);
      client.on('error', () => {});
      const req = client.request({
        ':method': opts.method || 'POST',
        ':path': '/'
      });
      req.on('error', () => {});
      if (body === null) {
        req.end();
      } else if (opts.chunkAt) {
        req.write(body.slice(0, opts.chunkAt));
        req.end(body.slice(opts.chunkAt));
      } else {
        req.end(body === undefined ? '' : body);
      }
    });
    setTimeout(() => {
      if (!resolved) {
        log.watchdog = true;
        finish();
      }
    }, 3000);
  });
}

async function main() {
  const only = process.env.PROBE_ONLY ? process.env.PROBE_ONLY.split(',') : null;
  const sections = {
    presence: sectionPresence,
    pullPush: sectionPullPush,
    writable: sectionWritable,
    pipe: sectionPipe,
    merge: sectionMerge,
    destroyMid: sectionDestroyMid,
    helperShapes: sectionHelperShapes,
    consumers: sectionConsumers,
    iterator: sectionIterator,
    head: sectionHead
  };
  const out = {};
  for (const [key, fn] of Object.entries(sections)) {
    if (!only || only.includes(key)) {
      out[key] = await fn();
    }
  }
  console.log(JSON.stringify(out, null, 1));
}

main().then(() => process.exit(0), (e) => {
  console.error(e);
  process.exit(1);
});

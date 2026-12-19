// Opt-in ephemeralBuffers: the server reads socket bytes into one reusable slab
// and hands streams borrowed views. The default path is untouched node parity.
//
// The overwrite tests use a PING/ACK fence after every write: the ACK proves the
// server has already processed that write, so the next one lands in a fresh read
// at the same slab offset. Without the fence two writes could coalesce and the
// test would pass without exercising the reuse at all.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const net = require('node:net');
const f = require('../lib/frames');
const h2lean = require('../index');
const { attachRead } = require('../lib/socket-read');
const { listen, closeServer } = require('./diff-harness');

const REQ = Buffer.concat([
  Buffer.from([0x83, 0x84, 0x86]),
  Buffer.from([0x00, 10, ...Buffer.from(':authority', 'latin1'), 9,
    ...Buffer.from('localhost', 'latin1')])
]);

function frame(type, flags, sid, payload) {
  const head = Buffer.alloc(f.HEADER_LEN);
  f.writeHeader(head, 0, payload.length, type, flags, sid);
  return Buffer.concat([head, payload]);
}

const preface = Buffer.concat([
  f.PREFACE,
  frame(f.SETTINGS, 0, 0, Buffer.alloc(0)),
  frame(f.HEADERS, f.F_END_HEADERS, 1, REQ)
]);
const ping = (tag) => frame(f.PING, 0, 0,
  Buffer.from(tag.padEnd(8, '\0'), 'latin1'));
const data = (bytes) => frame(f.DATA, 0, 1, Buffer.from(bytes, 'latin1'));

// Each step is { send, wait }: send the bytes, then wait for a PING ACK before
// the next step. `inspect(seen)` runs after the last ACK, before teardown.
function run(steps, onStream, options, inspect) {
  return new Promise((resolve, reject) => {
    const srv = h2lean.createServer(options);
    const seen = { chunks: [], stream: null, headers: null, pings: [] };
    srv.on('stream', (stream, headers) => {
      seen.stream = stream;
      stream.on('error', () => {});
      onStream(stream, seen, headers);
    });
    srv.on('session', (s) => s.on('error', () => {}));
    srv.on('error', reject);
    listen(srv).then((port) => {
      const sock = net.connect(port, '127.0.0.1');
      sock.on('error', () => {});
      const timer = setTimeout(() => {
        sock.destroy();
        closeServer(srv).then(() => reject(new Error('ephemeralBuffers exchange timed out')), reject);
      }, 5000);
      let acc = Buffer.alloc(0);
      let step = 0;
      let awaiting = false;
      const finish = () => {
        clearTimeout(timer);
        let result;
        try {
          result = inspect ? inspect(seen) : seen;
        } catch (e) {
          sock.destroy();
          closeServer(srv).then(() => reject(e), reject);
          return;
        }
        sock.destroy();
        closeServer(srv).then(() => resolve(result), reject);
      };
      const sendStep = () => {
        if (step >= steps.length) {
          finish();
          return;
        }
        const s = steps[step++];
        awaiting = s.wait === true;
        sock.write(s.send);
        if (!awaiting && s.delay) {
          setTimeout(sendStep, s.delay);
        }
      };
      sock.on('data', (d) => {
        acc = Buffer.concat([acc, d]);
        for (;;) {
          if (acc.length < f.HEADER_LEN) {
            break;
          }
          f.readHeader(acc, 0);
          const len = f.FH_LEN, type = f.FH_TYPE, flags = f.FH_FLAGS;
          if (acc.length < f.HEADER_LEN + len) {
            break;
          }
          acc = acc.subarray(f.HEADER_LEN + len);
          if (type === f.PING) {
            seen.pings.push(acc.length);
          }
          if (type === f.PING && (flags & f.F_ACK) && awaiting) {
            awaiting = false;
            sendStep();
          }
        }
      });
      sock.on('connect', sendStep);
    }, reject);
  });
}

// Two independent connections against one server, each fenced by a PING ACK so
// its DATA chunk is captured before the other connection's read can reuse the
// slab. Each connection opens exactly one stream, so the first chunk of each
// stream is enough to compare the slabs they borrow.
function runTwo(options) {
  return new Promise((resolve, reject) => {
    const srv = h2lean.createServer(options);
    const seen = [null, null];
    let streams = 0;
    srv.on('stream', (stream) => {
      const i = streams++;
      stream.on('error', () => {});
      stream.on('data', (d) => {
        if (seen[i] === null) {
          seen[i] = d;
        }
      });
    });
    srv.on('session', (s) => s.on('error', () => {}));
    srv.on('error', reject);
    listen(srv).then((port) => {
      let done = 0;
      const finish = () => {
        if (++done === 2) {
          closeServer(srv).then(() => resolve(seen), reject);
        }
      };
      for (let i = 0; i < 2; i++) {
        const sock = net.connect(port, '127.0.0.1');
        sock.on('error', () => {});
        let acc = Buffer.alloc(0);
        let step = 0;
        let awaiting = false;
        const sendStep = () => {
          if (step === 0) {
            sock.write(Buffer.concat([preface, ping('c0')]));
            step = 1;
            awaiting = true;
          } else if (step === 1) {
            sock.write(Buffer.concat([data(A), ping('c1')]));
            step = 2;
            awaiting = true;
          } else {
            sock.destroy();
            finish();
          }
        };
        sock.on('data', (d) => {
          acc = Buffer.concat([acc, d]);
          for (;;) {
            if (acc.length < f.HEADER_LEN) {
              break;
            }
            f.readHeader(acc, 0);
            const len = f.FH_LEN, type = f.FH_TYPE, flags = f.FH_FLAGS;
            if (acc.length < f.HEADER_LEN + len) {
              break;
            }
            acc = acc.subarray(f.HEADER_LEN + len);
            if (type === f.PING && (flags & f.F_ACK) && awaiting) {
              awaiting = false;
              sendStep();
            }
          }
        });
        sock.on('connect', sendStep);
      }
    }, reject);
  });
}

const A = 'AAAAAAAA', B = 'BBBBBBBB';
const borrowSteps = [
  { send: Buffer.concat([preface, ping('f0')]), wait: true },
  { send: Buffer.concat([data(A), ping('f1')]), wait: true },
  { send: Buffer.concat([data(B), ping('f2')]), wait: true }
];

test('opt-in true: a retained DATA chunk is overwritten by the next read', async () => {
  const got = await run(borrowSteps, (stream, seen) => {
    stream.on('data', (d) => {
      if (seen.chunks.length === 0) {
        seen.chunks.push(d);
      }
    });
  }, { ephemeralBuffers: true }, (seen) => seen.chunks[0].toString('latin1'));
  assert.strictEqual(got, B);
});

test('default: a retained DATA chunk keeps its original bytes', async () => {
  const got = await run(borrowSteps, (stream, seen) => {
    stream.on('data', (d) => {
      if (seen.chunks.length === 0) {
        seen.chunks.push(d);
      }
    });
  }, undefined, (seen) => seen.chunks[0].toString('latin1'));
  assert.strictEqual(got, A);
});

test('stream-level false copies before flowing delivery', async () => {
  const got = await run(borrowSteps, (stream, seen) => {
    stream.borrowBuffers = false;
    stream.on('data', (d) => {
      if (seen.chunks.length === 0) {
        seen.chunks.push(d);
      }
    });
  }, { ephemeralBuffers: true }, (seen) => seen.chunks[0].toString('latin1'));
  assert.strictEqual(got, A);
});

test('stream-level true alone has no effect without the session flag', async () => {
  const got = await run(borrowSteps, (stream, seen) => {
    stream.borrowBuffers = true;
    stream.on('data', (d) => {
      if (seen.chunks.length === 0) {
        seen.chunks.push(d);
      }
    });
  }, undefined, (seen) => seen.chunks[0].toString('latin1'));
  assert.strictEqual(got, A);
});

test('paused stream with stream-level false keeps the queued chunk', async () => {
  const got = await run(borrowSteps, (stream, _seen) => {
    stream.borrowBuffers = false;
    // no reader: both chunks go through _pending
  }, { ephemeralBuffers: true }, (seen) => {
    // node's own read() boundaries differ by version: v22/24's howMuchToRead has no
    // buffer fast path and concatenates every buffered chunk, v26 returns one chunk per
    // call. Pin the total bytes, which is stable across versions, not the boundaries.
    const parts = [];
    let c;
    while ((c = seen.stream.read()) !== null) {
      parts.push(c.toString('latin1'));
    }
    return parts.join('');
  });
  assert.strictEqual(got, A + B);
});

test('split HEADERS block survives slab reuse', async () => {
  // A block split across reads must use CONTINUATION: a HEADERS frame without
  // END_HEADERS, then a CONTINUATION carrying the rest. The PING fence proves
  // the first half was read before the second arrives, so they cannot coalesce.
  const cut = 12;
  const steps = [
    { send: Buffer.concat([f.PREFACE, frame(f.SETTINGS, 0, 0, Buffer.alloc(0)),
      frame(f.HEADERS, 0, 1, REQ.subarray(0, cut)),
      frame(f.CONTINUATION, 0, 1, REQ.subarray(cut, cut + 4))]), delay: 50 },
    { send: Buffer.concat([frame(f.CONTINUATION, f.F_END_HEADERS, 1,
      REQ.subarray(cut + 4)), ping('h1')]), wait: true }
  ];
  const got = await run(steps, (stream, _seen, headers) => {
    _seen.headers = headers;
  }, { ephemeralBuffers: true }, (seen) => seen.headers);
  assert.ok(got, 'the split block must decode');
  assert.strictEqual(got[':method'], 'POST');
  assert.strictEqual(got[':authority'], 'localhost');
});

test('PING payload stays intact with the option on', async () => {
  const srv = h2lean.createServer({ ephemeralBuffers: true });
  const seen = [];
  srv.on('session', (s) => {
    s.on('ping', (payload) => seen.push(payload.toString('latin1')));
    s.on('error', () => {});
  });
  srv.on('error', () => {});
  const port = await listen(srv);
  await new Promise((resolve, reject) => {
    const sock = net.connect(port, '127.0.0.1');
    sock.on('error', () => {});
    const timer = setTimeout(() => {
      sock.destroy();
      reject(new Error('ping exchange timed out'));
    }, 5000);
    let acc = Buffer.alloc(0);
    let n = 0;
    sock.on('data', (d) => {
      acc = Buffer.concat([acc, d]);
      for (;;) {
        if (acc.length < f.HEADER_LEN) {
          break;
        }
        f.readHeader(acc, 0);
        const len = f.FH_LEN, type = f.FH_TYPE, flags = f.FH_FLAGS;
        if (acc.length < f.HEADER_LEN + len) {
          break;
        }
        acc = acc.subarray(f.HEADER_LEN + len);
        if (type === f.PING && (flags & f.F_ACK)) {
          if (++n === 2) {
            clearTimeout(timer);
            sock.destroy();
            resolve();
          }
        }
      }
    });
    sock.on('connect', () => {
      sock.write(Buffer.concat([f.PREFACE,
        frame(f.SETTINGS, 0, 0, Buffer.alloc(0)),
        ping('PINGONE'), ping('PINGTWO')]));
    });
  });
  await closeServer(srv);
  assert.deepStrictEqual(seen, ['PINGONE\0', 'PINGTWO\0']);
});

test('unsupported handle warns once and falls back to the data path', async () => {
  const warnings = [];
  const onWarning = (w) => warnings.push(w);
  process.on('warning', onWarning);
  try {
    const stub = {
      bytesRead: 0,
      _handle: { onread() {}, readStop() {}, readStart() {} }
    };
    assert.strictEqual(attachRead(stub, () => {}), null);
    assert.strictEqual(attachRead(stub, () => {}), null);
    await new Promise((r) => setImmediate(r));
    assert.strictEqual(warnings.length, 1);
    assert.match(warnings[0].message, /ephemeralBuffers/);
  } finally {
    process.removeListener('warning', onWarning);
  }
});

test('true: every connection borrows the same server slab', async () => {
  const [a, b] = await runTwo({ ephemeralBuffers: true });
  assert.ok(a && b, 'both connections must deliver a DATA chunk');
  assert.strictEqual(a.buffer, b.buffer);
});

test('number: the slab size caps each read', async () => {
  const payload = 'C'.repeat(64);
  const steps = [
    { send: Buffer.concat([preface, ping('n0')]), wait: true },
    { send: Buffer.concat([
      frame(f.DATA, 0, 1, Buffer.from(payload, 'latin1')), ping('n1')]), wait: true }
  ];
  const chunks = await run(steps, (stream, seen) => {
    // Copy inside the callback: the shared slab is overwritten by the next read.
    stream.on('data', (d) => seen.chunks.push(Buffer.from(d)));
  }, { ephemeralBuffers: 16 }, (seen) => seen.chunks);
  assert.ok(chunks.length > 1, 'a 64-byte payload must span several 16-byte reads');
  assert.ok(chunks.every((c) => c.length <= 16), 'no chunk may exceed the slab');
  assert.strictEqual(Buffer.concat(chunks).toString('latin1'), payload);
});

test('Buffer: the caller-owned buffer is used as-is', async () => {
  const slab = Buffer.alloc(4096);
  const [a, b] = await runTwo({ ephemeralBuffers: slab });
  assert.ok(a && b, 'both connections must deliver a DATA chunk');
  for (const chunk of [a, b]) {
    assert.strictEqual(chunk.buffer, slab.buffer);
    assert.ok(chunk.byteOffset >= slab.byteOffset);
    assert.ok(chunk.byteOffset + chunk.length <= slab.byteOffset + slab.length);
  }
});

test('invalid option values throw at createServer', () => {
  for (const bad of [0, -1, 1.5, NaN, Infinity, 'yes', {}, [],
    new Uint8Array(8), Buffer.alloc(0)]) {
    assert.throws(() => h2lean.createServer({ ephemeralBuffers: bad }),
      (err) => err.code === 'ERR_INVALID_ARG_VALUE', `value ${String(bad)}`);
  }
});

test('invalid option values throw at performServerHandshake', () => {
  assert.throws(() => h2lean.performServerHandshake(new net.Socket(),
    { ephemeralBuffers: 0 }), (err) => err.code === 'ERR_INVALID_ARG_VALUE');
});

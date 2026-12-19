// Ports of node's `test/parallel/test-stream-readable-*.js` readable-contract scenarios
// onto an HTTP/2 response stream, plus the mixed-consumer matrix from §7. Source revision:
// node v26.15.0's bundled internal/streams/readable.js and the test-stream-* files read at
// that revision.
//
// Adaptations: the upstream tests drive a plain Readable; here the readable is an HTTP/2
// stream fed by a raw peer so frame timing (one burst vs one frame per turn) is under the
// test's control. `common` helpers are replaced by bounded promises and recorded facts, and
// every scenario runs against node:http2 and h2lean with the same consumer. Node's measured
// transcript is pinned first, so a moved node verdict fails the node arm before h2lean's.
// The generated `date` header is never compared. These live in test/upstream/
// with the existing test-http2-* ports, so the npm test glob picks them up unchanged.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const net = require('node:net');
const http2 = require('node:http2');
const h2lean = require('../../index');
const f = require('../../lib/frames');

function frame(type, flags, sid, payload) {
  const out = Buffer.alloc(f.HEADER_LEN + payload.length);
  f.writeHeader(out, 0, payload.length, type, flags, sid);
  payload.copy(out, f.HEADER_LEN);
  return out;
}

// A raw peer that answers the first HEADERS with a response and a body. `chunks` are Buffers;
// `gap` is the delay between them (0 = one socket write, i.e. one read batch). The last chunk
// carries END_STREAM. No SETTINGS knobs are touched, so both stacks see the same window.
function rawServer(chunks, gap) {
  return new Promise((resolve) => {
    const sockets = [];
    const srv = net.createServer((sock) => {
      sockets.push(sock);
      sock.on('error', () => {});
      sock.write(frame(f.SETTINGS, 0, 0, Buffer.alloc(0)));
      let preface = false;
      let rest = Buffer.alloc(0);
      let sent = false;
      sock.on('data', (d) => {
        rest = Buffer.concat([rest, d]);
        if (!preface) {
          if (rest.length < f.PREFACE_LEN) {
            return;
          }
          preface = true;
          rest = rest.subarray(f.PREFACE_LEN);
        }
        if (sent) {
          return;
        }
        let off = 0;
        while (off + f.HEADER_LEN <= rest.length) {
          const len = (rest[off] << 16) | (rest[off + 1] << 8) | rest[off + 2];
          const type = rest[off + 3];
          if (off + f.HEADER_LEN + len > rest.length) {
            break;
          }
          off += f.HEADER_LEN + len;
          if (type === f.HEADERS) {
            sent = true;
            sock.write(frame(f.HEADERS, f.F_END_HEADERS, 1, Buffer.from([0x88])));
            let i = 0;
            const send = () => {
              if (i === chunks.length) {
                return;
              }
              const last = i === chunks.length - 1;
              sock.write(frame(f.DATA, last ? f.F_END_STREAM : 0, 1, chunks[i++]));
              if (gap > 0 && !last) {
                setTimeout(send, gap);
              } else {
                send();
              }
            };
            send();
            break;
          }
        }
        rest = rest.subarray(off);
      });
    });
    srv.listen(0, '127.0.0.1', () => resolve({ srv, sockets }));
  });
}

// Connect an implementation to the raw peer and apply `consume(stream, facts)` to the
// response stream. The transcript is whatever the consumer recorded; a deadline bounds it.
async function run(impl, chunks, gap, consume) {
  const { srv, sockets } = await rawServer(chunks, gap);
  try {
    const facts = { events: [], chunks: [], errors: [] };
    const sess = impl.connect(`http://127.0.0.1:${srv.address().port}`);
    sess.on('error', (e) => facts.errors.push(e.code || e.message));
    const req = sess.request({ ':path': '/' });
    req.on('error', (e) => facts.errors.push(e.code || e.message));
    req.on('response', () => facts.events.push('response'));
    await new Promise((resolve) => {
      let done = false;
      const finish = () => {
        if (!done) {
          done = true;
          resolve();
        }
      };
      req.on('close', () => {
        facts.events.push('close');
        finish();
      });
      Promise.resolve(consume(req, facts)).then(finish, (err) => {
        facts.errors.push(err.code || err.message);
        finish();
      });
      setTimeout(finish, 500);
    });
    sess.destroy();
    return facts;
  } finally {
    for (const s of sockets) {
      s.destroy();
    }
    srv.close();
  }
}

// Both arms, node pinned first. `expected` is node's measured transcript; the h2lean arm must
// match it exactly, and the pin is applied to node so a moved verdict fails visibly.
async function both(label, chunks, gap, consume, expected) {
  const native = await run(http2, chunks, gap, consume);
  const ours = await run(h2lean, chunks, gap, consume);
  assert.deepStrictEqual(native, expected, `${label}: node's measured transcript moved`);
  assert.deepStrictEqual(ours, native, `${label}: h2lean differs from node`);
}

const BODY = [Buffer.from('alpha'), Buffer.from('bravo'), Buffer.from('charlie')];

test('stream readable contract: data delivery and flowing transition', async () => {
  await both('data', BODY, 0, (stream, facts) => new Promise((resolve) => {
    stream.on('data', (c) => facts.chunks.push(c.toString()));
    stream.on('end', () => {
      facts.events.push('end');
      resolve();
    });
  }), {
    events: ['response', 'end', 'close'], chunks: ['alpha', 'bravo', 'charlie'], errors: []
  });
});

test('stream readable contract: pause holds, resume replays in order', async () => {
  await both('pause/resume', BODY, 5, (stream, facts) => new Promise((resolve) => {
    stream.on('data', (c) => {
      facts.chunks.push(c.toString());
      if (facts.chunks.length === 1) {
        stream.pause();
        facts.events.push(`paused:${stream.isPaused()}`);
        setTimeout(() => stream.resume(), 20);
      }
    });
    stream.on('end', () => {
      facts.events.push('end');
      resolve();
    });
  }), {
    events: ['response', 'paused:true', 'end', 'close'],
    chunks: ['alpha', 'bravo', 'charlie'], errors: []
  });
});

test('stream readable contract: unshift returns a chunk at the head', async () => {
  await both('unshift', BODY, 5, (stream, facts) => new Promise((resolve) => {
    stream.on('data', (c) => {
      facts.chunks.push(c.toString());
      if (facts.chunks.length === 1) {
        stream.unshift(Buffer.from('head'));
      }
    });
    stream.on('end', () => {
      facts.events.push('end');
      resolve();
    });
  }), {
    events: ['response', 'end', 'close'],
    chunks: ['alpha', 'head', 'bravo', 'charlie'], errors: []
  });
});

test('stream readable contract: setEncoding splits a multibyte character', async () => {
  const euro = Buffer.from('\u20ac', 'utf8'); // three octets
  const parts = [euro.subarray(0, 1), euro.subarray(1, 2), euro.subarray(2)];
  await both('setEncoding', parts, 5, (stream, facts) => new Promise((resolve) => {
    stream.setEncoding('utf8');
    stream.on('data', (c) => facts.chunks.push(c));
    stream.on('end', () => {
      facts.events.push('end');
      resolve();
    });
  }), {
    events: ['response', 'end', 'close'], chunks: ['\u20ac'], errors: []
  });
});

test('stream readable contract: readableDidRead and readableFlowing checkpoints', async () => {
  await both('getters', BODY, 5, (stream, facts) => new Promise((resolve) => {
    facts.events.push(`before:${stream.readableDidRead}:${stream.readableFlowing}`);
    stream.on('data', (c) => {
      facts.chunks.push(c.toString());
      if (facts.chunks.length === 1) {
        facts.events.push(`during:${stream.readableDidRead}:${stream.readableFlowing}`);
      }
    });
    stream.on('end', () => {
      facts.events.push(`end:${stream.readableDidRead}:${stream.readableFlowing}`);
      resolve();
    });
  }), {
    events: ['before:false:null', 'response', 'during:true:true', 'end:true:true', 'close'],
    chunks: ['alpha', 'bravo', 'charlie'], errors: []
  });
});

// §7 item 4: both attachment orders, first-event identity, and read() inside 'readable'.
// The exact number of 'readable' emissions is timing-dependent (CONTRIBUTING.md §2), so the
// pin is the first event after 'response' and the ordered chunks both consumers observe.
test('stream readable contract: mixed readable+data consumers', async () => {
  await both('readable-then-data', BODY, 5, (stream, facts) => new Promise((resolve) => {
    stream.on('readable', () => {
      if (facts.events.indexOf('readable') === -1) {
        facts.events.push('readable');
      }
      let c;
      while ((c = stream.read()) !== null) {
        facts.chunks.push(c.toString());
      }
    });
    stream.on('data', (c) => facts.chunks.push(`data:${c.toString()}`));
    stream.on('end', () => {
      facts.events.push('end');
      resolve();
    });
  }), {
    events: ['response', 'readable', 'end', 'close'],
    chunks: ['data:alpha', 'alpha', 'data:bravo', 'bravo', 'data:charlie', 'charlie'], errors: []
  });

  await both('data-then-readable', BODY, 5, (stream, facts) => new Promise((resolve) => {
    stream.on('data', (c) => facts.chunks.push(`data:${c.toString()}`));
    stream.on('readable', () => {
      if (facts.events.indexOf('readable') === -1) {
        facts.events.push('readable');
      }
      let c;
      while ((c = stream.read()) !== null) {
        facts.chunks.push(`readable:${c.toString()}`);
      }
    });
    stream.on('end', () => {
      facts.events.push('end');
      resolve();
    });
  }), {
    events: ['response', 'readable', 'end', 'close'],
    chunks: ['data:alpha', 'readable:alpha', 'data:bravo', 'readable:bravo',
      'data:charlie', 'readable:charlie'], errors: []
  });
});

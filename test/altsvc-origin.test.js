// Differential test for ORIGIN (RFC 8336) and ALTSVC (RFC 7838), both directions.
//
// Node's own behaviour is the reference (AGENTS.md §3): every case runs the same probe
// against `node:http2` and against h2lean and compares what the peer sees -- thrown-error
// codes, event arguments, or the numeric origin set -- so a difference is a bug in one of
// the two stacks, not an artefact of the test.
//
// Scope notes, from node's core.js read in this file's session:
//   * altsvc()/origin() are defined on `ServerHttp2Session` only. h2lean matches that
//     placement. The client session never exposes the methods.
//   * Receive callbacks (`onAltSvc`, `onOrigin`) are wired on the client only:
//     nghttp2 excludes the server case for ALTSVC and connect() alone sets
//     kMaxOriginSetSize. onOrigin is also gated on `session.encrypted`, so every
//     ORIGIN-receive case here uses TLS. ALTSVC receive is not gated, so h2c works.
//   * `session.originSet` getter is gated by `encrypted`; over h2c it reads
//     undefined on both stacks.
//   * Node's `altsvc(alt)` with neither originOrStream nor stream id ABORTS (a C++ CHECK in
//     node_http2.cc). h2lean throws ERR_HTTP2_ALTSVC_INVALID_ORIGIN for that single call
//     (documented in lib/server/Http2ServerSession.js beside checkAltSvc). That degenerate case is NOT
//     exercised here -- the probe cannot see node's process abort and still continue.
const test = require('node:test');
const assert = require('node:assert');
const tls = require('node:tls');
const http2 = require('node:http2');
const h2lean = require('../index');
const f = require('../lib/frames');
const { ORIGIN_SET_CAP } = require('./node-version');
const certificates = require('./fixtures-tls');

// The self-signed pair through the generator, not a raw read of out/*.pem: the pair is
// named after the process that creates it and unlinked once the bytes are in memory, so
// there is nothing stable here to read (see the concurrency note in fixtures-tls.js). A
// direct readFileSync threw ENOENT on the CI matrix for the majors where no earlier test
// had generated the pair yet.
const { key: TLS_KEY, cert: TLS_CERT } = certificates();

// -- argument validation parity --------------------------------------------

// Same list of bad/good calls run against a node ServerHttp2Session and against an h2lean
// one. We record {code, kind} for each thrown error and `ok` when the call did not throw.
// Node's C++ CHECK abort on `altsvc(alt)` alone is not in the list; every other validation
// path is.
const VALIDATION_CASES = [
  { fn: 'altsvc', args: ['h3=":443"', 'http://example.com'] },
  { fn: 'altsvc', args: ['h3=":443"', 'not a url'] },
  { fn: 'altsvc', args: ['h3=":443"', new URL('http://example.com')] },
  { fn: 'altsvc', args: ['h3=":443"', 0] },
  { fn: 'altsvc', args: ['h3=":443"', -1] },
  { fn: 'altsvc', args: ['h3=":443"', 1.5] },
  { fn: 'altsvc', args: ['h3=":443"', 2 ** 32] },
  { fn: 'altsvc', args: ['h3=":443"', {}] },
  { fn: 'altsvc', args: ['h3=":443"', { origin: 'http://x.com' }] },
  { fn: 'altsvc', args: ['h3\r\ninjection', 'http://example.com'] },
  { fn: 'altsvc', args: ['x'.repeat(20000), 'http://example.com'] },
  { fn: 'altsvc', args: [123, 'http://example.com'] },
  { fn: 'origin', args: ['http://example.com'] },
  { fn: 'origin', args: ['http://a.com', 'http://b.com'] },
  { fn: 'origin', args: ['not a url'] },
  { fn: 'origin', args: [{}] },
  { fn: 'origin', args: [123] },
  { fn: 'origin', args: ['http://' + ('o'.repeat(20000)) + '.com'] }
];

// The destroyed-session prologue is its own verdict family, because node builds
// ERR_HTTP2_INVALID_SESSION off plain Error (internal/errors.js) while its argument
// validators are TypeErrors -- so the class, not only the code, is the observable.
const DESTROYED_CASES = [
  { fn: 'origin', args: ['http://example.com'] },
  { fn: 'altsvc', args: ['h3=":443"', 'http://example.com'] }
];

function validationProbe(lib) {
  return new Promise((resolve) => {
    let sess;
    const srv = lib.createServer((req, res) => {
      res.writeHead(200);
      res.end('ok');
    });
    srv.on('session', (s) => {
      sess = s;
    });
    srv.listen(0, '127.0.0.1', () => {
      const p = srv.address().port;
      const client = http2.connect(`http://127.0.0.1:${p}`);
      client.on('error', () => {});
      const req = client.request({ ':method': 'GET', ':path': '/' });
      req.on('response', () => req.resume());
      req.on('error', () => {});
      req.on('close', () => {
        const results = [];
        for (const c of VALIDATION_CASES) {
          try {
            sess[c.fn](...c.args);
            results.push({ ok: true });
          } catch (e) {
            results.push({ code: e.code, kind: e.constructor.name });
          }
        }
        // a destroyed session refuses before validating, so every call reports the same
        // verdict; node's is a plain Error, which the {code, kind} pair pins
        client.destroy();
        sess.destroy();
        setTimeout(() => {
          for (const c of DESTROYED_CASES) {
            try {
              sess[c.fn](...c.args);
              results.push({ ok: true });
            } catch (e) {
              results.push({ code: e.code, kind: e.constructor.name });
            }
          }
          srv.close();
          resolve(results);
        }, 50);
      });
    });
  });
}

test('altsvc()/origin() validation: h2lean matches node codes and error types', async () => {
  const a = await validationProbe(http2);
  const b = await validationProbe(h2lean);
  for (let i = 0; i < VALIDATION_CASES.length + DESTROYED_CASES.length; i++) {
    const c = i < VALIDATION_CASES.length ? VALIDATION_CASES[i] : DESTROYED_CASES[i - VALIDATION_CASES.length];
    assert.deepStrictEqual(b[i], a[i],
      `case ${i} ${c.fn}(${JSON.stringify(c.args)}) ` +
      `h2lean=${JSON.stringify(b[i])} node=${JSON.stringify(a[i])}`);
  }
});

// -- ALTSVC send: server session -> client 'altsvc' event ------------------

// ALTSVC receive is not gated by encryption on either stack (core.js onAltSvc emits
// unconditionally when the session is live), so this comparison runs over h2c.
function captureAltSvc(lib, invocation) {
  return new Promise((resolve) => {
    let sess;
    const srv = lib.createServer((req, res) => {
      res.writeHead(200);
      res.end('ok');
      // Fire after the response so the frame definitely follows on the wire while the
      // client is still reading.
      setImmediate(() => {
        try {
          invocation(sess);
        } catch { /* probe errors are ignored */ }
      });
    });
    srv.on('session', (s) => {
      sess = s;
    });
    srv.listen(0, '127.0.0.1', () => {
      const p = srv.address().port;
      const client = http2.connect(`http://127.0.0.1:${p}`);
      client.on('error', () => {});
      const got = [];
      client.on('altsvc', (alt, origin, sid) => got.push({ alt, origin, sid }));
      const req = client.request({ ':method': 'GET', ':path': '/' });
      req.on('response', () => req.resume());
      req.on('error', () => {});
      req.on('close', () => {
        setTimeout(() => {
          client.destroy();
          srv.close();
          resolve(got);
        }, 100);
      });
    });
  });
}

test('altsvc("h3=:443","http://x"): h2lean server emits the same client event as node',
  async () => {
    const inv = (sess) => sess.altsvc('h3=":443"', 'http://example.com');
    const a = await captureAltSvc(http2, inv);
    const b = await captureAltSvc(h2lean, inv);
    assert.deepStrictEqual(b, a);
    assert.strictEqual(a.length, 1, 'precondition: node put an altsvc event on the wire');
  });

// -- ORIGIN send + receive: TLS-gated on both ends -------------------------

// The 'origin' event on the client carries the whole array (core.js's onOrigin emits once
// with the array). The session's originSet reflects both the seeded TLS-host origin and
// any frames the server pushed.
function captureOrigin(lib, invocation, clientOpts) {
  return new Promise((resolve) => {
    let sess;
    const srv = lib.createSecureServer(
      { key: TLS_KEY, cert: TLS_CERT },
      (req, res) => {
        res.writeHead(200);
        res.end('ok');
        setImmediate(() => {
          try {
            invocation(sess);
          } catch { /* probe errors are ignored */ }
        });
      });
    srv.on('session', (s) => {
      sess = s;
    });
    srv.listen(0, '127.0.0.1', () => {
      const p = srv.address().port;
      const client = http2.connect(`https://127.0.0.1:${p}`,
        { rejectUnauthorized: false, ...clientOpts });
      client.on('error', () => {});
      const events = [];
      client.on('origin', (arr) => events.push([...arr]));
      const req = client.request({ ':method': 'GET', ':path': '/' });
      req.on('response', () => req.resume());
      req.on('error', () => {});
      req.on('close', () => {
        setTimeout(() => {
          const set = client.originSet;
          resolve({ events, set: set === undefined ? undefined : set.slice().sort() });
          client.destroy();
          srv.close();
        }, 100);
      });
    });
  });
}

test('origin("http://a","http://b") over TLS: h2lean matches node event + originSet',
  async () => {
    const inv = (sess) => sess.origin('http://a.example', 'http://b.example');
    const a = await captureOrigin(http2, inv, {});
    const b = await captureOrigin(h2lean, inv, {});
    assert.deepStrictEqual(b.events, a.events);
    assert.strictEqual(a.events.length, 1, 'precondition: node emits one origin event per frame');
    // Compare the set after normalising the ephemeral client port (seed entry varies).
    const strip = (s) => s.replace(/:\d+$/, ':P');
    assert.deepStrictEqual(b.set && b.set.map(strip), a.set && a.set.map(strip));
  });

test('server option `origins`: node auto-sends ORIGIN at session start, h2lean matches',
  async () => {
    const o = ['http://auto.example'];
    function autoOriginsProbe(lib) {
      return new Promise((resolve) => {
        const srv = lib.createSecureServer({
          key: TLS_KEY, cert: TLS_CERT, origins: o
        }, (req, res) => {
          res.writeHead(200); res.end('ok');
        });
        srv.listen(0, '127.0.0.1', () => {
          const p = srv.address().port;
          const client = http2.connect(`https://127.0.0.1:${p}`,
            { rejectUnauthorized: false });
          client.on('error', () => {});
          const events = [];
          client.on('origin', (arr) => events.push([...arr]));
          const req = client.request({ ':method': 'GET', ':path': '/' });
          req.on('response', () => req.resume());
          req.on('error', () => {});
          req.on('close', () => {
            setTimeout(() => {
              resolve(events);
              client.destroy();
              srv.close();
            }, 100);
          });
        });
      });
    }
    const a = await autoOriginsProbe(http2);
    const b = await autoOriginsProbe(h2lean);
    assert.deepStrictEqual(b, a);
    assert.strictEqual(a.length, 1, 'precondition: node auto-sends one ORIGIN at session start');
  });

// -- client maxOriginSetSize cap -------------------------------------------

// A client given `maxOriginSetSize: N` destroys with ERR_HTTP2_TOO_MANY_ORIGINS when an
// inbound ORIGIN frame would push the set past N. Node's default (unset) is 128.
function capProbe(lib, maxOriginSetSize, origins) {
  return new Promise((resolve) => {
    let sess;
    const srv = http2.createSecureServer(
      { key: TLS_KEY, cert: TLS_CERT },
      (req, res) => {
        res.writeHead(200);
        res.end('ok');
        setImmediate(() => {
          // Send each origin in its own frame so the cap is exercised per-frame.
          for (const o of origins) {
            try {
              sess.origin(o);
            } catch { /* probe errors are ignored */ }
          }
        });
      });
    srv.on('session', (s) => {
      sess = s;
    });
    srv.listen(0, '127.0.0.1', () => {
      const p = srv.address().port;
      const opts = { rejectUnauthorized: false };
      if (maxOriginSetSize !== undefined) {
        opts.maxOriginSetSize = maxOriginSetSize;
      }
      const client = lib.connect(`https://127.0.0.1:${p}`, opts);
      let errored;
      client.on('error', (e) => {
        errored = e.code;
      });
      const req = client.request({ ':method': 'GET', ':path': '/' });
      req.on('response', () => req.resume());
      req.on('error', () => {});
      req.on('close', () => {
        setTimeout(() => {
          client.destroy();
          srv.close();
          resolve({ errored });
        }, 100);
      });
    });
  });
}

test('client maxOriginSetSize=1 with two frames: node destroys ERR_HTTP2_TOO_MANY_ORIGINS',
  { skip: ORIGIN_SET_CAP ? false : 'maxOriginSetSize absent before node 24 (test/node-version.js)' },
  async () => {
    const a = await capProbe(http2, 1, ['http://x1.example', 'http://x2.example']);
    const b = await capProbe(h2lean, 1, ['http://x1.example', 'http://x2.example']);
    assert.strictEqual(b.errored, a.errored, 'h2lean must match node on the observable code');
    assert.strictEqual(a.errored, 'ERR_HTTP2_TOO_MANY_ORIGINS',
      'precondition: node applies the cap when the second ORIGIN would overflow');
  });

// -- originSet seeding ------------------------------------------------------

// Node's initOriginSet seeds from socket.servername (SNI), falling back to remoteAddress
// (bracketed when IPv6) with `:${remotePort}`, all routed through getURLOrigin. Compare
// the *shape* of the set -- both stacks must show one entry of the form `https://127.0.0.1:P`
// on an h2s connection to 127.0.0.1 with no SNI.
test('originSet seeds from TLS socket: h2lean matches node', async () => {
  function seedProbe(lib) {
    return new Promise((resolve) => {
      const srv = lib.createSecureServer(
        { key: TLS_KEY, cert: TLS_CERT },
        (req, res) => {
          res.writeHead(200); res.end('ok');
        });
      srv.on('session', (sess) => {
        setImmediate(() => resolve([...sess.originSet].sort()));
      });
      srv.listen(0, '127.0.0.1', () => {
        const p = srv.address().port;
        const client = http2.connect(`https://127.0.0.1:${p}`, { rejectUnauthorized: false });
        client.on('error', () => {});
        const req = client.request({ ':method': 'GET', ':path': '/' });
        req.on('response', () => req.resume());
        req.on('close', () => {
          client.destroy(); srv.close();
        });
        setTimeout(() => resolve([]), 3000);
      });
    });
  }
  const a = await seedProbe(http2);
  const b = await seedProbe(h2lean);
  // Both stacks must produce exactly one origin (the seed); the port is not stable
  // across runs so we compare the shape -- everything up to the last ':'.
  assert.strictEqual(b.length, a.length, 'both seeds are one element');
  const stripPort = (s) => s.replace(/:\d+$/, ':P');
  assert.deepStrictEqual(b.map(stripPort), a.map(stripPort));
});

// -- server receive: ALTSVC and ORIGIN have no server-side event in node ------

// nghttp2's nghttp2_session_on_altsvc_received excludes the server case, and
// kMaxOriginSetSize / onOrigin are wired only in connect() (internal/http2/core.js:
// 3837, 748). A raw TLS peer sends well-formed and malformed frames of both types,
// then a GET: node must ignore them all, keep originSet at its TLS seed and answer.
function serverReceiveProbe(lib, t) {
  return new Promise((resolve) => {
    const frame = (type, flags, sid, payload) => {
      const head = Buffer.alloc(f.HEADER_LEN);
      f.writeHeader(head, 0, payload.length, type, flags, sid);
      return Buffer.concat([head, payload]);
    };
    const srv = lib.createSecureServer({ key: TLS_KEY, cert: TLS_CERT },
      (req, res) => {
        res.writeHead(200);
        res.end('ok');
      });
    const facts = { altsvc: [], origin: [], errors: [], answered: false, goaway: null, set: null };
    srv.on('session', (session) => {
      session.on('altsvc', (...a) => facts.altsvc.push(a));
      session.on('origin', (...a) => facts.origin.push(a));
      session.on('error', (e) => facts.errors.push(e.code || e.message));
      facts.set = () => session.originSet;
    });
    srv.on('error', (e) => facts.errors.push('srv:' + (e.code || e.message)));
    let sock;
    let done = false;
    const finish = () => {
      if (done) {
        return;
      }
      done = true;
      const set = facts.set();
      facts.set = set === undefined ? undefined : set.slice().sort().map((s) => s.replace(/:\d+$/, ':P'));
      sock.destroy();
      srv.close();
      resolve({
        altsvc: facts.altsvc, origin: facts.origin, errors: facts.errors,
        answered: facts.answered, goaway: facts.goaway, set: facts.set
      });
    };
    t.after(finish);
    srv.listen(0, '127.0.0.1', () => {
      const origin = 'https://example.com';
      const alt = 'h3=":443"';
      const altsvc = Buffer.allocUnsafe(2 + origin.length + alt.length);
      altsvc.writeUInt16BE(origin.length, 0);
      altsvc.write(origin, 2, 'latin1');
      altsvc.write(alt, 2 + origin.length, 'latin1');
      const origins = Buffer.allocUnsafe(2 + origin.length);
      origins.writeUInt16BE(origin.length, 0);
      origins.write(origin, 2, 'latin1');
      // Literal headers without indexing: :method GET, :scheme https, :path /, :authority x.
      const lit = (name, value) => {
        const b = Buffer.allocUnsafe(3 + name.length + value.length);
        b[0] = 0; // literal without indexing, new name
        b[1] = name.length;
        b.write(name, 2, 'latin1');
        b[2 + name.length] = value.length;
        b.write(value, 3 + name.length, 'latin1');
        return b;
      };
      const headers = Buffer.concat([
        lit(':method', 'GET'), lit(':scheme', 'https'),
        lit(':path', '/'), lit(':authority', 'x')
      ]);
      sock = tls.connect(srv.address().port, '127.0.0.1',
        { rejectUnauthorized: false, ALPNProtocols: ['h2'] });
      sock.on('error', () => {});
      let acc = Buffer.alloc(0);
      let sent = false;
      sock.on('data', (chunk) => {
        acc = Buffer.concat([acc, chunk]);
        while (acc.length >= f.HEADER_LEN) {
          const len = acc.readUIntBE(0, 3);
          if (acc.length < f.HEADER_LEN + len) {
            break;
          }
          const type = acc[3];
          const payload = acc.subarray(f.HEADER_LEN, f.HEADER_LEN + len);
          if (type === f.GOAWAY) {
            facts.goaway = payload.readUInt32BE(4);
          } else if (type === f.HEADERS && payload[0] === 0x88) {
            facts.answered = true; // :status 200
          }
          acc = acc.subarray(f.HEADER_LEN + len);
        }
        if (sent) {
          return;
        }
        sent = true;
        sock.write(f.PREFACE);
        sock.write(frame(f.SETTINGS, 0, 0, Buffer.alloc(0)));
        sock.write(frame(f.ALTSVC, 0, 0, altsvc));
        sock.write(frame(f.ORIGIN, 0, 0, origins));
        sock.write(frame(f.ALTSVC, 0, 0, Buffer.alloc(1))); // malformed
        sock.write(frame(f.ORIGIN, 0, 0, Buffer.alloc(5))); // malformed
        sock.write(frame(f.HEADERS, f.F_END_HEADERS | f.F_END_STREAM, 1, headers));
      });
      setTimeout(finish, 300).unref();
      sock.on('close', finish);
    });
  });
}

test('server receive: ALTSVC/ORIGIN are discarded like node, originSet unchanged',
  async (t) => {
    const a = await serverReceiveProbe(http2, t);
    const b = await serverReceiveProbe(h2lean, t);
    assert.deepStrictEqual(b, a);
    assert.deepStrictEqual(a.altsvc, [], 'precondition: node emits no server altsvc');
    assert.deepStrictEqual(a.origin, [], 'precondition: node emits no server origin');
    assert.deepStrictEqual(a.errors, []);
    assert.strictEqual(a.goaway, null);
    assert.strictEqual(a.answered, true, 'precondition: node still answers after both frames');
    assert.strictEqual(a.set.length, 1, 'precondition: originSet holds only the TLS seed');
  });

// Parity of sensitiveHeaders on the three client inbound events (1xx 'headers',
// 'trailers', 'push'), of a mutated [sensitiveHeaders] list on frozen block
// caches, and of non-array [sensitiveHeaders] validation. All node behaviours
// below were measured on a live v26.15.0 pair:
//   * toHeaderObject (internal/http2/util.js) hangs the never-indexed names on
//     every inbound header object, including 1xx, trailers and push promises;
//   * buildNgHeaderString re-reads the list for every outbound block, so a
//     frozen headers object whose sensitiveHeaders array changed gets fresh
//     0x10 flags instead of replayed cached bytes;
//   * validatePreparedResponseHeaders throws
//     ERR_INVALID_ARG_VALUE ("The property 'headers[http2.neverIndex]' is
//     invalid. Received ...") for respond() in both object and pairs-array
//     form, while buildNgHeaderString's `.map` throws
//     TypeError('sensitiveHeaders.map is not a function') in request(),
//     sendTrailers() and pushStream(). Falsy values are treated as no list
//     on the buildNgHeaderString paths.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const net = require('node:net');
const http2 = require('node:http2');
const h2lean = require('../index');
const f = require('../lib/frames');
const { closeServer } = require('./diff-harness');

const KS = http2.sensitiveHeaders;

function frame(type, flags, sid, payload) {
  const head = Buffer.alloc(f.HEADER_LEN);
  f.writeHeader(head, 0, payload.length, type, flags, sid);
  return Buffer.concat([head, payload]);
}

// Never-indexed literal, new-name form (RFC 7541 6.2.3, prefix 0001).
function lit(name, value) {
  return Buffer.concat([
    Buffer.from([0x10, name.length]), Buffer.from(name, 'latin1'),
    Buffer.from([value.length]), Buffer.from(value, 'latin1')
  ]);
}
// Incremental-indexing literal, new-name form (RFC 7541 6.2.2, prefix 0000).
function plain(name, value) {
  return Buffer.concat([
    Buffer.from([0x00, name.length]), Buffer.from(name, 'latin1'),
    Buffer.from([value.length]), Buffer.from(value, 'latin1')
  ]);
}
function indexed(n) {
  return Buffer.from([0x80 | n]);
}
function status(n) {
  return Buffer.concat([Buffer.from([0x08, String(n).length]), Buffer.from(String(n), 'latin1')]);
}
function authority(host) {
  return Buffer.concat([Buffer.from([0x41, host.length]), Buffer.from(host, 'latin1')]);
}

// A raw HTTP/2 peer that delivers the three inbound client blocks with known
// never-indexed names. `kind` picks the exchange so each event's list is
// unambiguous: 'info' sends 103 + 200 + trailers, 'push' sends a PUSH_PROMISE
// and its pushed response beside the main response.
function rawClient(impl, kind) {
  return new Promise((resolve, reject) => {
    const events = [];
    let done = false;
    let client;
    let peer;
    const timer = setTimeout(() => doneAll(new Error(`${kind}: no complete client exchange`)),
      2000);
    timer.unref();
    function doneAll(err) {
      if (done) {
        return;
      }
      done = true;
      clearTimeout(timer);
      if (client !== undefined) {
        client.destroy();
      }
      if (peer !== undefined) {
        peer.destroy();
      }
      closeServer(srv).then(() => (err === undefined ? resolve(events) : reject(err)), reject);
    }
    const srv = net.createServer((sock) => {
      peer = sock;
      let acc = Buffer.alloc(0);
      let sent = false;
      sock.on('error', () => {});
      sock.on('data', (d) => {
        acc = Buffer.concat([acc, d]);
        if (!sent && acc.includes('PRI * HTTP/2.0')) {
          sent = true;
          sock.write(frame(f.SETTINGS, 0, 0, Buffer.alloc(0)));
          setTimeout(() => {
            if (kind === 'info') {
              sock.write(frame(f.HEADERS, f.F_END_HEADERS, 1,
                Buffer.concat([status(103), lit('x-early', '1'), lit('x-early', '2'),
                  plain('x-early-plain', '3')])));
              sock.write(frame(f.HEADERS, f.F_END_HEADERS, 1,
                Buffer.concat([status(200), lit('x-final', 'f')])));
              sock.write(frame(f.DATA, 0, 1, Buffer.from('body')));
              sock.write(frame(f.HEADERS, f.F_END_HEADERS | f.F_END_STREAM, 1,
                Buffer.concat([lit('x-trail', 't'), lit('x-trail', 'u')])));
            } else {
              const reqBlock = Buffer.concat([
                indexed(2), indexed(4), indexed(6), authority('localhost'),
                lit('x-push-req', 'r'), lit('x-push-req', 's')
              ]);
              const pp = Buffer.alloc(4 + reqBlock.length);
              pp.writeUInt32BE(2, 0);
              reqBlock.copy(pp, 4);
              sock.write(frame(f.PUSH_PROMISE, f.F_END_HEADERS, 1, pp));
              sock.write(frame(f.HEADERS, f.F_END_HEADERS | f.F_END_STREAM, 2,
                Buffer.concat([status(200), lit('x-push-resp', 'p'), plain('x-plain', 'q')])));
              sock.write(frame(f.HEADERS, f.F_END_HEADERS | f.F_END_STREAM, 1,
                Buffer.concat([status(200), lit('x-final', 'f')])));
            }
          }, 40);
        }
      });
    });
    srv.on('error', reject);
    srv.listen(0, '127.0.0.1', () => {
      client = impl.connect(`http://127.0.0.1:${srv.address().port}`);
      client.on('error', () => {});
      client.on('stream', (pushed, pushHeaders) => {
        pushed.on('error', () => {});
        events.push(['session.stream', pushHeaders[KS], Object.keys(pushHeaders)]);
        pushed.on('push', (h) => {
          events.push(['push', h[KS], Object.keys(h)]);
        });
        pushed.on('end', () => {});
      });
      const req = client.request({ ':path': '/' });
      req.on('error', () => {});
      req.on('headers', (h) => events.push(['headers', h[KS], h[':status']]));
      req.on('response', (h) => events.push(['response', h[KS], h[':status']]));
      req.on('trailers', (h) => events.push(['trailers', h[KS], Object.keys(h)]));
      req.on('data', () => {});
      req.on('end', () => {
        events.push(['end']);
        setTimeout(() => doneAll(), 20);
      });
      req.end();
    });
  });
}

async function bothClient(kind) {
  return [await rawClient(http2, kind), await rawClient(h2lean, kind)];
}

test('client 1xx headers and trailers carry the never-indexed names', async () => {
  const [nodeGot, ourGot] = await bothClient('info');
  const expected = [
    ['headers', ['x-early', 'x-early'], 103],
    ['response', ['x-final'], 200],
    ['trailers', ['x-trail', 'x-trail'], ['x-trail']],
    ['end']
  ];
  assert.deepStrictEqual(nodeGot, expected);
  assert.deepStrictEqual(ourGot, expected);
});

test('client push promise and push response carry the never-indexed names', async () => {
  const [nodeGot, ourGot] = await bothClient('push');
  const expected = [
    ['session.stream', ['x-push-req', 'x-push-req'],
      [':method', ':path', ':scheme', ':authority', 'x-push-req']],
    ['push', ['x-push-resp'], [':status', 'x-push-resp', 'x-plain']],
    ['response', ['x-final'], 200],
    ['end']
  ];
  assert.deepStrictEqual(nodeGot, expected);
  assert.deepStrictEqual(ourGot, expected);
});

// One client session carrying the same frozen header object four times while
// its sensitiveHeaders array is mutated. Warm the dynamic table first with the
// same field lines so the object's first send settles and can enter the
// identity block cache; that is what used to replay stale 0x10 bytes.
function oneResponse(session, headers) {
  return new Promise((resolve, reject) => {
    const req = session.request(headers);
    req.on('error', reject);
    req.on('response', (h) => {
      req.resume();
      resolve(h[KS]);
    });
    req.end();
  });
}

async function sendSequence(session, headers, count) {
  for (let i = 0; i < count; i++) {
    await oneResponse(session, headers);
  }
}

async function staleRespond(serverImpl, clientImpl) {
  const srv = serverImpl.createServer();
  const list = ['x-secret'];
  const headers = Object.freeze({ ':status': 200, 'x-secret': 'v', 'x-other': 'o', [KS]: list });
  srv.on('stream', (s) => {
    s.respond(headers);
    s.end('body');
  });
  srv.on('session', (s) => s.on('error', () => {}));
  await new Promise((r) => srv.listen(0, '127.0.0.1', r));
  const client = clientImpl.connect(`http://127.0.0.1:${srv.address().port}`);
  client.on('error', () => {});
  try {
    // Warm the HPACK table with the same field lines so the frozen object's first
    // send settles immediately and enters the identity cache.
    await sendSequence(client, Object.freeze({ ':path': '/' }), 4);
    const got = [];
    for (const change of [
      () => {},
      () => {
        list[0] = 'x-other';
      },
      () => {
        list.length = 0;
      },
      () => {
        list.push('x-secret');
      }
    ]) {
      change();
      got.push(await oneResponse(client, Object.freeze({ ':path': '/' })));
    }
    return got;
  } finally {
    client.destroy();
    await closeServer(srv);
  }
}

async function staleRequest(clientImpl, serverImpl) {
  const got = [];
  const srv = serverImpl.createServer();
  srv.on('stream', (s, h) => {
    got.push(h[KS]);
    s.respond({ ':status': 200 });
    s.end('ok');
  });
  srv.on('session', (s) => s.on('error', () => {}));
  await new Promise((r) => srv.listen(0, '127.0.0.1', r));
  const client = clientImpl.connect(`http://127.0.0.1:${srv.address().port}`);
  client.on('error', () => {});
  try {
    const warm = Object.freeze({ ':path': '/', 'x-secret': 'v', 'x-other': 'o' });
    await sendSequence(client, warm, 4);
    const list = ['x-secret'];
    const headers = Object.freeze({ ':path': '/', 'x-secret': 'v', 'x-other': 'o', [KS]: list });
    for (const change of [
      () => {},
      () => {
        list[0] = 'x-other';
      },
      () => {
        list.length = 0;
      },
      () => {
        list.push('x-secret');
      }
    ]) {
      change();
      await sendSequence(client, headers, 1);
    }
    return got;
  } finally {
    client.destroy();
    await closeServer(srv);
  }
}

test('frozen respond() headers re-read a mutated sensitiveHeaders list', async () => {
  const expected = [['x-secret'], ['x-other'], [], ['x-secret']];
  assert.deepStrictEqual(await staleRespond(http2, http2), expected);
  assert.deepStrictEqual(await staleRespond(h2lean, http2), expected);
  assert.deepStrictEqual(await staleRespond(h2lean, h2lean), expected);
});

test('frozen client request() headers re-read a mutated sensitiveHeaders list', async () => {
  const expected = [[], [], [], [], ['x-secret'], ['x-other'], [], ['x-secret']];
  assert.deepStrictEqual(await staleRequest(http2, http2), expected);
  assert.deepStrictEqual(await staleRequest(h2lean, http2), expected);
  assert.deepStrictEqual(await staleRequest(h2lean, h2lean), expected);
});

function thrown(fn) {
  try {
    fn();
    return 'OK';
  } catch (e) {
    return { name: e.name, code: e.code, message: e.message };
  }
}

// One server session per case, four distinct requests: respond() object form,
// respond() array form, pushStream(), and server sendTrailers().
async function serverCases(impl) {
  const srv = impl.createServer();
  let n = 0;
  const got = {};
  srv.on('stream', (stream) => {
    n++;
    if (n === 1) {
      got.respondObj = thrown(() => stream.respond({ [KS]: 'authorization', 'x-s': '1' }));
      stream.respond({ ':status': 200 });
      stream.end('ok');
    } else if (n === 2) {
      const h = [':status', 200, 'x-s', '1'];
      h[KS] = 'authorization';
      got.respondArr = thrown(() => stream.respond(h));
      stream.respond({ ':status': 200 });
      stream.end('ok');
    } else if (n === 3) {
      got.pushStream = thrown(() => {
        stream.pushStream({ [KS]: 'authorization', ':path': '/p' }, () => {});
      });
      stream.respond({ ':status': 200 });
      stream.end('ok');
    } else if (n === 4) {
      stream.respond({ ':status': 200 }, { waitForTrailers: true });
      stream.on('wantTrailers', () => {
        got.sendTrailers = thrown(() => {
          stream.sendTrailers({ [KS]: 'authorization', 'x-t': '1' });
        });
        got.done = true;
      });
      stream.end('body');
    }
  });
  srv.on('session', (s) => s.on('error', () => {}));
  await new Promise((r) => srv.listen(0, '127.0.0.1', r));
  const client = http2.connect(`http://127.0.0.1:${srv.address().port}`);
  client.on('error', () => {});
  try {
    for (let i = 0; i < 4; i++) {
      const req = client.request({ ':path': '/' + i });
      req.on('error', () => {});
      req.on('response', () => req.resume());
      req.end();
    }
    for (let i = 0; i < 100 && !got.done; i++) {
      await new Promise((r) => setTimeout(r, 10));
    }
    return got;
  } finally {
    client.destroy();
    await closeServer(srv);
  }
}

test('non-array sensitiveHeaders throws the same node errors on server paths', async () => {
  const nodeGot = await serverCases(http2);
  const ourGot = await serverCases(h2lean);
  assert.deepStrictEqual(ourGot, nodeGot);
  const invalid = {
    name: 'TypeError',
    code: 'ERR_INVALID_ARG_VALUE',
    message: "The property 'headers[http2.neverIndex]' is invalid. Received 'authorization'"
  };
  const mapErr = { name: 'TypeError', code: undefined,
    message: 'sensitiveHeaders.map is not a function' };
  assert.deepStrictEqual(nodeGot.respondObj, invalid);
  assert.deepStrictEqual(nodeGot.respondArr, invalid);
  assert.deepStrictEqual(nodeGot.pushStream, mapErr);
  assert.deepStrictEqual(nodeGot.sendTrailers, mapErr);
});

async function clientRequestCases(impl) {
  const srv = http2.createServer();
  srv.on('stream', (s) => {
    s.respond({ ':status': 200 });
    s.end('ok');
  });
  srv.on('session', (s) => s.on('error', () => {}));
  await new Promise((r) => srv.listen(0, '127.0.0.1', r));
  const client = impl.connect(`http://127.0.0.1:${srv.address().port}`);
  client.on('error', () => {});
  const got = {};
  try {
    const cases = ['authorization', 42, {}, '', 0, null, ['x-secret']];
    for (let i = 0; i < cases.length; i++) {
      got[JSON.stringify(cases[i])] = thrown(() => {
        const req = client.request({ ':path': '/' + i, [KS]: cases[i] });
        req.on('error', () => {});
        req.on('response', () => req.resume());
        req.end();
      });
    }
    return got;
  } finally {
    client.destroy();
    await closeServer(srv);
  }
}

test('non-array sensitiveHeaders throws the same node errors in client request()', async () => {
  const nodeGot = await clientRequestCases(http2);
  const ourGot = await clientRequestCases(h2lean);
  assert.deepStrictEqual(ourGot, nodeGot);
  const mapErr = { name: 'TypeError', code: undefined,
    message: 'sensitiveHeaders.map is not a function' };
  assert.deepStrictEqual(nodeGot['"authorization"'], mapErr);
  assert.deepStrictEqual(nodeGot['42'], mapErr);
  assert.deepStrictEqual(nodeGot['{}'], mapErr);
  assert.strictEqual(nodeGot['""'], 'OK');
  assert.strictEqual(nodeGot['0'], 'OK');
  assert.strictEqual(nodeGot['null'], 'OK');
  assert.strictEqual(nodeGot['["x-secret"]'], 'OK');
});

async function clientTrailerCase(impl) {
  const srv = http2.createServer((req, res) => {
    res.writeHead(200);
    res.end('ok');
  });
  srv.on('session', (s) => s.on('error', () => {}));
  await new Promise((r) => srv.listen(0, '127.0.0.1', r));
  const client = impl.connect(`http://127.0.0.1:${srv.address().port}`);
  client.on('error', () => {});
  try {
    return await new Promise((resolve, reject) => {
      const req = client.request({ ':method': 'POST', ':path': '/' }, { waitForTrailers: true });
      req.on('error', () => {});
      req.on('response', () => req.resume());
      req.on('wantTrailers', () => {
        resolve(thrown(() => {
          req.sendTrailers({ [KS]: 'authorization', 'x-t': '1' });
        }));
      });
      req.end('hello');
      setTimeout(() => reject(new Error('wantTrailers never fired')), 2000).unref();
    });
  } finally {
    client.destroy();
    await closeServer(srv);
  }
}

test('non-array sensitiveHeaders throws the same node error in client sendTrailers()',
  async () => {
    const nodeGot = await clientTrailerCase(http2);
    const ourGot = await clientTrailerCase(h2lean);
    assert.deepStrictEqual(ourGot, nodeGot);
    assert.deepStrictEqual(nodeGot, { name: 'TypeError', code: undefined,
      message: 'sensitiveHeaders.map is not a function' });
  });

// Port of node's `test/parallel/test-http2-ping.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: a server stream handler pings from stream.session and
// responds only in the ping callback; a client with maxOutstandingPings: 2
// sends two pings (a Buffer and a Uint16Array), checks the echoed bytes, then
// sends a third ping that must be cancelled with ERR_HTTP2_PING_CANCEL. The
// remaining blocks check synchronous argument validation: a non-ArrayBufferView
// payload or a callback that is not a function throws TypeError
// ERR_INVALID_ARG_TYPE, and a payload that is not eight bytes throws RangeError
// ERR_HTTP2_PING_LENGTH.
//
// Adaptations: `common`, `common.mustCall`, `common.expectsError`,
// `common.hasCrypto`, `common.invalidArgTypeHelper` and the async_hooks
// HTTP2PING resource accounting are not portable surface API. Throws are
// recorded as { name, code, message } objects; callbacks are recorded as
// [error, typeof duration, payload bytes]. LIMITATIONS: the async_hooks block
// counts an internal C++ resource that h2lean does not create, so no verb is
// pinned for it; and the server's no-payload ping uses a random eight-byte
// value in node and zeroes in h2lean, so only upstream's asserted length of 8
// is pinned, not the bytes. Both arms run the same client/server script; every
// client is destroyed and every server closed in a finally block, all errors
// are recorded and the one long await is behind a bounded guard. The generated
// `date` response header is not part of the comparison.
//
// Node values pinned (read off the running v26.12.1 binary with scratch probes
// out/probe-api-ping.js and out/probe-fix-client-ping2.js): the two client
// callbacks receive err null, a number duration and the bytes 6162636465666768
// and 0100020003000400 respectively; ping() returns true for both; the third
// ping returns false and its callback receives Error/ERR_HTTP2_PING_CANCEL
// "HTTP2 ping cancelled" with an undefined duration, called synchronously before
// ping() returns; the server's ping callback returns true and receives an
// eight-byte value; the response is 200 with body "ok". The default cap is ten
// outstanding pings, overridable with maxOutstandingPings. All eleven validation
// throws were measured (four payload types, three lengths, four callback types)
// and agree on every detail quoted below. The server half has the same cap: with
// maxOutstandingPings 1, ping() returns true then false, and the refused call's
// callback fires SYNCHRONOUSLY with Error/ERR_HTTP2_PING_CANCEL "HTTP2 ping
// cancelled" and undefined duration and pong, before ping() returns (measured with
// out/probe-fix-server-ping-limit.js on a live node server, caps 1 and 3).
// h2lean now pins the same values on both halves.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const net = require('node:net');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');
const MAGIC = Buffer.from('PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n');

function capture(fn) {
  try {
    fn();
    return true;
  } catch (err) {
    return { name: err.name, code: err.code, message: err.message };
  }
}

function callbackFact(err, duration, ret) {
  return [err === null || err === undefined ? null : {
    name: err.name, code: err.code, message: err.message
  }, typeof duration, Buffer.from(ret || []).toString('hex')];
}

function invalidArguments() {
  return {
    payloadTypes: [1, true, {}, []],
    payloadLengths: [Buffer.from('abcdefg'), Buffer.from('abcdefghi'), new Uint32Array(8)],
    callbackTypes: [1, true, {}, []]
  };
}

async function withClient(impl, inspect) {
  const srv = impl.createServer(() => {});
  srv.on('error', () => {});
  const port = await listen(srv);
  const client = impl.connect(`http://127.0.0.1:${port}`);
  client.on('error', () => {});
  try {
    return await inspect(client);
  } finally {
    client.destroy();
    await closeServer(srv);
  }
}

test('upstream ping: payload and callback argument validation', async () => {
  async function arm(impl) {
    return withClient(impl, (client) => {
      const invalid = invalidArguments();
      const payload = Buffer.from('abcdefgh');
      return {
        payloadTypes: invalid.payloadTypes.map((value) => capture(() => client.ping(value))),
        payloadLengths: invalid.payloadLengths.map((value) => capture(() => client.ping(value))),
        callbackTypes: invalid.callbackTypes.map((value) => capture(() => client.ping(payload, value)))
      };
    });
  }
  const native = await arm(http2);
  const ours = await arm(h2lean);
  const payloadTypeMessage = 'The "payload" argument must be an instance of Buffer, TypedArray, or DataView.';
  const callbackMessage = 'The "callback" argument must be of type function.';
  assert.deepStrictEqual(native, {
    payloadTypes: [
      { name: 'TypeError', code: 'ERR_INVALID_ARG_TYPE', message: `${payloadTypeMessage} Received type number (1)` },
      { name: 'TypeError', code: 'ERR_INVALID_ARG_TYPE', message: `${payloadTypeMessage} Received type boolean (true)` },
      { name: 'TypeError', code: 'ERR_INVALID_ARG_TYPE', message: `${payloadTypeMessage} Received an instance of Object` },
      { name: 'TypeError', code: 'ERR_INVALID_ARG_TYPE', message: `${payloadTypeMessage} Received an instance of Array` }
    ],
    payloadLengths: Array(3).fill({
      name: 'RangeError', code: 'ERR_HTTP2_PING_LENGTH', message: 'HTTP2 ping payload must be 8 bytes'
    }),
    callbackTypes: [
      { name: 'TypeError', code: 'ERR_INVALID_ARG_TYPE', message: `${callbackMessage} Received type number (1)` },
      { name: 'TypeError', code: 'ERR_INVALID_ARG_TYPE', message: `${callbackMessage} Received type boolean (true)` },
      { name: 'TypeError', code: 'ERR_INVALID_ARG_TYPE', message: `${callbackMessage} Received an instance of Object` },
      { name: 'TypeError', code: 'ERR_INVALID_ARG_TYPE', message: `${callbackMessage} Received an instance of Array` }
    ]
  }, 'the validation results were read off the running node binary');
  assert.deepStrictEqual(ours, native);
});

async function outstandingArm(impl) {
  const facts = { acks: [], errors: [] };
  const srv = impl.createServer();
  srv.on('error', (err) => facts.errors.push(`server:${err.code || err.message}`));
  srv.on('stream', (stream) => {
    facts.serverPingReturned = stream.session.ping((err, duration, ret) => {
      facts.serverPing = [err === null || err === undefined ? null : err.code || err.message,
        typeof duration, Buffer.from(ret).length];
      stream.respond();
      stream.end('ok');
    });
  });
  let client;
  try {
    const port = await listen(srv);
    client = impl.connect(`http://127.0.0.1:${port}`, { maxOutstandingPings: 2 });
    client.on('error', (err) => facts.errors.push(`client:${err.code || err.message}`));
    await new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error('timeout: ping callbacks')), 6000);
      const poll = setInterval(() => {
        if (facts.serverPing && facts.acks.length === 2 && facts.cancel && facts.response) {
          clearInterval(poll);
          clearTimeout(timer);
          resolve();
        }
      }, 10);
      poll.unref();
      client.on('connect', () => {
        const payload = Buffer.from('abcdefgh');
        const first = client.ping(payload, (err, duration, ret) => {
          facts.acks.push(callbackFact(err, duration, ret));
        });
        const second = client.ping(new Uint16Array([1, 2, 3, 4]), (err, duration, ret) => {
          facts.acks.push(callbackFact(err, duration, ret));
        });
        facts.clientPingReturns = [first, second];
        facts.thirdReturned = client.ping((err, duration, ret) => {
          facts.cancel = callbackFact(err, duration, ret);
        });
        const req = client.request();
        req.on('response', (headers) => {
          facts.response = { status: headers[':status'] };
        });
        req.setEncoding('latin1');
        let body = '';
        req.on('data', (chunk) => {
          body += chunk;
        });
        req.on('end', () => {
          facts.response.body = body;
        });
        req.on('error', reject);
      });
    });
  } finally {
    if (client) {
      client.destroy();
    }
    await closeServer(srv);
  }
  return facts;
}

test('upstream ping: two pings echo and the third is cancelled by node', async () => {
  const native = await outstandingArm(http2);
  const ours = await outstandingArm(h2lean);
  const expected = {
    acks: [
      [null, 'number', '6162636465666768'],
      [null, 'number', '0100020003000400']
    ],
    errors: [],
    serverPingReturned: true,
    serverPing: [null, 'number', 8],
    clientPingReturns: [true, true],
    thirdReturned: false,
    cancel: [{ name: 'Error', code: 'ERR_HTTP2_PING_CANCEL', message: 'HTTP2 ping cancelled' }, 'undefined', ''],
    response: { status: 200, body: 'ok' }
  };
  assert.deepStrictEqual(native, expected,
    'the ping echoes, cancellation and response were read off the running node binary');
  assert.deepStrictEqual(ours, expected);
});
async function serverOutstandingArm(impl) {
  const facts = { returns: [], callbacks: [], errors: [] };
  const srv = impl.createServer({ maxOutstandingPings: 1 });
  srv.on('error', (err) => facts.errors.push(`server:${err.code || err.message}`));
  srv.on('session', (session) => {
    session.on('error', (err) => facts.errors.push(`session:${err.code || err.message}`));
    for (let i = 0; i < 2; i++) {
      let returned = false;
      const ret = session.ping((err, duration, pong) => {
        facts.callbacks.push({
          index: i,
          duringCall: !returned,
          error: err === null || err === undefined ? null : {
            name: err.name, code: err.code, message: err.message
          },
          duration: typeof duration,
          pong: pong === undefined ? 'undefined' : Buffer.from(pong).length
        });
      });
      returned = true;
      facts.returns.push(ret);
    }
  });
  let client;
  try {
    const port = await listen(srv);
    // A raw peer sends the preface but never ACKs a PING, so the first ping stays
    // outstanding and only the refused submit has a callback to record.
    client = net.connect(port, '127.0.0.1');
    client.on('error', () => {});
    client.on('connect', () => {
      client.write(MAGIC);
      client.write(Buffer.from('000000040000000000', 'hex'));
    });
    await new Promise((resolve) => setTimeout(resolve, 60).unref());
    // Copy before teardown: cancelling the outstanding ping on destroy fires a
    // later callback that is not part of the refused-submit verdict.
    return {
      returns: [...facts.returns], callbacks: [...facts.callbacks], errors: [...facts.errors]
    };
  } finally {
    if (client) {
      client.destroy();
    }
    await closeServer(srv);
  }
}
test('upstream ping: the server refuses a ping over maxOutstandingPings', async () => {
  const native = await serverOutstandingArm(http2);
  const ours = await serverOutstandingArm(h2lean);
  const expected = {
    returns: [true, false],
    callbacks: [{
      index: 1,
      duringCall: true,
      error: {
        name: 'Error', code: 'ERR_HTTP2_PING_CANCEL', message: 'HTTP2 ping cancelled'
      },
      duration: 'undefined',
      pong: 'undefined'
    }],
    errors: []
  };
  assert.deepStrictEqual(native, expected,
    'the synchronous refusal callback was read off the running node binary');
  assert.deepStrictEqual(ours, expected);
});

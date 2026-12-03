// Port of node's `test/parallel/test-http2-compat-expect-handling.js` at nodejs/node SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: a server with no 'request' handler but a one-shot
// 'checkExpectation' listener; two requests carrying a non-standard `expect`
// value must each be answered 417 by that listener.
//
// Adaptations: `common.mustCall()` becomes a recorded event list and a status
// list; a 'request' listener is added purely to record that it never fires
// (node's onServerStream returns after 'checkExpectation', so its count is
// irrelevant here); the two requests share one client session, as upstream's
// loop does.
// The date is dropped from the header snapshot (CONTRIBUTING.md §2). Each arm
// is bounded so a request that is never answered is a fact, not a hung file,
// and the client and server are destroyed in `finally`.
//
// Node values pinned from the running v26.12.1 binary: 'checkExpectation' fires
// exactly once with `expect === 'meoww'`; 'request' never fires; both clients
// see :status 417 and an empty body. The rule is read out of node's bundled
// internal/http2/compat.js (`onServerStream`): a non-'100-continue' expect
// with a 'checkExpectation' listener emits that event and returns without
// emitting 'request'; with no listener left, the response is 417.
'use strict';

const test = require('node:test');
const assert = require('node:assert');
const nodeHttp2 = require('node:http2');
const h2lean = require('../../index');
const { listen, connect, closeServer, request } = require('../diff-harness');

const EXPECT = 'meoww';
const HEADERS = {
  ':method': 'GET',
  ':path': '/',
  ':scheme': 'http',
  ':authority': 'localhost',
  expect: EXPECT
};

function arm(lib) {
  return new Promise((resolve, reject) => {
    const events = [];
    const srv = lib.createServer();
    srv.on('request', () => events.push('request'));
    srv.once('checkExpectation', (req, res) => {
      events.push(`checkExpectation/${req.headers.expect}`);
      res.statusCode = 417;
      res.end();
    });
    srv.on('error', reject);
    let client;
    let done = false;
    const timer = setTimeout(() => {
      events.push('HANG');
      settle();
    }, 5000);
    const settle = () => {
      if (done) {
        return;
      }
      done = true;
      clearTimeout(timer);
      if (client) {
        client.destroy();
      }
      closeServer(srv).then(() => resolve(events), reject);
    };
    listen(srv).then((port) => {
      client = connect(port);
      (async () => {
        const results = [];
        for (let i = 0; i < 2; i++) {
          const r = await request(client, HEADERS);
          const headers = { ...r.headers };
          delete headers.date;
          results.push({ headers, body: r.body });
        }
        events.push(...results.map((r) => `${JSON.stringify(r.headers)}/${JSON.stringify(r.body)}`));
        settle();
      })().catch(reject);
    }, reject);
  });
}

test('a non-100-continue Expect reaches checkExpectation and gets 417', async () => {
  const native = await arm(nodeHttp2);
  const ours = await arm(h2lean);

  assert.deepStrictEqual(native, [
    'checkExpectation/meoww',
    '{":status":417}/""',
    '{":status":417}/""'
  ]);
  assert.deepStrictEqual(ours, native);
});

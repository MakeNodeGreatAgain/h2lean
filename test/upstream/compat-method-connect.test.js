// Port of node's `test/parallel/test-http2-compat-method-connect.js` at nodejs/node SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: a server with a one-shot 'connect' handler reads
// req.headers[':method'] === 'CONNECT', answers 405, and two CONNECT requests
// with only :method and :authority must both receive 405.
//
// Adaptations: `common.mustCall()` becomes a recorded event list and a status
// list; a 'request' listener is added purely to record that it never fires
// (node's onServerStream returns after 'connect', so its count is irrelevant
// here); the two requests share one client session, as upstream's loop does.
// `date` is dropped from the header snapshot; the arm is bounded, and the
// client and server are destroyed even when a request never completes.
//
// Node values pinned from the running v26.12.1 binary: 'connect' fires exactly
// once for the first request and reads method 'CONNECT' with `req.url`
// undefined (no :path on the wire); 'request' never fires; both clients see
// :status 405 with an empty body. node's bundled internal/http2/compat.js
// (`onServerStream`) checks CONNECT before expectations and returns after
// emitting 'connect'; with no listener left it answers 405 itself.
'use strict';

const test = require('node:test');
const assert = require('node:assert');
const nodeHttp2 = require('node:http2');
const h2lean = require('../../index');
const { listen, connect, closeServer, request } = require('../diff-harness');

const CONNECT = { ':method': 'CONNECT', ':authority': 'localhost' };

function arm(lib) {
  return new Promise((resolve, reject) => {
    const events = [];
    const srv = lib.createServer();
    srv.on('request', () => events.push('request'));
    srv.once('connect', (req, res) => {
      events.push(`connect/${req.headers[':method']}/${req.url}`);
      res.statusCode = 405;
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
          const r = await request(client, CONNECT);
          const headers = Object.fromEntries(
            Object.keys(r.headers).map((k) => [k, r.headers[k]]));
          delete headers.date;
          results.push(`${JSON.stringify(headers)}/${JSON.stringify(r.body)}`);
        }
        events.push(...results);
        settle();
      })().catch(reject);
    }, reject);
  });
}

test('CONNECT reaches the connect event and gets 405', async () => {
  const native = await arm(nodeHttp2);
  const ours = await arm(h2lean);

  assert.deepStrictEqual(native, [
    'connect/CONNECT/undefined',
    '{":status":405}/""',
    '{":status":405}/""'
  ]);
  assert.deepStrictEqual(ours, native);
});

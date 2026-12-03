// Port of node's `test/parallel/test-http2-compat-serverrequest-end.js` at nodejs/node SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: a GET with no body still ends the compat request. At
// 'request' time `complete` is false; once 'end' fires it is true; res.end()
// returns the response; and in the response's 'finish' callback the compat
// socket's `readable` equals the stream's and both are false.
//
// Adaptations: `common.mustCall()` becomes an ordered fact list; the client's
// own 'end' closes the session. The arm is bounded so a missing request EOF
// is reported as HANG instead of stopping the file, and teardown destroys the
// client and closes the server in `finally`-equivalent settlement.
//
// Node values pinned from the running v26.12.1 binary: ['request/complete=false',
// 'end/complete=true', 'endReturn=true',
// 'finish/socketReadable=false/streamReadable=false', 'client/end'], repeated
// across runs. node's bundled internal/http2/compat.js defines `complete` as
// aborted || readableEnded || closed || stream.destroyed, and `socket` is a
// Proxy over the stream whose `readable` getter reads the stream (plus the
// destroyed bit), which is why the two readings agree.
'use strict';

const test = require('node:test');
const assert = require('node:assert');
const nodeHttp2 = require('node:http2');
const h2lean = require('../../index');
const { listen, connect, closeServer } = require('../diff-harness');

const EXPECTED = [
  'request/complete=false',
  'end/complete=true',
  'endReturn=true',
  'finish/socketReadable=false/streamReadable=false',
  'client/end'
];

function arm(lib) {
  return new Promise((resolve, reject) => {
    const facts = [];
    const srv = lib.createServer((req, res) => {
      facts.push('request/complete=' + req.complete);
      res.on('finish', () => {
        facts.push(`finish/socketReadable=${req.socket.readable}/streamReadable=${req.stream.readable}`);
      });
      req.on('data', () => {});
      req.on('end', () => {
        facts.push('end/complete=' + req.complete);
        facts.push('endReturn=' + (res.end() === res));
      });
    });
    srv.on('error', reject);
    let client;
    let done = false;
    const timer = setTimeout(() => {
      facts.push('HANG');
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
      closeServer(srv).then(() => resolve(facts), reject);
    };
    listen(srv).then((port) => {
      client = connect(port);
      const req = client.request();
      req.resume();
      req.on('end', () => {
        facts.push('client/end');
        settle();
      });
    }, reject);
  });
}

test('a GET with no body still completes the request', async () => {
  const native = await arm(nodeHttp2);
  const ours = await arm(h2lean);

  assert.deepStrictEqual(native, EXPECTED);
  assert.deepStrictEqual(ours, native);
});

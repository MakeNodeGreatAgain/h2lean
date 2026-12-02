// Port of node's `test/parallel/test-http2-autoselect-protocol.js` at nodejs/node
// SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario (nodejs/node#34532): a raw net.Server reads the first three bytes of
// each connection, unshifts them, and emits 'connection' on an h2 server when they are
// 'PRI' and on an h1 server otherwise. One HTTP/2 request and one HTTP/1 request both get
// their protocol's answer.
//
// Adaptations: common.mustCall becomes a recorded dispatch order; the two ends are plain
// strings. The raw socket is handed to the selected server with emit('connection'), as
// upstream does, so the test also covers accepting a socket the caller already holds.
// The h2 client is node's on both arms — the dispatch and the server answers are under
// test, not the client. Every server is closed and both clients are destroyed in a finally
// block so no late error or ref'd handle survives the file.
//
// Differential shape: the same script runs against node:http2 and against h2lean; the
// dispatch order and both response bodies below were read off the running node v26.12.1
// binary and are never taken from h2lean's own output.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http = require('node:http');
const http2 = require('node:http2');
const net = require('node:net');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

async function arm(serverLib) {
  const facts = { seen: [], h2Body: '', h1Body: '', errors: [] };
  const h1 = http.createServer((req, res) => {
    facts.seen.push('h1:' + req.url);
    res.end('HTTP/1 Response');
  });
  const h2 = serverLib.createServer((req, res) => {
    facts.seen.push('h2:' + req.url);
    res.end('HTTP/2 Response');
  });
  h2.on('error', () => {});
  const raw = net.createServer((socket) => {
    const sniff = () => {
      const data = socket.read(3);
      if (!data) {
        socket.once('readable', sniff);
        return;
      }
      socket.unshift(data);
      if (data.toString('ascii') === 'PRI') {
        facts.seen.push('to-h2');
        h2.emit('connection', socket);
      } else {
        facts.seen.push('to-h1');
        h1.emit('connection', socket);
      }
    };
    sniff();
  });
  const port = await listen(raw);
  const client = http2.connect(`http://127.0.0.1:${port}`);
  client.on('error', (err) => {
    facts.errors.push('h2:' + err.code);
  });
  try {
    await new Promise((resolve, reject) => {
      const req = client.request({ ':path': '/' });
      req.setEncoding('utf8');
      req.on('data', (chunk) => {
        facts.h2Body += chunk;
      });
      req.on('end', resolve);
      req.on('error', reject);
      req.end();
    });
    facts.h1Body = await new Promise((resolve, reject) => {
      http.get(`http://127.0.0.1:${port}`, (res) => {
        let body = '';
        res.setEncoding('utf8');
        res.on('data', (chunk) => {
          body += chunk;
        });
        res.on('end', () => resolve(body));
        res.on('error', reject);
      }).on('error', reject);
    });
    return { ...facts };
  } finally {
    client.close();
    client.destroy();
    await closeServer(raw);
    await closeServer(h1);
    await closeServer(h2);
  }
}

test('upstream: a raw socket sniffer selects the h2 or h1 server', async () => {
  const node = await arm(http2);
  const ours = await arm(h2lean);
  assert.deepStrictEqual(ours, node);
  assert.deepStrictEqual(node.seen, ['to-h2', 'h2:/', 'to-h1', 'h1:/'],
    'the dispatch order was read off the running node binary');
  assert.strictEqual(node.h2Body, 'HTTP/2 Response',
    'the HTTP/2 body was read off the running node binary');
  assert.strictEqual(node.h1Body, 'HTTP/1 Response',
    'the HTTP/1 body was read off the running node binary');
  assert.deepStrictEqual(node.errors, []);
});

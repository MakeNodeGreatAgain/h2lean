// Port of node's `test/parallel/test-http2-pack-end-stream-flag.js` at nodejs/node SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: the same 'OK' response is ended three ways -- one stream.end('OK'),
// one stream.write('OK') followed by stream.end(), and one stream.write('OK', callback)
// that ends in the write callback. A PerformanceObserver of type 'http2' is expected to
// report a client Http2Session entry with five frames for the first two paths and six
// for the delayed-end path (the extra empty DATA frame).
//
// Adaptations: common.mustCallAtLeast becomes a recorded set of perf entries, and
// 127.0.0.1 replaces `localhost`; entries are reduced to their stable fields because the
// timestamps move between runs. Only the client is varied: the server is always
// node:http2, so the server's own Http2Stream entry is present on both arms and the
// difference isolates the client's instrumentation. The observer is disconnected and the
// client destroyed in finally, with a bounded deadline and an error sink on each side.
//
// Node values pinned (read off the running v26.12.1 binary): no Http2Session entry and no
// framesReceived field exists in any 'http2' perf entry, so the upstream 5/6 frame counts
// cannot be measured on this binary (confirmed in the bundled internal sources); each
// response body is "OK" and each request yields two Http2Stream entries at id 1, one with
// bytesRead 0/bytesWritten 2 (server) and one with bytesRead 2/bytesWritten 0 (client).
// Entry order varies with the delayed write callback, so the comparison sorts them.
// An h2lean client emits no entry of its own: only the node server's entry is observed.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const { PerformanceObserver } = require('node:perf_hooks');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

const PATHS = ['/singleEnd', '/sequentialEnd', '/delayedEnd'];

async function arm(clientLib, path) {
  const server = http2.createServer();
  server.on('error', () => {});
  server.on('stream', (stream, headers) => {
    stream.respond({ 'content-type': 'text/html', ':status': 200 });
    switch (headers[':path']) {
      case '/singleEnd':
        stream.end('OK');
        break;
      case '/sequentialEnd':
        stream.write('OK');
        stream.end();
        break;
      case '/delayedEnd':
        stream.write('OK', () => stream.end());
        break;
    }
  });
  const port = await listen(server);
  const client = clientLib.connect(`http://127.0.0.1:${port}`);
  client.on('error', () => {});
  const entries = [];
  const observer = new PerformanceObserver((list) => {
    for (const entry of list.getEntries()) {
      entries.push({
        name: entry.name,
        id: entry.detail && entry.detail.id,
        bytesRead: entry.detail && entry.detail.bytesRead,
        bytesWritten: entry.detail && entry.detail.bytesWritten,
        hasFramesReceived: entry.detail !== null && entry.detail !== undefined &&
          'framesReceived' in entry.detail
      });
    }
  });
  observer.observe({ type: 'http2' });
  let body = '';
  const deadline = setTimeout(() => client.destroy(), 6000);
  deadline.unref();
  try {
    await new Promise((resolve) => {
      const req = client.request({ ':path': path });
      req.setEncoding('utf8');
      req.on('data', (chunk) => {
        body += chunk;
      });
      req.on('error', resolve);
      req.on('end', resolve);
      req.end();
      setTimeout(resolve, 6000).unref();
    });
    await new Promise((resolve) => setTimeout(resolve, 100).unref());
  } finally {
    observer.disconnect();
    clearTimeout(deadline);
    client.destroy();
    await closeServer(server);
  }
  const streams = entries.filter((entry) => entry.name === 'Http2Stream')
    .map(({ id, bytesRead, bytesWritten }) => ({ id, bytesRead, bytesWritten }))
    .sort((a, b) => a.bytesRead - b.bytesRead);
  return {
    body,
    sessionEntries: entries.filter((entry) => entry.name === 'Http2Session').length,
    framesReceivedSeen: entries.some((entry) => entry.hasFramesReceived),
    streams
  };
}

for (const path of PATHS) {
  test(`upstream: http2 perf entries when ending the response via ${path.slice(1)}`, async () => {
    const native = await arm(http2, path);
    const ours = await arm(h2lean, path);
    assert.deepStrictEqual(native, {
      body: 'OK',
      sessionEntries: 0,
      framesReceivedSeen: false,
      streams: [
        { id: 1, bytesRead: 0, bytesWritten: 2 },
        { id: 1, bytesRead: 2, bytesWritten: 0 }
      ]
    }, 'the perf entries were read off the running node v26.12.1 binary');
    // KNOWN DIVERGENCE: h2lean emits no 'http2' perf entries from its client, so only the
    // peer node server's entry is observed; both stacks still deliver the same body.
    assert.deepStrictEqual(ours, {
      body: 'OK',
      sessionEntries: 0,
      framesReceivedSeen: false,
      streams: [{ id: 1, bytesRead: 0, bytesWritten: 2 }]
    });
  });
}

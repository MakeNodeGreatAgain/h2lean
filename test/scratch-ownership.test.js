// A getter in a caller's trailer or informational header map can build another
// block before this one is framed. The old path encoded into hdr.block()'s shared
// module scratch and then read the caller's map with Object.assign(), so that
// getter rewrote the octets before they reached the wire (see CHANGELOG 0.17.4).
// sendTrailers() and additionalHeaders() now use prepare()/writePrepared(), which
// write straight into the session's stage from parsed values, so there is no
// shared view left to overwrite. The decoy below still calls block() on a
// separate encoder; this file pins that the wire result survives it. node has no
// shared JS scratch, so there is no differential arm, only h2lean behaviour.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const h2lean = require('../index');
const hdr = require('../lib/headers');
const { Encoder } = require('../lib/hpack');
const { listen, closeServer } = require('./diff-harness');

// A separate encoder and cache: overwrites the module scratch without advancing
// the session's HPACK table, so a failure here is the scratch race and nothing else.
const other = { _encoder: new Encoder(), _strictSingle: false, _blocks: new Map() };
function overwriteScratch() {
  hdr.block({ ':status': 200, 'x-evil': 'OVERWRITTEN' }, { sendDate: false }, other);
}

// One request through the local client; resolves with what the peer saw.
function roundTrip(app) {
  return new Promise((resolve, reject) => {
    const srv = h2lean.createServer();
    srv.on('stream', (stream) => {
      stream.on('error', () => {});
      app(stream);
    });
    srv.on('error', reject);
    listen(srv).then((port) => {
      const client = h2lean.connect(`http://127.0.0.1:${port}`);
      client.on('error', () => {});
      const stream = client.request({ ':method': 'GET', ':path': '/',
        ':scheme': 'http', ':authority': 'localhost' });
      const out = { trailers: null, information: [], error: null };
      stream.on('trailers', (h) => {
        out.trailers = { ...h };
      });
      // h2lean surfaces 1xx as 'headers'; node translates them to 'information'.
      stream.on('headers', (h) => {
        out.information.push({ ...h });
      });
      stream.on('error', (e) => {
        out.error = e.message;
      });
      stream.on('end', () => {
        client.destroy();
        closeServer(srv).then(() => resolve(out), reject);
      });
      stream.resume();
      stream.end();
      setTimeout(() => {
        client.destroy();
        closeServer(srv).then(() => resolve(out), reject);
      }, 4000);
    }, reject);
  });
}

test('a reentrant getter cannot overwrite the trailers block before it is framed', async () => {
  const out = await roundTrip((stream) => {
    stream.respond({ ':status': 200 }, { waitForTrailers: true });
    stream.write('body');
    stream.end();
    stream.on('wantTrailers', () => {
      const trailers = { 'x-good': 'SHOULD-SURVIVE' };
      Object.defineProperty(trailers, 'x-trigger', {
        enumerable: true,
        get() {
          overwriteScratch();
          return 'T';
        }
      });
      stream.sendTrailers(trailers);
    });
  });
  assert.equal(out.error, null);
  assert.deepEqual(out.trailers, { 'x-good': 'SHOULD-SURVIVE', 'x-trigger': 'T' });
});

test('a reentrant getter cannot overwrite an informational block before it is framed',
  async () => {
    const out = await roundTrip((stream) => {
      const info = { ':status': 103, 'x-early': 'SHOULD-SURVIVE' };
      Object.defineProperty(info, 'x-trigger', {
        enumerable: true,
        get() {
          overwriteScratch();
          return 'T';
        }
      });
      stream.additionalHeaders(info);
      stream.respond({ ':status': 200 });
      stream.end();
    });
    assert.equal(out.error, null);
    assert.equal(out.information.length, 1);
    assert.equal(out.information[0][':status'], 103);
    assert.equal(out.information[0]['x-early'], 'SHOULD-SURVIVE');
    assert.equal(out.information[0]['x-trigger'], 'T');
  });

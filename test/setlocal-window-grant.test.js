// setLocalWindowSize is the connection receive window, not just a getter value: a
// raise has to be granted to the peer with WINDOW_UPDATE(0, size - available), and a
// decrease must leave the live window alone. Both halves are differential against a
// live node:http2 server/client -- the oracle decides the grant, not this library's
// own accounting. The three scenarios here are the ones that used to deadlock or
// kill the session; the exact increment is pinned in test/client/client-credit.test.js.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const http2 = require('node:http2');
const h2lean = require('../index');
const { listen, closeServer } = require('./diff-harness');

const SIZE = 262144;
const TIMEOUT = 4000;

function verdict(err) {
  return err === null || err === undefined ? null : {
    name: err.name, code: err.code, message: err.message
  };
}

function windows(session) {
  return {
    eff: session.state.effectiveLocalWindowSize,
    live: session.state.localWindowSize
  };
}

async function uploadArm(serverLib, size) {
  const facts = {
    echo: null, err: null, timedOut: false, before: null, after: null,
    setCall: null, serverErrors: []
  };
  const srv = serverLib.createServer((req, res) => {
    let n = 0;
    req.on('data', (c) => {
      n += c.length;
    });
    req.on('end', () => res.end(String(n)));
    req.on('error', () => {});
  });
  srv.on('error', (e) => facts.serverErrors.push(verdict(e)));
  srv.on('session', (s) => {
    s.on('error', (e) => facts.serverErrors.push(verdict(e)));
    facts.before = windows(s);
    try {
      s.setLocalWindowSize(size);
      facts.setCall = 'ok';
    } catch (e) {
      facts.setCall = verdict(e);
    }
    facts.after = windows(s);
  });
  const port = await listen(srv);
  const client = http2.connect(`http://127.0.0.1:${port}`);
  client.on('error', () => {});
  const req = client.request({ ':method': 'POST', ':path': '/' });
  req.on('error', (e) => {
    facts.err = verdict(e);
  });
  let body = '';
  req.on('data', (c) => {
    body += c;
  });
  const done = new Promise((resolve) => {
    const t = setTimeout(() => {
      facts.timedOut = true; resolve();
    }, TIMEOUT);
    req.on('end', () => {
      clearTimeout(t); facts.echo = Number(body); resolve();
    });
    req.on('error', () => {
      clearTimeout(t); resolve();
    });
  });
  const chunk = Buffer.alloc(16384, 0x61);
  let sent = 0;
  const pump = () => {
    while (sent < SIZE) {
      const n = Math.min(chunk.length, SIZE - sent);
      sent += n;
      if (!req.write(chunk.subarray(0, n))) {
        req.once('drain', pump); return;
      }
    }
    req.end();
  };
  pump();
  await done;
  client.destroy();
  await closeServer(srv);
  return facts;
}

async function downloadArm(clientLib, size) {
  const facts = {
    bytes: 0, err: null, timedOut: false, before: null, after: null,
    setCall: null, clientErrors: []
  };
  const srv = http2.createServer((req, res) => {
    res.writeHead(200, { 'content-type': 'application/octet-stream' });
    const chunk = Buffer.alloc(16384, 0x61);
    let sent = 0;
    const pump = () => {
      while (sent < SIZE) {
        const n = Math.min(chunk.length, SIZE - sent);
        sent += n;
        if (!res.write(chunk.subarray(0, n))) {
          res.once('drain', pump); return;
        }
      }
      res.end();
    };
    pump();
  });
  srv.on('error', () => {});
  const port = await listen(srv);
  const client = clientLib.connect(`http://127.0.0.1:${port}`);
  client.on('error', (e) => facts.clientErrors.push(verdict(e)));
  client.on('connect', () => {
    facts.before = windows(client);
    try {
      client.setLocalWindowSize(size);
      facts.setCall = 'ok';
    } catch (e) {
      facts.setCall = verdict(e);
    }
    facts.after = windows(client);
  });
  const req = client.request({ ':method': 'GET', ':path': '/' });
  req.on('error', (e) => {
    facts.err = verdict(e);
  });
  req.on('data', (c) => {
    facts.bytes += c.length;
  });
  const done = new Promise((resolve) => {
    const t = setTimeout(() => {
      facts.timedOut = true; resolve();
    }, TIMEOUT);
    req.on('end', () => {
      clearTimeout(t); resolve();
    });
    req.on('error', () => {
      clearTimeout(t); resolve();
    });
  });
  await done;
  client.destroy();
  await closeServer(srv);
  return facts;
}

test('setLocalWindowSize raise on the server grants the connection window', async () => {
  const node = await uploadArm(http2, 2 ** 20);
  const expected = {
    echo: SIZE, err: null, timedOut: false,
    before: { eff: 65535, live: 65535 },
    after: { eff: 1048576, live: 1048576 },
    setCall: 'ok', serverErrors: []
  };
  assert.deepStrictEqual(node, expected, 'read off the running node binary');
  assert.deepStrictEqual(await uploadArm(h2lean, 2 ** 20), node);
});

test('setLocalWindowSize decrease on the server leaves the live window alone', async () => {
  const node = await uploadArm(http2, 20);
  const expected = {
    echo: SIZE, err: null, timedOut: false,
    before: { eff: 65535, live: 65535 },
    after: { eff: 20, live: 65535 },
    setCall: 'ok', serverErrors: []
  };
  assert.deepStrictEqual(node, expected, 'read off the running node binary');
  assert.deepStrictEqual(await uploadArm(h2lean, 20), node);
});

test('setLocalWindowSize raise on the client grants the connection window', async () => {
  const node = await downloadArm(http2, 2 ** 20);
  const expected = {
    bytes: SIZE, err: null, timedOut: false,
    before: { eff: 65535, live: 65535 },
    after: { eff: 1048576, live: 1048576 },
    setCall: 'ok', clientErrors: []
  };
  assert.deepStrictEqual(node, expected, 'read off the running node binary');
  assert.deepStrictEqual(await downloadArm(h2lean, 2 ** 20), node);
});

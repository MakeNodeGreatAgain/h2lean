// Port of node's `test/parallel/test-http2-client-set-priority.js` at nodejs/node SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: eight client requests pass options.weight -1, 0, 1, 16,
// 256, 257, 512 and undefined. Each server stream asserts that
// state.sumDependencyWeight is 0 and state.weight is 16, answers and ends with
// 'test', and the client must receive the body and close.
//
// Adaptations: common.mustCall/skip and expectWarning become recorded facts and
// a bounded close promise; one server serves the eight sequential requests of
// each arm, so the same scenario runs over all four server/client pairs. The
// server state is read inside the 'stream' handler, before either side closes.
//
// Node values pinned (read off the running v26.12.1 binary): every one of the
// eight inputs yields { weight: 16, sumDependencyWeight: 0 } on the server,
// status 200, body 'test', events ['response', 'end', 'close'] and no error on
// the client. node also emits DEP0194 once per process on the first request
// that carries a weight; h2lean uses util.deprecate with the same code, so the
// count in one process stays one and the warning is asserted separately in a
// clean child process for each implementation.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const { spawnSync } = require('node:child_process');
const nodeHttp2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');

const WEIGHTS = [-1, 0, 1, 16, 256, 257, 512, undefined];
const warnings = [];
process.on('warning', (w) => warnings.push(w.code));

function withTimeout(promise, ms, label) {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error(`timeout: ${label}`)), ms);
    timer.unref();
    promise.then(resolve, reject);
  });
}

function once(emitter, name) {
  return new Promise((resolve) => emitter.once(name, resolve));
}

async function priorityArm(serverLib, clientLib) {
  const srv = serverLib.createServer();
  const serverStates = [];
  const results = [];
  srv.on('error', () => {});
  srv.on('stream', (stream) => {
    serverStates.push({
      weight: stream.state.weight,
      sumDependencyWeight: stream.state.sumDependencyWeight
    });
    stream.respond();
    stream.end('test');
  });
  const port = await listen(srv);
  try {
    for (const input of WEIGHTS) {
      const client = clientLib.connect(`http://127.0.0.1:${port}`);
      client.on('error', () => {});
      try {
        const req = input === undefined
          ? client.request({}, {})
          : client.request({}, { weight: input });
        const observed = {
          input: input === undefined ? 'undefined' : input,
          status: null,
          body: '',
          events: [],
          errors: []
        };
        req.on('response', (headers) => {
          observed.status = headers[':status'];
          observed.events.push('response');
        });
        req.on('data', (chunk) => {
          observed.body += chunk.toString();
        });
        req.on('error', (err) => {
          observed.events.push('error');
          observed.errors.push(err.code);
        });
        req.on('end', () => observed.events.push('end'));
        req.on('close', () => observed.events.push('close'));
        await withTimeout(once(req, 'close'), 6000, `priority close for ${observed.input}`);
        observed.serverState = serverStates[serverStates.length - 1];
        results.push(observed);
      } finally {
        client.destroy();
      }
    }
  } finally {
    for (const session of srv.sessions || []) {
      session.destroy();
    }
    await closeServer(srv);
  }
  return results;
}

const nodeFacts = WEIGHTS.map((input) => ({
  input: input === undefined ? 'undefined' : input,
  status: 200,
  body: 'test',
  events: ['response', 'end', 'close'],
  errors: [],
  serverState: { weight: 16, sumDependencyWeight: 0 }
}));

test('upstream: priority options emit DEP0194 once on node', async () => {
  const before = warnings.filter((code) => code === 'DEP0194').length;
  const srv = nodeHttp2.createServer();
  srv.on('error', () => {});
  srv.on('stream', (stream) => {
    stream.respond();
    stream.end('test');
  });
  const port = await listen(srv);
  const client = nodeHttp2.connect(`http://127.0.0.1:${port}`);
  client.on('error', () => {});
  try {
    const req = client.request({}, { weight: 16 });
    req.resume();
    await withTimeout(once(req, 'close'), 6000, 'node priority warning round');
  } finally {
    client.destroy();
    for (const session of srv.sessions || []) {
      session.destroy();
    }
    await closeServer(srv);
  }
  // Measured: node emits exactly one DEP0194 warning per process for the
  // deprecated priority option. util.deprecate shares the process-wide code, so
  // the h2lean arm below runs in a clean child process rather than this one.
  assert.strictEqual(warnings.filter((code) => code === 'DEP0194').length - before, 1,
    'read off the running v26.12.1 binary');
});

function deprecationInChild(libPath) {
  const script = `
    const warnings = [];
    process.on('warning', (w) => warnings.push({ name: w.name, code: w.code, message: w.message }));
    const http2 = require(${JSON.stringify(libPath)});
    const srv = http2.createServer();
    srv.on('request', (req, res) => { res.writeHead(200); res.end('test'); });
    srv.listen(0, '127.0.0.1', () => {
      const c = http2.connect('http://127.0.0.1:' + srv.address().port);
      c.on('error', () => {});
      c.on('connect', () => {
        const req = c.request({}, { weight: 16 });
        req.resume();
        req.on('close', () => setTimeout(() => {
          process.stdout.write(JSON.stringify(warnings));
          c.destroy();
          srv.close();
        }, 50));
      });
    });
  `;
  const run = spawnSync(process.execPath, ['-e', script], {
    encoding: 'utf8', timeout: 10000
  });
  assert.strictEqual(run.status, 0, run.stderr);
  return JSON.parse(run.stdout);
}

test('upstream: h2lean emits the same DEP0194 warning for the weight option', () => {
  const expected = [{
    name: 'DeprecationWarning',
    code: 'DEP0194',
    message: 'Priority signaling has been deprecated as of RFC 9113.'
  }];
  assert.deepStrictEqual(deprecationInChild(require.resolve('node:http2')), expected,
    'read off the running v26.12.1 binary');
  assert.deepStrictEqual(deprecationInChild(require.resolve('../../index')), expected,
    'h2lean: measured on v26.12.1');
});

test('upstream: every weight is accepted and the server sees the default state', async () => {
  const measured = await priorityArm(nodeHttp2, nodeHttp2);
  assert.deepStrictEqual(measured, nodeFacts, 'read off the running v26.12.1 binary');
  for (const [serverLib, clientLib] of [
    [h2lean, nodeHttp2], [nodeHttp2, h2lean], [h2lean, h2lean]
  ]) {
    const ours = await priorityArm(serverLib, clientLib);
    assert.deepStrictEqual(ours, nodeFacts,
      `client=${clientLib === h2lean ? 'h2lean' : 'node'} server=${serverLib === h2lean ? 'h2lean' : 'node'}`);
  }
});

// Port of node's `test/parallel/test-http2-clean-output.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream's scenario: a child of the test file creates an h2 server, connects a
// client, closes both from the client's 'connect' event and exits; the parent
// asserts the child wrote nothing to either stdio stream and exited with status
// 0. The point is liveness with no diagnostic noise: neither stack may leave a
// ref'd handle or emit a late warning on a clean close.
//
// Adaptations: upstream spawns the test file itself with a 'child' argument; a
// child that re-required this test file would run the whole differential suite,
// so the child is `process.execPath -e` with an inline server/client script, run
// once with node:http2 as the server and once with h2lean. The client is node's
// on both arms, as upstream's is. `spawnSync` becomes async `spawn` with piped
// stdio, a bounded kill timer and a recorded exit status: a synchronous child
// would block the parent's own event loop and freeze the server it is measuring
// (CONTRIBUTING.md §2). common.hasCrypto/skip/mustCall are h2c here and become
// the recorded facts below.
//
// Node values pinned (read off the running v26.12.1 binary): stdout '', stderr
// '' and exit status 0 for the child that closes its session on 'connect'.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const { spawn } = require('node:child_process');
const nodeHttp2 = require('node:http2');
const h2lean = require('../../index');

const CHILD_SCRIPT = `
'use strict';
const clientLib = require('node:http2');
const serverLib = process.argv[1] === 'node' ? clientLib : require(process.argv[2]);
const server = serverLib.createServer();
server.on('error', () => {});
server.listen(0, '127.0.0.1', () => {
  const client = clientLib.connect('http://127.0.0.1:' + server.address().port);
  client.on('error', () => {});
  client.on('connect', () => {
    client.close();
    server.close();
  });
});
`;

// The label is decided by identity, so the same child script serves both arms:
// 'node' takes node's module, the other label takes the parent's resolved index.
function childArm(serverLib) {
  return new Promise((resolve, reject) => {
    const args = serverLib === nodeHttp2
      ? ['-e', CHILD_SCRIPT, 'node']
      : ['-e', CHILD_SCRIPT, 'h2lean', require.resolve('../../index')];
    const child = spawn(process.execPath, args, {
      stdio: ['ignore', 'pipe', 'pipe']
    });
    let stdout = '';
    let stderr = '';
    child.stdout.setEncoding('utf8');
    child.stderr.setEncoding('utf8');
    child.stdout.on('data', (chunk) => {
      stdout += chunk;
    });
    child.stderr.on('data', (chunk) => {
      stderr += chunk;
    });
    const timer = setTimeout(() => {
      child.kill();
      reject(new Error('timeout: clean-output child did not exit'));
    }, 5000);
    child.on('error', (err) => {
      clearTimeout(timer);
      reject(err);
    });
    child.on('close', (code, signal) => {
      clearTimeout(timer);
      resolve({ stdout, stderr, status: signal === null ? code : `signal:${signal}` });
    });
  });
}

test('upstream clean output: a clean close is silent and exits 0 on both stacks', async () => {
  const nodeFacts = await childArm(nodeHttp2);
  const h2leanFacts = await childArm(h2lean);
  assert.deepStrictEqual(h2leanFacts, nodeFacts);
  assert.deepStrictEqual(nodeFacts, { stdout: '', stderr: '', status: 0 },
    'read off the running v26.12.1 binary: no output and a zero exit status');
});

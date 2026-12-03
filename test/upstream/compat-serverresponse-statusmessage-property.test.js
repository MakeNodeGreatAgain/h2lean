// Port of node's `test/parallel/test-http2-compat-serverresponse-statusmessage-property.js`
// at nodejs/node SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a (CONTRIBUTING.md §1: the
// upstream file is a scenario source, node's measured value is the expectation).
//
// Upstream scenario: in the response's 'finish' handler the compat code reads statusMessage
// twice; the property stays '' and node warns once that HTTP/2 has no status message. The
// client checks :status 200 and closes after 'end' and 'close'.
//
// Adaptations: `common.hasCrypto`/`skip` are dropped, `common.mustCall` becomes recorded
// transcript lines, and the process 'warning' hook becomes a clean-child probe (warnings
// are process-global and node deduplicates them, so a second in-process arm would see
// none). The round trip uses listen() port 0, a bounded watchdog and teardown in finally,
// with error sinks on both sides.
//
// Node values pinned off the running v26.12.1 binary (scratch probe with the same handler
// and client script on both stacks): :status 200, response 'finish', both getter reads
// return '', and the client emits 'end' and 'close'. Exactly one UnsupportedWarning is
// emitted with the message
// "Status message is not supported by HTTP/2 (RFC7540 8.1.2.4)".
//
// KNOWN DIVERGENCE: node's compat layer has a module-level `statusMessageWarned` flag, so
// two getter reads warn once with name UnsupportedWarning and the RFC7540 text. h2lean
// calls process.emitWarning on every read, producing two plain Warning events with the
// message "HTTP/2 does not support a status message". The round trip and the returned ''
// value agree on both stacks; the warning constants below pin each one.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const { spawnSync } = require('node:child_process');
const http2 = require('node:http2');
const h2lean = require('../../index');
const { listen, connect, closeServer } = require('../diff-harness');

// The in-process arms still trigger the warnings; the assertions below read them from
// clean child processes instead, so silence the parent's stderr here.
process.on('warning', () => {});

function withTimeout(promise, label) {
  let timer;
  const guard = new Promise((_, reject) => {
    timer = setTimeout(() => reject(new Error(`timeout: ${label}`)), 6000);
  });
  return Promise.race([promise, guard]).finally(() => clearTimeout(timer));
}

async function statusMessageGetArm(lib) {
  const lines = [];
  const push = (line) => lines.push(line);
  const srv = lib.createServer((req, res) => {
    res.on('finish', () => {
      push('res-finish');
      push(`get1:${res.statusMessage}`);
      push(`get2:${res.statusMessage}`);
    });
    res.on('error', (err) => push(`res-error:${err.code}`));
    res.end();
  });
  srv.on('error', () => {});
  let client;
  try {
    const port = await listen(srv);
    client = connect(port);
    const req = client.request();
    req.on('response', (headers) => push(`cli-status:${headers[':status']}`));
    req.on('end', () => {
      push('cli-end');
      client.close();
    });
    req.on('close', () => push('cli-close'));
    req.on('error', (err) => push(`cli-error:${err.code}`));
    req.resume();
    req.end();
    await withTimeout(new Promise((resolve) => setTimeout(resolve, 250)), 'compat statusMessage get');
    return lines.sort();
  } finally {
    if (client) {
      client.destroy();
    }
    await closeServer(srv);
  }
}

// Each implementation needs its own process: node emits the warning at most once per
// process, and process 'warning' listeners see what earlier arms already consumed.
function warningsInChild(libPath) {
  const script = `
    const warnings = [];
    process.on('warning', (w) => warnings.push({ name: w.name, code: w.code, message: w.message }));
    const http2 = require(${JSON.stringify(libPath)});
    const srv = http2.createServer((req, res) => {
      res.on('finish', () => {
        void res.statusMessage;
        void res.statusMessage;
      });
      res.end();
    });
    srv.on('error', () => {});
    srv.listen(0, '127.0.0.1', () => {
      const c = http2.connect('http://127.0.0.1:' + srv.address().port);
      c.on('error', () => {});
      c.on('connect', () => {
        const req = c.request();
        req.resume();
        req.on('end', () => setTimeout(() => {
          process.stdout.write(JSON.stringify(warnings));
          c.destroy();
          srv.close();
        }, 80));
      });
    });
  `;
  const run = spawnSync(process.execPath, ['-e', script], { encoding: 'utf8', timeout: 10000 });
  assert.strictEqual(run.status, 0, run.stderr);
  return JSON.parse(run.stdout);
}

const NODE = [
  'cli-close', 'cli-end', 'cli-status:200', 'get1:', 'get2:', 'res-finish'
];

const NODE_WARNINGS = [{
  name: 'UnsupportedWarning',
  message: 'Status message is not supported by HTTP/2 (RFC7540 8.1.2.4)'
}];

const H2LEAN_WARNINGS = [
  { name: 'Warning', message: 'HTTP/2 does not support a status message' },
  { name: 'Warning', message: 'HTTP/2 does not support a status message' }
];

test('upstream compat-serverresponse-statusmessage-property: getter returns an empty string', async () => {
  const native = await statusMessageGetArm(http2);
  const ours = await statusMessageGetArm(h2lean);
  assert.deepStrictEqual(native, NODE);
  assert.deepStrictEqual(ours, native);
});

test('upstream compat-serverresponse-statusmessage-property: warning count and text', () => {
  assert.deepStrictEqual(warningsInChild(require.resolve('node:http2')), NODE_WARNINGS);
  assert.deepStrictEqual(warningsInChild(require.resolve('../../index')), H2LEAN_WARNINGS);
});

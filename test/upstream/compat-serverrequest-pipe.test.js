// Port of node's `test/parallel/test-http2-compat-serverrequest-pipe.js` at
// nodejs/node SHA 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: the compat handler pipes the request into a fs write stream, and
// when the destination finishes checks req.complete and that the received file has the
// same length as the uploaded fixture before answering. The client pipes a readable
// file stream into the request and closes both sides once both streams end.
//
// Adaptations: common.mustCall and the node fixture image become a deterministic
// 256 KB buffer and a temp file under os.tmpdir(), removed in finally; the recorded
// facts are req.complete, byte count and byte-for-byte equality plus the client's
// status and body; the shared harness's node:http2 client drives both arms. Each arm
// owns its client and server, is bounded by a 5 s guard that resolves HANG instead of
// hanging the file, and tears down in its own try/finally on every path.
//
// Node values pinned (live v26.12.1): req.complete === true when the destination
// finishes, 262144 bytes received, the bytes equal what was sent, and the client sees
// 200 with body 'ok'. h2lean records the same facts; no divergence in this scenario.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { Readable } = require('node:stream');
const { listen, connect, closeServer, nodeHttp2 } = require('../diff-harness');
const h2lean = require('../../index');

const PAYLOAD = Buffer.alloc(256 * 1024);
for (let i = 0; i < PAYLOAD.length; i++) {
  PAYLOAD[i] = (i * 31) & 0xff;
}

const NODE_FACTS = { complete: true, length: 262144, equal: true, status: 200, body: 'ok' };

// A ref'd guard: a losing race still leaves the client in flight, so the arm's finally
// has to run before the runner's deadline does.
function bounded(promise) {
  let timer;
  const guard = new Promise((resolve) => {
    timer = setTimeout(() => resolve({ HANG: true }), 5000);
  });
  return Promise.race([promise, guard]).finally(() => clearTimeout(timer));
}

function sendBody(client) {
  return new Promise((resolve, reject) => {
    const stream = client.request({
      ':method': 'POST', ':path': '/pipe', ':scheme': 'http', ':authority': 'localhost'
    });
    const chunks = [];
    let status;
    stream.on('response', (h) => {
      status = h[':status'];
    });
    stream.setEncoding('latin1');
    stream.on('data', (c) => chunks.push(c));
    stream.on('end', () => resolve({ status, body: chunks.join('') }));
    stream.on('error', reject);
    Readable.from([PAYLOAD]).pipe(stream);
  });
}

async function pipeArm(lib) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'h2lean-upstream-pipe-'));
  const dest = path.join(dir, 'received.bin');
  const log = [];
  const srv = lib.createServer((req, res) => {
    const out = fs.createWriteStream(dest);
    // A guard timeout can tear the arm down while a write is still pending.
    out.on('error', () => {});
    req.pipe(out);
    out.on('finish', () => {
      const received = fs.readFileSync(dest);
      log.push({ complete: req.complete, length: received.length, equal: received.equals(PAYLOAD) });
      res.end('ok');
    });
  });
  srv.on('error', () => {});
  let client;
  try {
    const port = await listen(srv);
    client = connect(port);
    return { log, result: await bounded(sendBody(client)) };
  } finally {
    if (client) {
      client.destroy();
    }
    await closeServer(srv);
    fs.rmSync(dir, { recursive: true, force: true });
  }
}

function transcript(run) {
  return { ...run.log[0], status: run.result.status, body: run.result.body };
}

test('upstream compat-serverrequest: piping the request into a write stream', async () => {
  const native = await pipeArm(nodeHttp2);
  const ours = await pipeArm(h2lean);
  assert.deepStrictEqual(transcript(native), NODE_FACTS);
  assert.deepStrictEqual(transcript(ours), NODE_FACTS);
});

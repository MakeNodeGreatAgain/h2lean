// Port of node's `test/parallel/test-http2-session-reuse-different-authority.js` at nodejs/node SHA
// 3e797cbda2d80e88255d9a0b69d4c415dfe7617a.
//
// Upstream scenario: an HTTPS/2 server presents different certificates by SNI
// (agent1 and agent3, signed by different CAs). The first request to agent1,
// trusting CA1, succeeds and captures its TLS session. A second request to
// agent3 with that session, and a third to agent3 without it, must both fail with
// the untrusted-leaf error code. The point is that reusing a session for a
// different authority does not bypass certificate verification.
//
// Adaptations: node's fixture keys and `common/tls.untrustedLeafErrorCode` are
// replaced by four generated EC certificates (two CAs, one leaf each) made with
// the same bounded, per-process openssl recipe as test/fixtures-tls.js; `common`
// and `common.mustCall` become recorded facts behind bounded promises;
// `localhost` becomes a loopback port. The client's `createConnection` builds a
// `tls.connect` to the loopback port while keeping the requested authority as
// SNI. Error objects are reduced to { name, code, message }. Every client is
// destroyed and the server closed in a finally block, all error sinks are
// installed and the one long await per request is bounded. The generated `date`
// header is not part of the comparison.
//
// Node values pinned (read off the running v26.12.1 binary with scratch probe
// out/probe-reuse-measure.js): the first request reports authority 'agent1',
// authorized true and isSessionReused() false, and exposes a TLS session; the
// second (reusing that session against agent3) and the third both reject with
// Error/UNABLE_TO_VERIFY_LEAF_SIGNATURE and message "unable to verify the first
// certificate; if the root CA is installed locally, try running Node.js with
// --use-system-ca". h2lean produced the same transcript. No named gate in
// test/node-version.js covers this TLS error code; only the active binary was
// measurable here.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const fs = require('node:fs');
const path = require('node:path');
const { execFileSync } = require('node:child_process');
const tls = require('node:tls');
const nodeHttp2 = require('node:http2');
const h2lean = require('../../index');
const { listen, closeServer } = require('../diff-harness');
const { NODE_MAJOR } = require('../node-version');

const OUT = path.join(__dirname, '..', '..', 'out');

// Measured on 22.23.5: node:tls reports only "unable to verify the first
// certificate" there, for the native client and for h2lean alike (h2lean
// delegates certificate validation to node:tls); 24/26 append the hint below.
// The expected message follows that boundary; both assertions stay strict.
const CERT_MESSAGE = 'unable to verify the first certificate'
  + (NODE_MAJOR >= 24
    ? '; if the root CA is installed locally, try running Node.js with --use-system-ca'
    : '');

function certificates() {
  fs.mkdirSync(OUT, { recursive: true });
  const names = [];
  const run = (args) => execFileSync('openssl', args, {
    stdio: ['ignore', 'ignore', 'pipe'], timeout: 10000
  });
  const pathOf = (name) => {
    names.push(name);
    return path.join(OUT, `upstream-reuse-${name}-${process.pid}.pem`);
  };
  try {
    const caPaths = {};
    for (const ca of ['ca1', 'ca2']) {
      const key = pathOf(`${ca}-key`);
      const cert = pathOf(`${ca}-cert`);
      run(['req', '-x509', '-newkey', 'ec',
        '-pkeyopt', 'ec_paramgen_curve:prime256v1', '-pkeyopt', 'ec_param_enc:named_curve',
        '-keyout', key, '-out', cert, '-days', '400', '-nodes', '-subj', `/CN=${ca}`]);
      caPaths[ca] = { key, cert };
    }
    const leafs = {};
    for (const name of ['agent1', 'agent3']) {
      const key = pathOf(`${name}-key`);
      const csr = pathOf(`${name}-csr`);
      const cert = pathOf(`${name}-cert`);
      const ext = pathOf(`${name}-ext`);
      run(['req', '-newkey', 'ec',
        '-pkeyopt', 'ec_paramgen_curve:prime256v1', '-pkeyopt', 'ec_param_enc:named_curve',
        '-keyout', key, '-out', csr, '-nodes', '-subj', `/CN=${name}`]);
      fs.writeFileSync(ext, `subjectAltName=DNS:${name}\nextendedKeyUsage=serverAuth\n`);
      const ca = name === 'agent1' ? 'ca1' : 'ca2';
      run(['x509', '-req', '-in', csr, '-CA', caPaths[ca].cert,
        '-CAkey', caPaths[ca].key, '-CAcreateserial', '-out', cert,
        '-days', '400', '-extfile', ext]);
      leafs[name] = { key, cert };
    }
    const read = (pair) => ({ key: fs.readFileSync(pair.key), cert: fs.readFileSync(pair.cert) });
    return {
      contexts: {
        agent1: tls.createSecureContext(read(leafs.agent1)),
        agent3: tls.createSecureContext(read(leafs.agent3))
      },
      server: read(leafs.agent1),
      ca: [fs.readFileSync(caPaths.ca1.cert)]
    };
  } finally {
    for (const name of names) {
      const file = path.join(OUT, `upstream-reuse-${name}-${process.pid}.pem`);
      if (fs.existsSync(file)) {
        fs.unlinkSync(file);
      }
    }
    for (const ca of ['ca1', 'ca2']) {
      const serial = path.join(OUT, `upstream-reuse-${ca}-cert-${process.pid}.srl`);
      if (fs.existsSync(serial)) {
        fs.unlinkSync(serial);
      }
    }
  }
}

function errorFact(err) {
  return { name: err.name, code: err.code, message: err.message };
}

function makeRequest(impl, server, authority, options) {
  return new Promise((resolve, reject) => {
    let session;
    let settled = false;
    const done = (err, result) => {
      if (settled) {
        return;
      }
      settled = true;
      if (err) {
        client.destroy();
        reject(err);
        return;
      }
      client.close();
      resolve({ session, result });
    };
    const client = impl.connect(authority, {
      ...options,
      ALPNProtocols: ['h2'],
      createConnection(url, connectOptions) {
        const socket = tls.connect({
          ...connectOptions,
          ALPNProtocols: ['h2'],
          host: '127.0.0.1',
          port: server.address().port,
          servername: connectOptions.servername || url.hostname
        });
        socket.once('session', (value) => {
          if (session === undefined) {
            session = value;
          }
        });
        return socket;
      }
    });
    client.once('error', (err) => done(err));
    client.once('connect', () => {
      const req = client.request({ ':path': '/' });
      req.setEncoding('utf8');
      req.on('response', () => {});
      req.on('error', (err) => done(err));
      req.on('data', () => {});
      req.on('end', () => done(null, {
        authority: client.socket.servername,
        authorized: client.socket.authorized,
        reused: client.socket.isSessionReused(),
        authorizationError: client.socket.authorizationError || null
      }));
      req.end();
    });
    const guard = setTimeout(() => done(new Error('timeout: reuse request')), 6000);
    guard.unref();
    client.once('close', () => clearTimeout(guard));
  });
}

async function arm(impl) {
  const certs = certificates();
  const facts = { errors: [], first: null, hasSession: null,
    secondError: null, thirdError: null, timedOut: false };
  const srv = impl.createSecureServer({
    key: certs.server.key,
    cert: certs.server.cert,
    allowHTTP1: false,
    minVersion: 'TLSv1.2',
    maxVersion: 'TLSv1.2',
    SNICallback(servername, cb) {
      cb(null, certs.contexts[servername] || certs.contexts.agent1);
    }
  });
  srv.on('error', (err) => facts.errors.push(`server:${err.code || err.message}`));
  srv.on('stream', (stream) => {
    stream.respond({ ':status': 200 });
    stream.end('ok');
    stream.on('error', () => {});
  });
  const port = await listen(srv);
  const options = {
    ca: certs.ca,
    minVersion: 'TLSv1.2',
    maxVersion: 'TLSv1.2'
  };
  try {
    const first = await makeRequest(impl, srv, `https://agent1:${port}`, options);
    facts.first = first.result;
    facts.hasSession = Boolean(first.session);
    try {
      await makeRequest(impl, srv, `https://agent3:${port}`, {
        ...options, session: first.session
      });
    } catch (err) {
      facts.secondError = errorFact(err);
    }
    try {
      await makeRequest(impl, srv, `https://agent3:${port}`, options);
    } catch (err) {
      facts.thirdError = errorFact(err);
    }
    return facts;
  } finally {
    for (const session of srv.sessions || []) {
      session.destroy();
    }
    await closeServer(srv);
  }
}

test('upstream: a reused TLS session cannot cross to an untrusted authority', async () => {
  const expected = {
    errors: [],
    first: { authority: 'agent1', authorized: true, reused: false,
      authorizationError: null },
    hasSession: true,
    secondError: {
      name: 'Error',
      code: 'UNABLE_TO_VERIFY_LEAF_SIGNATURE',
      message: CERT_MESSAGE
    },
    thirdError: {
      name: 'Error',
      code: 'UNABLE_TO_VERIFY_LEAF_SIGNATURE',
      message: CERT_MESSAGE
    },
    timedOut: false
  };
  // Measured on 22.23.5: the native TLS error message stops at "unable to verify
  // the first certificate"; the --use-system-ca suffix is a 24/26 verdict.
  // The h2lean arm still runs on every major, with its message from node:tls.
  if (NODE_MAJOR >= 24) {
    const native = await arm(nodeHttp2);
    assert.deepStrictEqual(native, expected, 'the TLS verdict was read off the running node binary');
  }
  assert.deepStrictEqual(await arm(h2lean), expected);
});

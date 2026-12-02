'use strict';
// A POST whose writable half the client never ends, server answers and ends. Does the
// client stream close, and with what rstCode / event order?
const http2 = require('node:http2');
const h2lean = require('../index');

function arm(lib, label, done) {
  const out = { events: [] };
  const t = setTimeout(finish, 3000);
  function finish() {
    if (out.done) {
      return;
    }
    out.done = 1; clearTimeout(t);
    console.log(label, JSON.stringify(out));
    c?.destroy();
    srv.close(() => done());
    setTimeout(done, 300);
  }
  const srv = lib.createServer();
  srv.on('error', () => {});
  srv.on('stream', (stream) => {
    stream.on('error', (e) => out.events.push('srv-error:' + e.code));
    stream.on('aborted', () => out.events.push('srv-aborted'));
    stream.on('close', () => out.events.push('srv-close:' + stream.rstCode));
    stream.respond({ ':status': 200 });
    stream.end('ok');
  });
  let c;
  srv.listen(0, '127.0.0.1', () => {
    c = lib.connect(`http://127.0.0.1:${srv.address().port}`);
    c.on('error', () => {});
    const req = c.request({ ':method': 'POST', ':path': '/x' });
    req.on('error', (e) => out.events.push('cli-error:' + e.code));
    req.on('aborted', () => out.events.push('cli-aborted'));
    req.on('response', () => {
      out.events.push('cli-response'); req.resume();
    });
    req.on('end', () => out.events.push('cli-end'));
    req.on('close', () => {
      out.events.push('cli-close:' + req.rstCode); finish();
    });
    // deliberately no req.end()
  });
}
arm(http2, 'node  ', () => arm(h2lean, 'h2lean', () => process.exit(0)));

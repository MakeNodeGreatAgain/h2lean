// Divergence probe (DIVERGENCES 54): graceful session.close() with a parked
// response. A client that never reads parks the server's response on flow
// control; the server then calls session.close(). Question: does either stack
// arm a timer that finishes the close on its own, or does the session stay
// open until the socket is broken? Both arms now hold through the watch. With
// the former client arrival credit (entry 48), the h2lean pair finished the
// unread response and closed at once -- the mechanism, not a closing timer.
'use strict';
const http2 = require('node:http2');
const lean = require('../index');

const BODY = 1 << 20; // 1 MiB, far above the default 65535 connection window
const WAIT_MS = 10000; // how long we watch for a self-close

function runArm(name, createServer, connect) {
  return new Promise((resolve) => {
    const events = [];
    const srv = createServer((req, res) => {
      res.writeHead(200);
      res.end(Buffer.alloc(BODY));
    });
    let session = null;
    srv.on('session', (s) => {
      session = s;
    });
    srv.on('session', (s) => {
      events.push('session-new');
      s.on('close', () => events.push('session-close'));
      s.on('goaway', (code) => events.push('goaway:' + code));
    });
    srv.listen(0, '127.0.0.1', () => {
      const port = srv.address().port;
      const client = connect(`http://127.0.0.1:${port}`);
      client.on('error', () => {});
      const req = client.request({ ':path': '/' });
      req.on('error', () => {});
      req.on('response', () => {
        // Response headers arrived; the body parks on flow control because
        // the client never reads and never credits. Ask the server to close.
        setTimeout(() => {
          if (session) {
            session.close();
          }
          events.push('close-called');
        }, 300);
      });
      // Reader that stalls: read nothing for the whole probe.
      req.pause();

      const t0 = Date.now();
      const timer = setTimeout(() => {
        events.push('watch-timeout');
        finish();
      }, WAIT_MS);
      function finish() {
        clearTimeout(timer);
        const before = events.slice();
        // Break the socket to prove close still arrives on teardown.
        if (client.socket) {
          client.socket.destroy();
        } else {
          client.destroy();
        }
        setTimeout(() => resolve({ name, events: before, after: events.slice(), ms: Date.now() - t0 }), 1500);
      }
      client.on('close', () => events.push('client-close'));
    });
  });
}

(async () => {
  const a = await runArm(
    'node',
    () => http2.createServer((req, res) => {
      res.writeHead(200);
      res.end(Buffer.alloc(BODY));
    }),
    (u) => http2.connect(u)
  );
  console.log(a.name, 'watch', JSON.stringify(a.events), 'after-break', JSON.stringify(a.after), `ms=${a.ms}`);
  const b = await runArm(
    'lean',
    () => lean.createServer((req, res) => {
      res.writeHead(200);
      res.end(Buffer.alloc(BODY));
    }),
    (u) => lean.connect(u)
  );
  console.log(b.name, 'watch', JSON.stringify(b.events), 'after-break', JSON.stringify(b.after), `ms=${b.ms}`);
  process.exit(0);
})();

'use strict';
// What does the socket 'data' delivery path cost per read, against the onread
// delivery net.Socket offers? onread installs a user buffer at the C++ handle
// (useUserBuffer) and onStreamRead (internal/stream_base_commons) calls the
// callback INSTEAD of building a FastBuffer and pushing it through the
// Readable: the whole push -> addChunk -> 'data' emit machinery is skipped.
// The motivation: node:http2 consumes socket reads inside nghttp2's C++ handle
// and never pays that machinery; a pure-JS stack paying it per read is a gap
// node's own client does not have.
//
// Scope notes read out of the bundled net.js before measuring:
//   * onread is a Socket CONSTRUCTOR option (net.js:736-746) read once at
//     initSocketHandle -- it cannot be retrofitted onto an accepted socket.
//     The server's onconnection builds the socket with a fixed option list
//     (net.js:2801) and kBuffer/kBufferCb are module-private symbols, so the
//     SERVER side cannot take the option through any public path. h2lean's
//     client, which builds its own h2c socket in connect(), can.
//   * `buffer` may be a function: a fresh buffer is generated per read and
//     carried back to C++ as onStreamRead's return value (nodejs/node#34375).
//   * EOF still goes through stream.push(null) -- 'end' and 'close' fire as
//     usual; pause()/resume() readStop/readStart around the user buffer.
//
// What the runs below measured, and what the two granularities actually
// measure. The fixed-buffer onread arm is ~40% under the 'data' arm at 16 KiB
// writes and ~10-15% under at 1.4 KiB writes. Where the saving comes from is
// pinned by the buffer-as-function arm: it allocates a fresh 64 KiB per read
// exactly as 'data' does and lands at PARITY -- the push/FastBuffer machinery
// measures as nothing at these sizes, and the whole delta is the skipped
// per-read backing allocation. What node allocates per read is measured
// (probes against the reference binary): the 'data' backing is sized to the
// octets AVAILABLE at the read event, capped at 65536 -- a 100-octet delivery
// carries an exactly-100 backing, 8192 available -> 8192, a full-buffer
// 65068-octet delivery still carries 65536 -- fresh every delivery, never
// shared, never pooled. So the micro's 40% is the allocation at the streaming
// shape (socket buffer full -> 64 KiB backings, malloc plus first-touch
// faults); a small response's read allocates a few hundred octets and is
// already cheap. That is why the composed prototype (fixed buffer + copy-out
// at the retention points, client-session.js _ownSlice) could not win at the
// application level: the copy-out at the DATA hand-over re-pays the same
// exact-size allocation the 'data' path would have paid, plus a memcpy, and
// what it removes (push machinery ~ 0) cannot cover the memcpy.
//
// The two granularities do NOT measure the same bottleneck, and the absolute
// ns/delivery is not comparable across them: at 1.4 KiB writes every ~64 KiB
// read implies 45.8 write() calls on the writer against 4.0 at 16 KiB writes,
// and the writer -- identical across arms within a case -- dominates the
// clock. Per-octet (ns/MiB) and writes/delivery are printed alongside; the
// within-case arm deltas stay the valid reader-side comparison.
//
// Arms, one loopback TCP connection each, identical writer on the server side:
//   data      -- socket.on('data'): the shipped shape
//   onread    -- fixed reused buffer
//   onreadgen -- buffer as a function: fresh allocUnsafe per read
// Two writer granularities: 16 KiB writes (natural read batching) and 1.4 KiB
// writes (many small writes). The clock starts at accept and stops at the
// reader's close; the writer pump is common to all arms.
//
//   node bench/micro/onread-socket.js
const net = require('node:net');

const HOST = '127.0.0.1';
const BUFSZ = 65536;
const MB = 1024 * 1024;

const pendingWriters = [];
const server = net.createServer((sock) => {
  const next = pendingWriters.shift();
  if (next === undefined) {
    sock.destroy();
    return;
  }
  next(sock);
});

function bench(arm, chunk, total) {
  return new Promise((resolve, reject) => {
    let t0 = null;
    let sink = 0;
    let deliveries = 0;

    // The writer side. Same pump for every arm; drain-gated.
    pendingWriters.push((sock) => {
      sock.on('error', reject);
      const buf = Buffer.alloc(chunk, 0x61);
      let written = 0;
      t0 = process.hrtime.bigint();
      function pump() {
        while (written < total) {
          const n = Math.min(chunk, total - written);
          written += n;
          if (!sock.write(n === chunk ? buf : buf.subarray(0, n))) {
            sock.once('drain', pump);
            return;
          }
        }
        sock.end();
      }
      pump();
    });

    let reader;
    if (arm === 'data') {
      reader = net.connect({ port: PORT, host: HOST });
      reader.on('data', (b) => {
        sink += b.length;
        deliveries++;
      });
    } else {
      const gen = arm === 'onreadgen';
      reader = net.connect({
        port: PORT,
        host: HOST,
        onread: {
          buffer: gen ? () => Buffer.allocUnsafe(BUFSZ) : Buffer.alloc(BUFSZ),
          callback: (nread) => {
            sink += nread;
            deliveries++;
          }
        }
      });
    }
    reader.on('error', reject);
    reader.on('close', () => {
      resolve({ ns: Number(process.hrtime.bigint() - t0), sink, deliveries });
    });
  });
}

let PORT = 0;

async function main() {
  PORT = await new Promise((res) => {
    server.listen(0, HOST, () => res(server.address().port));
  });
  const CASES = [
    ['16 KiB writes', 16384, 128 * MB],
    ['1.4 KiB writes', 1400, 64 * MB]
  ];
  const ARMS = ['data', 'onread', 'onreadgen'];
  // warmup: one run per arm so the loopback path and the allocator are hot.
  for (const arm of ARMS) {
    await bench(arm, 16384, 8 * MB);
  }
  for (let round = 1; round <= 4; round++) {
    const order = round % 2 ? ARMS : [...ARMS].reverse();
    console.log(`--- round ${round} (${order.join(',')})`);
    for (const [label, chunk, total] of CASES) {
      const writes = Math.ceil(total / chunk);
      const mib = total / MB;
      for (const arm of order) {
        const r = await bench(arm, chunk, total);
        console.log(
          `${arm.padEnd(10)} ${label.padEnd(14)} ` +
          `${(r.ns / 1e6).toFixed(1)} ms  ${r.deliveries} deliveries  ` +
          `${(r.ns / r.deliveries).toFixed(0)} ns/delivery  ` +
          `${(r.ns / 1e6 / mib).toFixed(2)} ms/MiB  ` +
          `${(writes / r.deliveries).toFixed(1)} writes/delivery  ` +
          `${r.sink === total ? 'ok' : `SINK FAIL ${r.sink}`}`);
      }
    }
  }
  server.close();
}

main().catch((e) => {
  console.error(e);
  process.exit(1);
});

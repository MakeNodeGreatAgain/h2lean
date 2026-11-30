// What the async-iteration surface costs where it acts: the same request, server-side,
// consumed three ways -- an event-only 'data' listener (the path every arm pays for),
// read() in a pull loop (item 39's mini-Readable), and `for await` over the iterator
// (item 42's createStreamIterator). One loopback connection, one in-flight request at a
// time, so the numbers are delivery CPU and nothing else. h2lean against itself; the
// native arm is the same three shapes on node:http2 for reference.
//
//   node bench/micro/duplex-surface-cost.js            # both stacks
//   N=20000 node bench/micro/duplex-surface-cost.js
'use strict';
const N = Number(process.env.N || 10000);
const BODY = Buffer.alloc(Number(process.env.CSZ || 300), 65);

function measure(impl, consume) {
  return new Promise((resolve) => {
    const srv = impl.createServer();
    srv.on('stream', (stream) => {
      stream.on('error', () => {});
      consume(stream).then(() => {
        stream.respond({ ':status': 200 });
        stream.end('r');
      });
    });
    srv.listen(0, '127.0.0.1', () => {
      const client = impl.connect(`http://127.0.0.1:${srv.address().port}`);
      let i = 0;
      let t0 = 0n;
      const next = () => {
        if (i++ === N) {
          const ns = Number(process.hrtime.bigint() - t0) / N;
          client.destroy();
          srv.close();
          return resolve(ns);
        }
        if (i === 100) {
          t0 = process.hrtime.bigint();
        }
        const r = client.request({ ':method': 'POST', ':path': '/' });
        r.on('error', () => {});
        r.on('end', next);
        r.resume();
        r.end(BODY);
      };
      next();
    });
  });
}

const dataArm = (stream) => new Promise((res) => {
  stream.on('data', () => {});
  stream.on('end', res);
});
const pullArm = (stream) => new Promise((res) => {
  stream.on('readable', () => {
    let c;
    while ((c = stream.read()) !== null) {
      void c;
    }
  });
  stream.on('end', res);
});
const iterArm = async (stream) => {
  for await (const c of stream) {
    void c;
  }
};
const iterFnArm = async (stream) => {
  for await (const c of stream.iterator()) {
    void c;
  }
};
const toArrayArm = (stream) => stream.toArray();

(async () => {
  const stacks = [['h2lean', require('../../index')], ['node:http2', require('node:http2')]];
  const arms = [['data', dataArm], ['pull', pullArm], ['for-await', iterArm],
    ['iterator()', iterFnArm], ['toArray()', toArrayArm]];
  for (let r = 0; r < 3; r++) {
    console.log(`round ${r + 1}`);
    for (const [name, impl] of stacks) {
      let line = `  ${name.padEnd(10)}`;
      for (const [label, fn] of arms) {
        const ns = await measure(impl, fn);
        line += ` ${label}=${ns.toFixed(0)}ns`;
      }
      console.log(line);
    }
  }
})();

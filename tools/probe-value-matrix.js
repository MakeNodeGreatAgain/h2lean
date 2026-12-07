// Inbound header-value probe: one fresh connection per character, carrying a
// single regular field whose value holds that control octet. Prints what the
// server handler received and how the stream ended, on both stacks in one run.
//   node tools/probe-value-matrix.js
const net = require('node:net');
const f = require('../lib/frames');
const { Decoder } = require('../lib/hpack');

// :method GET, :path /, :scheme http from the static table, then :authority
// as a literal with the indexed static name -- nghttp2 refuses a request with
// neither :authority nor host
const PSEUDO = Buffer.from([
  0x82, 0x84, 0x86,
  0x01, 9, ...Buffer.from('localhost', 'latin1')
]);
const NAME = Buffer.from('x-probe', 'latin1');
const CODES = [];
for (let c = 0; c <= 0x1f; c++) {
  if (c !== 0x09) {
    CODES.push(c);
  }
}
CODES.push(0x7f);

function requestBlock(code) {
  // literal without indexing, new name: A <ctl> B
  const value = Buffer.from([0x41, code, 0x42]);
  return Buffer.concat([PSEUDO, Buffer.from([0, NAME.length]), NAME,
    Buffer.from([value.length]), value]);
}

function show(value) {
  if (value === undefined) {
    return 'dropped';
  }
  let text = '"';
  for (let i = 0; i < value.length; i++) {
    const c = value.charCodeAt(i);
    text += c >= 0x20 && c < 0x7f
      ? value[i]
      : '\\x' + c.toString(16).padStart(2, '0');
  }
  return text + '"';
}

function statusOf(out) {
  const i = out.indexOf(':status');
  return i === -1 ? '?' : out[i + 1];
}

async function issue(port, code, decoder) {
  return new Promise((resolve) => {
    let done = false;
    let status = '?';
    let buf = Buffer.alloc(0);
    const finish = (result) => {
      if (done) {
        return;
      }
      done = true;
      clearTimeout(timer);
      sock.destroy();
      resolve(result);
    };
    const timer = setTimeout(() => finish('timeout'), 400);
    const sock = net.connect(port, '127.0.0.1', () => {
      const block = requestBlock(code);
      const head = Buffer.alloc(f.HEADER_LEN);
      f.writeHeader(head, 0, block.length, f.HEADERS,
        f.F_END_HEADERS | f.F_END_STREAM, 1);
      const settings = Buffer.alloc(f.HEADER_LEN);
      f.writeHeader(settings, 0, 0, f.SETTINGS, 0, 0);
      sock.write(Buffer.concat([f.PREFACE, settings, head, block]));
    });
    sock.on('error', () => finish('socket-error'));
    sock.on('data', (d) => {
      buf = Buffer.concat([buf, d]);
      while (buf.length >= f.HEADER_LEN) {
        const len = (buf[0] << 16) | (buf[1] << 8) | buf[2];
        if (buf.length < f.HEADER_LEN + len) {
          break;
        }
        const type = buf[3];
        const flags = buf[4];
        const payload = buf.subarray(f.HEADER_LEN, f.HEADER_LEN + len);
        buf = buf.subarray(f.HEADER_LEN + len);
        if (type === f.HEADERS) {
          const out = [];
          decoder.decode(payload, 0, payload.length, out);
          status = statusOf(out);
        }
        if (type === f.RST_STREAM) {
          finish(`RST_STREAM code=${payload.readUInt32BE(0)}`);
        } else if (type === f.GOAWAY) {
          finish(`GOAWAY code=${payload.readUInt32BE(4)}`);
        } else if ((type === f.HEADERS || type === f.DATA) &&
                   (flags & f.F_END_STREAM)) {
          finish(`status=${status} END_STREAM`);
        }
        if (done) {
          break;
        }
      }
    });
  });
}

async function run(kind, impl) {
  const seen = new Map();
  const server = impl.createServer();
  server.on('stream', (stream, headers) => {
    seen.set(stream.id, headers['x-probe']);
    stream.on('error', () => {});
    stream.respond({ ':status': 200 });
    stream.end('ok');
  });
  server.on('sessionError', () => {});
  await new Promise((r) => server.listen(0, '127.0.0.1', r));
  const decoder = new Decoder(4096);
  for (const code of CODES) {
    const stream = await issue(server.address().port, code, decoder);
    const hex = '0x' + code.toString(16).padStart(2, '0');
    console.log(`${kind.padEnd(6)} ${hex} x-probe=${show(seen.get(1))} stream=${stream}`);
  }
  await new Promise((r) => server.close(r));
}

(async () => {
  await run('node', require('node:http2'));
  await run('h2lean', require('../index'));
})();

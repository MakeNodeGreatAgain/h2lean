// The client's accepted requests are HPACK-encoded straight into the session's staging
// buffer (Http2ClientSession._writeRequestBlockAt), so these guards watch the WIRE, not
// an internal buffer: one-frame HEADERS, the CONTINUATION split with END_STREAM on the
// first frame, replay from the request-block cache, and two blocks staged in one turn.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const net = require('node:net');
const { once } = require('node:events');
const h2lean = require('../../index');
const f = require('../../lib/frames');
const { Decoder } = require('../../lib/hpack');

function frame(type, flags, sid, payload) {
  const head = Buffer.alloc(f.HEADER_LEN);
  f.writeHeader(head, 0, payload.length, type, flags, sid);
  return Buffer.concat([head, payload]);
}

// A raw peer that sends SETTINGS first (the client holds its first request until then),
// records the request's HEADERS/CONTINUATION frames and answers each completed block.
async function withWire({ count = 1, maxFrameSize, run }) {
  const captured = [];
  const sockets = [];
  let pending = Buffer.alloc(0);
  let preface = true;
  let openSid = 0;
  let completed = 0;
  let answered;
  const done = new Promise((resolve) => {
    answered = resolve;
  });
  const settings = Buffer.alloc(f.HEADER_LEN + (maxFrameSize === undefined ? 0 : 6));
  if (maxFrameSize !== undefined) {
    f.writeHeader(settings, 0, 6, f.SETTINGS, 0, 0);
    settings.writeUInt16BE(5, f.HEADER_LEN);
    settings.writeUInt32BE(maxFrameSize, f.HEADER_LEN + 2);
  } else {
    f.writeHeader(settings, 0, 0, f.SETTINGS, 0, 0);
  }
  const srv = net.createServer((sock) => {
    sockets.push(sock);
    sock.on('error', () => {});
    sock.write(settings);
    sock.on('data', (d) => {
      pending = Buffer.concat([pending, d]);
      if (preface) {
        if (pending.length < f.PREFACE_LEN) {
          return;
        }
        pending = pending.subarray(f.PREFACE_LEN);
        preface = false;
      }
      let off = 0;
      while (off + f.HEADER_LEN <= pending.length) {
        const len = (pending[off] << 16) | (pending[off + 1] << 8) | pending[off + 2];
        if (off + f.HEADER_LEN + len > pending.length) {
          break;
        }
        const type = pending[off + 3];
        const flags = pending[off + 4];
        const sid = pending.readUInt32BE(off + 5) & 0x7fffffff;
        const payload = Buffer.from(pending.subarray(off + f.HEADER_LEN,
          off + f.HEADER_LEN + len));
        off += f.HEADER_LEN + len;
        if (type === f.HEADERS || type === f.CONTINUATION || type === f.DATA) {
          captured.push({ type, flags, sid, payload });
          if (type === f.HEADERS) {
            openSid = sid;
          }
        }
        // END_STREAM is on the first frame, END_HEADERS on the last CONTINUATION
        // when the block is split -- answer only once the whole block has arrived.
        if ((type === f.HEADERS || type === f.CONTINUATION) &&
            (flags & f.F_END_HEADERS) !== 0) {
          sock.write(frame(f.HEADERS, f.F_END_HEADERS | f.F_END_STREAM, openSid,
            Buffer.from([0x88])));
          if (++completed === count) {
            answered();
          }
        }
      }
      pending = pending.subarray(off);
    });
  });
  await new Promise((resolve) => srv.listen(0, '127.0.0.1', resolve));
  const port = srv.address().port;
  const client = h2lean.connect(`http://127.0.0.1:${port}`);
  client.on('error', () => {});
  try {
    await run(client);
    await done;
  } finally {
    client.destroy();
    for (const sock of sockets) {
      sock.destroy();
    }
    await new Promise((resolve) => srv.close(resolve));
  }
  return captured;
}

function decoded(frames) {
  const bytes = Buffer.concat(frames.map((fr) => fr.payload));
  const out = [];
  new Decoder().decode(bytes, 0, bytes.length, out);
  return out;
}

// decode() fills a flat name/value array, not an array of pairs (test/hpack.test.js).
function field(out, name) {
  for (let i = 0; i < out.length; i += 2) {
    if (out[i] === name) {
      return out[i + 1];
    }
  }
  return undefined;
}

async function get(client, headers) {
  const req = client.request(headers);
  req.on('error', () => {});
  req.resume();
  await once(req, 'end');
}

test('one-frame request HEADERS keeps END_STREAM and the field octets', async () => {
  const wire = await withWire({
    run: (c) => get(c, { ':path': '/direct', 'x-test': 'one' })
  });
  const heads = wire.filter((w) => w.type === f.HEADERS);
  assert.equal(heads.length, 1);
  assert.notEqual(heads[0].flags & f.F_END_HEADERS, 0);
  assert.notEqual(heads[0].flags & f.F_END_STREAM, 0);
  const out = decoded(heads);
  assert.equal(field(out, ':method'), 'GET');
  assert.equal(field(out, ':path'), '/direct');
  assert.equal(field(out, 'x-test'), 'one');
});

test('a block larger than maxFrameSize splits into CONTINUATION with END_STREAM first', async () => {
  const value = 'v'.repeat(2000);
  const wire = await withWire({
    maxFrameSize: 1024,
    // The peer's SETTINGS has to be applied before the block is framed: node's client
    // sends its first request in the first flight too, so a request fired before the
    // setting lands legitimately uses the default 16 KiB frame ceiling.
    run: async (c) => {
      await once(c, 'remoteSettings');
      await get(c, { ':path': '/big', 'x-big': value });
    }
  });
  const heads = wire.filter((w) => w.type === f.HEADERS);
  const conts = wire.filter((w) => w.type === f.CONTINUATION);
  assert.equal(heads.length, 1);
  assert.equal(conts.length, 1);
  assert.notEqual(heads[0].flags & f.F_END_STREAM, 0);
  assert.equal(heads[0].flags & f.F_END_HEADERS, 0);
  assert.notEqual(conts[0].flags & f.F_END_HEADERS, 0);
  assert.ok(heads[0].payload.length <= 1024);
  assert.ok(conts[0].payload.length <= 1024);
  const out = decoded([...heads, ...conts]);
  assert.equal(field(out, ':path'), '/big');
  assert.equal(field(out, 'x-big'), value);
});

test('a repeated frozen headers object replays the very same block bytes', async () => {
  const headers = Object.freeze({ ':path': '/cached', 'x-cache': 'hit' });
  const wire = await withWire({
    count: 4,
    run: async (c) => {
      // The first two encodes move the table (a first sighting, then the insertion)
      // and are not cacheable; from the third on the block is stable and replayed.
      await get(c, headers);
      await get(c, headers);
      await get(c, headers);
      await get(c, headers);
    }
  });
  const blocks = wire.filter((w) => w.type === f.HEADERS).map((w) => w.payload);
  assert.equal(blocks.length, 4);
  assert.notEqual(blocks[0].toString('hex'), blocks[1].toString('hex'));
  assert.equal(blocks[2].toString('hex'), blocks[3].toString('hex'));
  // One decoder over the whole sequence keeps the dynamic table the block refers to.
  assert.equal(field(decoded(wire.filter((w) => w.type === f.HEADERS)), 'x-cache'), 'hit');
});

test('options stay per-call when the same frozen headers object is reused', async () => {
  // OPTIONS does not default END_STREAM, so the wire can show what each call's
  // options did: HEADERS alone, HEADERS with END_STREAM, and a deferred close.
  const headers = Object.freeze({ ':method': 'OPTIONS', ':path': '/per-call' });
  let wanted = 0;
  const wire = await withWire({
    count: 5, // four requests plus the trailer block of the waitForTrailers one
    run: async (c) => {
      const one = c.request(headers);
      one.on('error', () => {});
      one.resume();
      one.end();
      await once(one, 'end');

      const two = c.request(headers, { endStream: true });
      two.on('error', () => {});
      two.resume();
      await once(two, 'end');

      const three = c.request(headers, { waitForTrailers: true });
      three.on('error', () => {});
      three.resume();
      three.on('wantTrailers', () => {
        wanted++;
        three.sendTrailers({ 'x-tail': 'v' });
      });
      three.end();
      await once(three, 'end');

      const four = c.request(headers);
      four.on('error', () => {});
      four.resume();
      four.end();
      await once(four, 'end');
    }
  });
  const first = new Map();
  for (const w of wire) {
    if (w.type === f.HEADERS && !first.has(w.sid)) {
      first.set(w.sid, w);
    }
  }
  assert.equal(first.size, 4);
  assert.equal(first.get(1).flags & f.F_END_STREAM, 0);
  assert.notEqual(first.get(3).flags & f.F_END_STREAM, 0);
  assert.equal(first.get(5).flags & f.F_END_STREAM, 0);
  assert.equal(first.get(7).flags & f.F_END_STREAM, 0);
  assert.deepStrictEqual(wire.filter((w) => w.type === f.DATA).map((w) => w.sid), [1, 7]);
  assert.equal(wanted, 1);
});

test('a per-call AbortSignal is honoured on a memo hit', async () => {
  const headers = Object.freeze({ ':path': '/signal' });
  let abortedCode;
  const wire = await withWire({
    count: 3, // all three HEADERS go out; the signal only destroys the middle stream
    run: async (c) => {
      await get(c, headers);
      const ac = new AbortController();
      const aborted = c.request(headers, { signal: ac.signal });
      aborted.on('error', () => {});
      aborted.resume();
      ac.abort(new Error('stop'));
      // events.once() rejects on 'error', so wait for 'close' by hand here.
      await new Promise((resolve) => aborted.once('close', resolve));
      abortedCode = aborted.rstCode;
      await get(c, headers);
    }
  });
  assert.equal(abortedCode, 8); // CANCEL, derived from this call's signal
  assert.equal(wire.filter((w) => w.type === f.HEADERS).length, 3);
});

test('a frozen object with a mutable value is re-normalized on reuse', async () => {
  // Object.freeze fixes the slot, not the object in it; String() can give a new
  // value on the next request, exactly as node's processHeader does every time.
  let value = 'one';
  const headers = Object.freeze({ ':path': '/mutable', 'x-mutable': { toString: () => value } });
  const wire = await withWire({
    count: 2,
    run: async (c) => {
      await get(c, headers);
      value = 'two';
      await get(c, headers);
    }
  });
  const blocks = wire.filter((w) => w.type === f.HEADERS).map((w) => w.payload);
  assert.equal(blocks.length, 2);
  assert.equal(field(decoded([{ payload: blocks[0] }]), 'x-mutable'), 'one');
  assert.equal(field(decoded([{ payload: blocks[1] }]), 'x-mutable'), 'two');
});

test('frozen arrays of pairs: primitive fields are memoized, nested values are not', async () => {
  const flat = Object.freeze([':path', '/flat', 'x-flat', 'v']);
  let value = 'one';
  const nested = Object.freeze([':path', '/nested', 'x-nested', { toString: () => value }]);
  const wire = await withWire({
    count: 4,
    run: async (c) => {
      const addField = c._addField;
      let calls = 0;
      c._addField = function (...args) {
        calls++;
        return addField.apply(this, args);
      };
      await get(c, flat);
      const first = calls;
      await get(c, flat);
      assert.equal(calls, first); // the second sighting skipped _addField
      c._addField = addField;
      await get(c, nested);
      value = 'two';
      await get(c, nested);
    }
  });
  const blocks = wire.filter((w) => w.type === f.HEADERS).map((w) => w.payload);
  assert.equal(blocks.length, 4);
  // One decoder over the sequence: an indexed field refers to the table built
  // by the earlier blocks, so the blocks cannot be decoded in isolation.
  const dec = new Decoder();
  const out = blocks.map((b) => {
    const fields = [];
    dec.decode(b, 0, b.length, fields);
    return fields;
  });
  assert.equal(field(out[2], 'x-nested'), 'one');
  assert.equal(field(out[3], 'x-nested'), 'two');
});

test('a reused non-frozen headers object sends its mutated field values', async () => {
  const headers = { ':path': '/a', 'x-cache': 'old' };
  const wire = await withWire({
    count: 2,
    run: async (c) => {
      await get(c, headers);
      headers[':path'] = '/b';
      headers['x-cache'] = 'new';
      await get(c, headers);
    }
  });
  const blocks = wire.filter((w) => w.type === f.HEADERS).map((w) => w.payload);
  assert.equal(blocks.length, 2);
  const first = decoded([{ payload: blocks[0] }]);
  const second = decoded([{ payload: blocks[1] }]);
  assert.equal(field(first, ':path'), '/a');
  assert.equal(field(first, 'x-cache'), 'old');
  assert.equal(field(second, ':path'), '/b');
  assert.equal(field(second, 'x-cache'), 'new');
});

test('two requests staged in one turn keep their own blocks', async () => {
  const wire = await withWire({
    count: 2,
    run: async (c) => {
      const one = c.request({ ':path': '/a', 'x-a': '1' });
      const two = c.request({ ':path': '/b', 'x-b': '2' });
      // Both blocks are staged in one turn, so the peer can answer both before the
      // loop reaches the second one. Attach both 'end' listeners in this same turn;
      // awaiting inside the loop lets the second response win the race and hang.
      const ended = [one, two].map((req) => {
        req.on('error', () => {});
        req.resume();
        return once(req, 'end');
      });
      await Promise.all(ended);
    }
  });
  const heads = wire.filter((w) => w.type === f.HEADERS);
  assert.equal(heads.length, 2);
  const first = decoded([heads[0]]);
  const second = decoded([heads[1]]);
  assert.equal(field(first, ':path'), '/a');
  assert.equal(field(first, 'x-a'), '1');
  assert.equal(field(second, ':path'), '/b');
  assert.equal(field(second, 'x-b'), '2');
});

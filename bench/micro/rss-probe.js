'use strict';
// PRELOAD probe for the staging-buffer RSS comparison. Samples the server process
// from load time (before the server script runs) until h2load kills it, and writes
// a JSON summary to RSS_OUT. Samples from the first 2 s are excluded from the
// steady-state average so connection setup does not dominate it.
const fs = require('node:fs');
const t0 = Date.now();
const samples = [];
const timer = setInterval(() => {
  const m = process.memoryUsage();
  samples.push({ t: Date.now() - t0, rss: m.rss, heap: m.heapUsed, ext: m.arrayBuffers });
}, 100);
let done = false;
function report() {
  if (done) {
    return;
  }
  done = true;
  clearInterval(timer);
  const steady = samples.filter((s) => s.t >= 2000);
  const pick = (key) => {
    const v = steady.map((s) => s[key]);
    if (!v.length) {
      return null;
    }
    return { avg: Math.round(v.reduce((a, b) => a + b, 0) / v.length),
      min: Math.min(...v), max: Math.max(...v) };
  };
  fs.writeFileSync(process.env.RSS_OUT, JSON.stringify({
    n: steady.length, rss: pick('rss'), heap: pick('heap'), ext: pick('ext')
  }));
  process.exit(0);
}
process.on('SIGTERM', report);
process.on('SIGINT', report);
process.on('exit', report);

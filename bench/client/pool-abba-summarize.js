'use strict';
// Medians and paired spread for bench/client/pool-abba.sh. AA/BB are assigned by
// position in each round (AA BB BB AA), not by any field in the result line.
const fs = require('node:fs');

const rows = fs.readFileSync(process.argv[2], 'utf8').trim().split('\n')
  .map((l) => JSON.parse(l.replace(/^RESULT /, '')));
const med = (xs) => {
  const s = xs.slice().sort((a, b) => a - b);
  const m = s.length >> 1;
  return s.length % 2 ? s[m] : (s[m - 1] + s[m]) / 2;
};
const mb = (v) => (v / 1048576).toFixed(2);

for (const body of [...new Set(rows.map((r) => r.body))]) {
  const byLabel = { AA: [], BB: [] };
  const inBody = rows.filter((r) => r.body === body);
  inBody.forEach((r, i) => {
    byLabel[i % 4 === 0 || i % 4 === 3 ? 'AA' : 'BB'].push(r);
  });
  const fail = inBody.reduce((s, r) => s + r.fail, 0);
  console.log(`body=${body}B  fail=${fail}`);
  for (const label of ['AA', 'BB']) {
    const rs = byLabel[label];
    const cpu = rs.map((r) => r.cpuPerReq);
    const spread = (Math.max(...cpu) - Math.min(...cpu)) / Math.min(...cpu) * 100;
    console.log(`  ${label} n=${rs.length} cpu=${med(cpu).toFixed(4)}us/req spread=${spread.toFixed(1)}%` +
      ` rss avg=${mb(med(rs.map((r) => r.mem.rssAvg)))} max=${mb(med(rs.map((r) => r.mem.rssMax)))}` +
      ` ext=${mb(med(rs.map((r) => r.mem.extAvg)))} array=${mb(med(rs.map((r) => r.mem.arrayAvg)))}` +
      ` req=${med(rs.map((r) => r.n))}`);
  }
}

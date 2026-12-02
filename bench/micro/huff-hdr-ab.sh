#!/bin/sh
# ABBA of the Huffman decoder under a header-heavy request workload: 12 long
# field lines per request, all Huffman-coded by h2load's encoder. Both arms
# use the same bench/h2load.js copy (pass it in so the pre-change tree parses
# --header the same way).
PRE=${1:?usage: huff-hdr-ab.sh /path/to/pre-change-worktree}
HERE=$(cd "$(dirname "$0")/../.." && pwd)
OUT=/tmp/huff-hdr-results.txt
: > "$OUT"

HDRS=''
for i in 1 2 3 4 5 6 7 8 9 10 11 12; do
  h="x-h$i: abcdefghijklmnopqrstuvwxyz0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ"
  if [ -z "$HDRS" ]; then HDRS=$h; else HDRS="$HDRS|$h"; fi
done

one() { # label tree
  label=$1; tree=$2
  cd "$tree" || exit 1
  line=$(GC=1 node bench/h2load.js --server=h2lean --api=stream \
    --clients=${CLIENTS:-64} --threads=${THREADS:-8} --duration=6 --port=8472 \
    --header="$HDRS" 2>&1)
  cpu=$(printf '%s\n' "$line" | sed -n 's/.*cpuPerReq=\([0-9.]*\)us.*/\1/p')
  rps=$(printf '%s\n' "$line" | sed -n 's/.*h2load:  \([0-9.]*\) req.*/\1/p')
  printf '%s cpu=%s rps=%s\n' "$label" "$cpu" "$rps" >> "$OUT"
}

for r in 1 2 3; do
  one pre "$PRE"
  one table "$HERE"
  one table "$HERE"
  one pre "$PRE"
done
cat "$OUT"

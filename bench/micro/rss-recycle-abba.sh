#!/bin/sh
# Paired ABBA for steady-state RSS, pre-change tree against the current tree.
# 'peak' is the largest 100 ms sample after the first 2 s, not the peak of the
# connection ramp. arrayBuffers is reported because it explains the direction.
#
#   sh bench/micro/rss-recycle-abba.sh /path/to/pre-change-tree
#   ROUNDS=2 DURATION=8 sh bench/micro/rss-recycle-abba.sh /path/to/pre-change-tree
set -u
PRE=${1:?usage: rss-recycle-abba.sh /path/to/pre-change-tree}
HERE=$(cd "$(dirname "$0")/../.." && pwd)
H=$HERE/bench/h2load.js
PROBE=$HERE/bench/micro/rss-probe.js
ROUNDS=${ROUNDS:-2}
DURATION=${DURATION:-8}

one() { # label tree flag
  label=$1 tree=$2 flag=$3
  out="/tmp/rss-${label}.json"
  log="/tmp/rss-${label}.log"
  rm -f "$out"
  (cd "$tree" && RSS_OUT="$out" PRELOAD="$PROBE" node "$H" \
    --server=h2lean --api=stream --clients=64 --threads=8 --duration="$DURATION" \
    $flag > "$log" 2>&1)
  printf '%s ' "$label"
  if [ -f "$out" ]; then
    node -e 'const j=require(process.argv[1]);const mb=v=>(v/1048576).toFixed(2);console.log(`rss avg=${mb(j.rss.avg)} max=${mb(j.rss.max)} ext=${mb(j.ext.avg)} heap=${mb(j.heap.avg)}`)' "$out"
  else
    echo MISSING
  fi
}

for mode in plain uniq; do
  flag=""; if [ "$mode" = uniq ]; then flag=--uniq; fi
  r=1
  while [ "$r" -le "$ROUNDS" ]; do
    one "${mode}-r${r}-AA" "$PRE" "$flag"
    one "${mode}-r${r}-BB" "$HERE" "$flag"
    one "${mode}-r${r}-BB" "$HERE" "$flag"
    one "${mode}-r${r}-AA" "$PRE" "$flag"
    r=$((r + 1))
  done
done

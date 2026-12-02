#!/bin/sh
# Paired ABBA for the single-scratch response-header path: pre-change tree against
# the current tree, one log line per slot so repeated arms cannot overwrite a pair.
# The same h2load case runs in both trees in one session; cpuPerReq is read inside
# each server process. Both --api=stream shapes are measured.
#
#   sh bench/micro/single-scratch-abba.sh /path/to/pre-change-tree
#   ROUNDS=4 DURATION=8 OUT=/tmp/ss.txt sh bench/micro/single-scratch-abba.sh /path/to/pre-change-tree
set -u
PRE=${1:?usage: single-scratch-abba.sh /path/to/pre-change-tree}
HERE=$(cd "$(dirname "$0")/../.." && pwd)
H=$HERE/bench/h2load.js
OUT=${OUT:-/tmp/single-scratch-abba.txt}
ROUNDS=${ROUNDS:-4}
DURATION=${DURATION:-8}
: > "$OUT"

one() { # label tree flag
  label=$1 tree=$2 flag=$3
  log="/tmp/single-scratch-${label}.log"
  (cd "$tree" && GC=1 node "$H" --server=h2lean --api=stream --clients=64 \
    --threads=8 --duration="$DURATION" $flag > "$log" 2>&1)
  printf '%s ' "$label" >> "$OUT"
  grep -o 'cpuPerReq=[0-9.]*us.*gcPct=[0-9.]*%' "$log" | tail -1 >> "$OUT"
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
cat "$OUT"

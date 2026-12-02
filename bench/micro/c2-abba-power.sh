#!/bin/sh
# Higher-power ABBA for the encoder findFull/findName name index (candidate 2).
# Same --uniq workload in both trees, cpuPerReq read inside each server process.
# A native:http2 arm is interleaved as a drift meter; UNIQ is read by
# bench/prof-h2.js as well as bench/h2lean-h2.js.
#
#   sh bench/micro/c2-abba-power.sh /path/to/pre-change-worktree
#   ROUNDS=3 START=4 OUT=/tmp/c2-power-2.txt sh bench/micro/c2-abba-power.sh /path/to/pre-change-worktree
PRE=${1:?usage: c2-abba-power.sh /path/to/pre-change-worktree}
HERE=$(cd "$(dirname "$0")/../.." && pwd)
OUT=${OUT:-/tmp/c2-power.txt}
ROUNDS=${ROUNDS:-6}
START=${START:-1}
DURATION=${DURATION:-12}
PORT=${PORT:-8471}
: > "$OUT"

one() { # label tree kind
  label=$1; tree=$2; kind=$3
  cd "$tree" || exit 1
  line=$(GC=1 node bench/h2load.js --server="$kind" --api=stream \
    --clients=64 --threads=8 --duration="$DURATION" --port="$PORT" --uniq 2>&1)
  cpu=$(printf '%s\n' "$line" | sed -n 's/.*cpuPerReq=\([0-9.]*\)us.*/\1/p')
  rps=$(printf '%s\n' "$line" | sed -n 's/.*h2load:  \([0-9.]*\) req.*/\1/p')
  served=$(printf '%s\n' "$line" | sed -n 's/.*served=\([0-9]*\).*/\1/p')
  failed=$(printf '%s\n' "$line" | sed -n 's/.*failed=\([0-9]*\).*/\1/p')
  printf '%s cpu=%s rps=%s served=%s failed=%s\n' "$label" "$cpu" "$rps" "$served" "$failed" >> "$OUT"
}

r=$START
while [ "$r" -lt $((START + ROUNDS)) ]; do
  one native "$HERE" native
  if [ $((r % 2)) -eq 1 ]; then
    one pre "$PRE" h2lean
    one new "$HERE" h2lean
    one new "$HERE" h2lean
    one pre "$PRE" h2lean
  else
    one new "$HERE" h2lean
    one pre "$PRE" h2lean
    one pre "$PRE" h2lean
    one new "$HERE" h2lean
  fi
  r=$((r + 1))
done
cat "$OUT"

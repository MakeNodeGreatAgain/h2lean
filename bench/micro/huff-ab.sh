#!/bin/sh
# ABBA of the Huffman short-code table: pre-change tree against this tree.
# Both arms are driven by the same bench/h2load.js on the same port, one
# process at a time; cpuPerReq is read inside each server process.
#
#   sh bench/micro/huff-ab.sh /path/to/pre-change-worktree
PRE=${1:?usage: huff-ab.sh /path/to/pre-change-worktree}
HERE=$(cd "$(dirname "$0")/../.." && pwd)
OUT=/tmp/huff-ab-results.txt
: > "$OUT"

one() { # label tree port extra-args...
  label=$1; tree=$2; port=$3; shift 3
  cd "$tree" || exit 1
  line=$(GC=1 node bench/h2load.js --server=h2lean --api=stream \
    --clients=64 --threads=8 --duration=6 --port="$port" "$@" 2>&1)
  cpu=$(printf '%s\n' "$line" | sed -n 's/.*cpuPerReq=\([0-9.]*\)us.*/\1/p')
  rps=$(printf '%s\n' "$line" | sed -n 's/.*h2load:  \([0-9.]*\) req.*/\1/p')
  printf '%s cpu=%s rps=%s\n' "$label" "$cpu" "$rps" >> "$OUT"
}

for r in 1 2 3; do
  one pre "$PRE" 8471
  one table "$HERE" 8471
  one table "$HERE" 8471
  one pre "$PRE" 8471
done
cat "$OUT"

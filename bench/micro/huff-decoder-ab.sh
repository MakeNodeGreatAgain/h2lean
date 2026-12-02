#!/bin/sh
# Paired ABBA of the 8-bit Huffman decode table on a workload that actually
# exercises the decoder. The default workload of h2load sends byte-identical
# request blocks: the session's whole-block cache (lib/session.js, _processBlock)
# skips decoding altogether. Two knobs are needed:
#   --shape=0      disables that cache (server option shapeCache: false)
#   --enc-table=1  caps the client encoder table so repeated field lines are
#                  sent as fresh Huffman literals instead of indexed references
# The `heavy` shape adds six long literal fields (~10 decoder calls/request).
#
#   sh bench/micro/huff-decoder-ab.sh /path/to/pre-change-tree [light|heavy] [rounds] [seconds]
PRE=${1:?usage: huff-decoder-ab.sh /path/to/pre-change-tree [light|heavy] [rounds] [seconds]}
HERE=$(cd "$(dirname "$0")/../.." && pwd)
SHAPE=${2:-heavy}
ROUNDS=${3:-4}
DURATION=${4:-12}
OUT=/tmp/huff-decoder-${SHAPE}.txt
: > "$OUT"

HDRS=''
for i in 1 2 3 4 5 6; do
  h="x-h$i: abcdefghijklmnopqrstuvwxyz0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ"
  if [ -z "$HDRS" ]; then HDRS=$h; else HDRS="$HDRS|$h"; fi
done

one() {
  label=$1; tree=$2
  cd "$tree" || exit 1
  if [ "$SHAPE" = heavy ]; then
    line=$(GC=1 node bench/h2load.js --server=h2lean --api=stream \
      --clients=64 --threads=8 --duration="$DURATION" --port=8477 \
      --shape=0 --enc-table=1 --header="$HDRS" 2>&1)
  else
    line=$(GC=1 node bench/h2load.js --server=h2lean --api=stream \
      --clients=64 --threads=8 --duration="$DURATION" --port=8477 \
      --shape=0 --enc-table=1 2>&1)
  fi
  cpu=$(printf '%s\n' "$line" | sed -n 's/.*cpuPerReq=\([0-9.]*\)us.*/\1/p')
  served=$(printf '%s\n' "$line" | sed -n 's/.*served=\([0-9]*\).*/\1/p')
  failed=$(printf '%s\n' "$line" | sed -n 's/.*failed=\([0-9]*\).*/\1/p')
  if [ -z "$cpu" ]; then
    printf '%s FAILED\n%s\n' "$label" "$line" >> "$OUT.debug"
  fi
  printf '%s cpu=%s served=%s failed=%s\n' "$label" "$cpu" "$served" "$failed" >> "$OUT"
}

for r in $(seq 1 "$ROUNDS"); do
  if [ $((r % 2)) -eq 1 ]; then
    one pre "$PRE"; one table "$HERE"; one table "$HERE"; one pre "$PRE"
  else
    one table "$HERE"; one pre "$PRE"; one pre "$PRE"; one table "$HERE"
  fi
done
cat "$OUT"

#!/bin/sh
# Paired ABBA for the client staging-buffer pool: pre-change tree (AA) against
# the current tree (BB), ROUNDS rounds per body, order AA BB BB AA. The SAME
# harness process (bench/client/run.js) drives both arms; only H2LEAN_INDEX
# changes, so no harness difference can be mistaken for a library difference.
# cpuPerReq is read by run.js; memory is sampled inside that process when
# MEM_SAMPLE=1 (avg/max RSS, external and arrayBuffers over the window).
#
#   sh bench/client/pool-abba.sh /path/to/pre-change-tree
#   ROUNDS=3 DURATION=6 sh bench/client/pool-abba.sh /path/to/pre-change-tree
set -eu
BASE=${1:?usage: pool-abba.sh /path/to/pre-change-tree}
HERE=$(cd "$(dirname "$0")" && pwd)
ROOT=$(cd "$HERE/../.." && pwd)
RUN=$HERE/run.js
RAW=${RAW:-$ROOT/out/client-pool-abba.jsonl}
LOG=${LOG:-$ROOT/out/client-pool-abba.log}
ROUNDS=${ROUNDS:-3}
DURATION=${DURATION:-6}
BODIES=${BODIES:-0,16384}
port=9400
mkdir -p "$(dirname "$RAW")"
: > "$RAW"
for body in $(printf '%s' "$BODIES" | tr ',' ' '); do
  r=1
  while [ "$r" -le "$ROUNDS" ]; do
    for label in AA BB BB AA; do
      if [ "$label" = AA ]; then idx=$BASE/index.js; else idx=$ROOT/index.js; fi
      port=$((port + 1))
      MEM_SAMPLE=1 H2LEAN_INDEX=$idx node "$RUN" --arm="h2lean client" \
        --body=$body --duration=$DURATION --port=$port > "$LOG" 2>&1 || {
          echo "FAILED $label body=$body"; tail -20 "$LOG"; exit 1; }
      node -e 'const fs=require("fs");const ls=fs.readFileSync(process.argv[1],"utf8").split("\n").filter(l=>l.startsWith("RESULT "));if(ls.length===0){console.error("NO RESULT");process.exit(1)}fs.appendFileSync(process.argv[2],ls[ls.length-1]+"\n")' "$LOG" "$RAW"
    done
    echo "body=$body round=$r done"
    r=$((r + 1))
  done
done
node "$HERE/pool-abba-summarize.js" "$RAW"

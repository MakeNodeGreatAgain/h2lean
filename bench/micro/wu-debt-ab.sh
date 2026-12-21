#!/bin/sh
# GC=1 ABBA driver for the isolated per-DATA WU accounting shape.
#   sh bench/micro/wu-debt-ab.sh [streams] [events] [loop]
HERE=$(cd "$(dirname "$0")/../.." && pwd)
S=${1:-32}
E=${2:-2}
L=${3:-4000}
node --expose-gc "$HERE/bench/micro/wu-debt.js" "$S" "$E" "$L"

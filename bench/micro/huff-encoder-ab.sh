#!/bin/sh
# Paired ABBA for the integer Huffman accumulator. The default --uniq value is a
# 1-7 digit counter, too short for the encoder to be visible in cpuPerReq;
# --uniqval=hex32 makes it 32 octets long so every request actually Huffman-codes
# a material string. UNIQVAL is passed as an env var so the pre-change tree needs
# no edit to its harness.
#
#   sh bench/micro/huff-encoder-ab.sh /path/to/pre-change-tree [rounds] [seconds]
PRE=${1:?usage: huff-encoder-ab.sh /path/to/pre-change-tree [rounds] [seconds]}
HERE=$(cd "$(dirname "$0")/../.." && pwd)
ROUNDS=${2:-6}
DURATION=${3:-12}
UNIQVAL=hex32 ROUNDS="$ROUNDS" DURATION="$DURATION" PORT=8475 \
  OUT=/tmp/huff-encoder-power.txt \
  sh "$HERE/bench/micro/c2-abba-power.sh" "$PRE"

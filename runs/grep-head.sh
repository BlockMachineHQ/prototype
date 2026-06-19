#!/usr/bin/env bash
# Head-limited single-pass extraction: both target slots (427307308 ~15G,
# 427307716 ~70G) live in the first ~90G of the log, so don't scan all 291G.
LOG="${1:-/home/sol/bm-pristine.log}"
OUT="${2:-/home/sol/matches2.txt}"
LIMIT="${3:-95G}"
head -c "$LIMIT" "$LOG" \
  | grep -aE 'lib\.rs:304|slot replay panicked|slot replay failed|slot=427307308|slot=427307716|deployWithMaxDataLen' \
  | sed -E "s/\x1b\[[0-9;]*m//g" > "$OUT" 2>&1
echo "DONE2 $(date -u +%FT%TZ) matches=$(wc -l < "$OUT")" >> "$OUT"

#!/usr/bin/env bash
# Single-pass extraction of the rare replay events from a huge log.
LOG="${1:-/home/sol/bm-pristine.log}"
OUT="${2:-/home/sol/matches.txt}"
grep -aE 'lib\.rs:304|slot replay panicked|slot replay failed|slot=427307308|slot=427307716|deployWithMaxDataLen' "$LOG" \
  | sed -E "s/\x1b\[[0-9;]*m//g" > "$OUT" 2>&1
echo "DONE_GREP $(date -u +%FT%TZ) matches=$(wc -l < "$OUT")" >> "$OUT"

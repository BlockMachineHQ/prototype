#!/usr/bin/env bash
# Periodic sampler: append a metrics line every INTERVAL seconds.
set -u
INTERVAL="${1:-120}"
OUT="$HOME/bm-metrics.tsv"
while true; do
  line=$(bash "$HOME/bm-measure.sh")
  printf '%s\n' "$line" | tee -a "$OUT"
  sleep "$INTERVAL"
done

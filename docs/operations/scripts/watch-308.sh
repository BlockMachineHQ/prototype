#!/usr/bin/env bash
# watch-308.sh — watch a (small, vote-suppressed) soak log until replay decides
# slot 427307308 (deploy slot), then write a compact verdict to OUT.
set -uo pipefail
LOG="${1:-/home/sol/bm-soak.log}"
OUT="${2:-/home/sol/soak-308.txt}"
strip() { sed -E "s/\x1b\[[0-9;]*m//g"; }
: > "$OUT"
for i in $(seq 1 240); do      # up to ~40 min @ 10s
  if [ -f "$LOG" ]; then
    if grep -aq "slot=427307308" "$LOG" 2>/dev/null || grep -aq "427307308" "$LOG" 2>/dev/null; then
      {
        echo "=== 427307308 DECIDED $(date -u +%FT%TZ) ==="
        grep -aE "427307308" "$LOG" | strip | head -6
        echo "--- panicked/failed near it ---"
        grep -aiE "panicked|slot replay failed|slot replay panicked" "$LOG" | strip | tail -6
        echo "--- last feed window ---"
        grep -a "replay feed window" "$LOG" | strip | tail -1
        echo "=== DONE_308 ==="
      } > "$OUT" 2>&1
      exit 0
    fi
    # bail early if bm died before reaching it
    if ! pgrep -x bm >/dev/null; then
      echo "BM_DOWN_BEFORE_308 $(date -u +%FT%TZ) last=$(grep -a 'slot replayed' "$LOG" | strip | tail -1)" > "$OUT"
      # only treat as terminal if we got into replay at all and then died
      grep -aq "slot replayed" "$LOG" 2>/dev/null && { echo "=== DONE_308 ===" >> "$OUT"; exit 0; }
    fi
  fi
  sleep 10
done
echo "WATCH_TIMEOUT $(date -u +%FT%TZ)" >> "$OUT"; echo "=== DONE_308 ===" >> "$OUT"

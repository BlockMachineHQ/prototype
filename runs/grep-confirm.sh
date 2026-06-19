#!/usr/bin/env bash
# Positive confirmation over a smaller head window, stripping ANSI FIRST so
# field patterns like "slot=NNN" match (tracing injects ANSI between key, =,
# value in the raw log — that's why a raw grep for "slot=..." finds nothing).
LOG="${1:-/home/sol/bm-pristine.log}"
OUT="${2:-/home/sol/confirm.txt}"
LIMIT="${3:-30G}"
TMP=$(mktemp)
head -c "$LIMIT" "$LOG" | sed -E "s/\x1b\[[0-9;]*m//g" > "$TMP" 2>/dev/null
{
  echo "=== confirm over first $LIMIT, ANSI-stripped ==="
  echo "slot_replayed_count=$(grep -ac 'slot replayed' "$TMP")"
  echo "panicked_count=$(grep -ac 'panicked' "$TMP")"
  echo "replay_failed_count=$(grep -ac 'slot replay failed' "$TMP")"
  echo "replay_panicked_count=$(grep -ac 'slot replay panicked' "$TMP")"
  echo "--- 427307308 (deploy slot) lines ---"
  grep -aE 'slot=427307308|slot replayed slot=427307308' "$TMP" | head -4
  echo "--- 427307716 (prev ALT skip) lines ---"
  grep -aE 'slot=427307716' "$TMP" | head -4
  echo "--- first slot replayed ---"
  grep -a 'slot replayed' "$TMP" | head -1
  echo "--- last slot replayed in window ---"
  grep -a 'slot replayed' "$TMP" | tail -1
  echo "--- last feed window (has slots_skipped=) ---"
  grep -a 'replay feed window' "$TMP" | tail -1
  echo "=== DONE_CONFIRM ==="
} > "$OUT" 2>&1
rm -f "$TMP"

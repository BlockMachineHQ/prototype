#!/usr/bin/env bash
# check-replay.sh — grep the (large) run log once into a compact summary so a
# slow grep can't trip the SSH idle-reset. Run detached, then cat the OUT file.
set -uo pipefail
LOG="${1:-/home/sol/bm-pristine.log}"
OUT="${2:-/home/sol/check.txt}"
strip() { sed -E "s/\x1b\[[0-9;]*m//g"; }
{
  echo "=== generated $(date -u +%FT%TZ) for $LOG ==="
  echo "log_size=$(du -h "$LOG" 2>/dev/null | cut -f1)"
  echo "bm_alive=$(pgrep -x bm >/dev/null && echo YES || echo NO)"
  echo "--- phase/freeze markers ---"
  grep -aE "phase [0-9]:|TVU shred ingest running|PRISTINE_DONE|FREEZE_|PRISTINE_COPY_FAILED" "$LOG" | strip | tail -12
  echo "--- deploy panic count (lib.rs:304) ---"
  grep -ac "panicked at.*lib.rs:304" "$LOG"
  echo "--- any 427307308 lines ---"
  grep -aE "427307308" "$LOG" | grep -aiE "replay|panic|skip|deploy" | strip | head -5
  echo "--- skip lines (deploy/ALT/etc) ---"
  grep -aE "slot replay panicked|slot replay failed|skipping .replay state diverges" "$LOG" | strip | head -20
  echo "--- latest replay feed window ---"
  grep -a "replay feed window" "$LOG" | strip | tail -2
  echo "--- latest slot replayed ---"
  grep -a "slot replayed" "$LOG" | strip | tail -2
  echo "=== done ==="
} > "$OUT" 2>&1

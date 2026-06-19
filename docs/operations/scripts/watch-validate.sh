#!/usr/bin/env bash
# watch-validate.sh — monitor a replay validation run and write a compact verdict.
# Terminal conditions:
#   SUCCESS  — replay passed 427307716 (both prior skip slots cleared)
#   WEDGE    — assign_program spam recurred / log ballooning (auto-kills bm)
#   SKIP     — a slot was skipped/panicked (reports which)
#   BM_DOWN  — process exited
set -uo pipefail
LOG="${1:-/home/sol/bm-soak.log}"
OUT="${2:-/home/sol/validate.txt}"
strip() { sed -E "s/\x1b\[[0-9;]*m//g"; }
: > "$OUT"
for i in $(seq 1 360); do        # up to ~3 h @ 30s
  [ -f "$LOG" ] || { sleep 30; continue; }
  SZ=$(stat -c %s "$LOG" 2>/dev/null || echo 0)
  ASSIGN=$(grep -ac "assign_program() failed" "$LOG" 2>/dev/null || echo 0)
  LAST=$(grep -a "slot replayed" "$LOG" 2>/dev/null | tail -1 | strip | grep -aoE "slot=[0-9]+" | head -1)
  SKIPS=$(grep -aiE "slot replay failed|slot replay panicked" "$LOG" 2>/dev/null | strip | tail -3)

  # WEDGE: the assign_program infinite loop recurred.
  if [ "${ASSIGN:-0}" -gt 20000 ] || [ "${SZ:-0}" -gt 5000000000 ]; then
    pkill -9 -x bm 2>/dev/null
    { echo "=== WEDGE $(date -u +%FT%TZ) ==="; echo "assign_program_count=$ASSIGN log_bytes=$SZ last=$LAST";
      grep -a "assign_program() failed" "$LOG" | head -1 | strip | cut -c1-200; echo "=== DONE_VALIDATE ==="; } > "$OUT"
    exit 0
  fi
  # SUCCESS: passed both prior skip slots.
  if grep -aq "slot replayed slot=427307716" "$LOG" 2>/dev/null; then
    { echo "=== SUCCESS $(date -u +%FT%TZ) — replayed past 427307716 ==="
      echo "assign_program_count=$ASSIGN last=$LAST"
      echo "--- 213/308/716 ---"; grep -aE "slot replayed slot=42730721[0-9]|slot replayed slot=427307308|slot replayed slot=427307716" "$LOG" | strip | head -8
      echo "--- any skips so far ---"; [ -n "$SKIPS" ] && echo "$SKIPS" || echo "NONE"
      echo "--- last feed window ---"; grep -a "replay feed window" "$LOG" | strip | tail -1
      echo "=== DONE_VALIDATE ==="; } > "$OUT"
    exit 0
  fi
  # heartbeat to OUT so a poller can read progress without grepping the log
  echo "[$i] $(date -u +%FT%TZ) last=$LAST assign=$ASSIGN sz=$SZ skips=[$(echo "$SKIPS" | tr '\n' ';')]" >> "$OUT"
  pgrep -x bm >/dev/null || { { echo "=== BM_DOWN $(date -u +%FT%TZ) last=$LAST ==="; echo "=== DONE_VALIDATE ==="; } >> "$OUT"; exit 0; }
  sleep 30
done
echo "=== VALIDATE_TIMEOUT ===" >> "$OUT"; echo "=== DONE_VALIDATE ===" >> "$OUT"

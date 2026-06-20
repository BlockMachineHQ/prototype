#!/usr/bin/env bash
# watch-validate.sh — monitor a bank-hash validation run and report match-rate.
#
# The signal is the bm_replay feed-window `bankhash_*` counters, NOT a slot
# target: db.pristine starts mid-epoch (~427433169), so the old
# "reach 427307716" success condition was UNREACHABLE (replay only moves
# forward). This writes a compact rolling heartbeat to OUT plus guards.
#
# Terminal conditions:
#   WEDGE   — assign_program spam / log ballooning (auto-kills bm)
#   BM_DOWN — process exited
#   (no auto-SUCCESS: hashes match only once the fidelity gaps are closed)
set -uo pipefail
LOG="${1:-/home/sol/bm-validate.log}"
OUT="${2:-/home/sol/validate.txt}"
strip(){ sed -E "s/\x1b\[[0-9;]*m//g"; }
: > "$OUT"
for i in $(seq 1 720); do          # up to ~6h @ 30s
  [ -f "$LOG" ] || { sleep 30; continue; }
  SZ=$(stat -c %s "$LOG" 2>/dev/null || echo 0)
  ASSIGN=$(grep -ac "assign_program() failed" "$LOG" 2>/dev/null || echo 0)
  WIN=$(grep -a "replay feed window" "$LOG" 2>/dev/null | tail -1 | strip)

  # WEDGE guard — the assign_program infinite loop / runaway log.
  if [ "${ASSIGN:-0}" -gt 20000 ] || [ "${SZ:-0}" -gt 5000000000 ]; then
    pkill -9 -x bm 2>/dev/null
    { echo "=== WEDGE $(date -u +%FT%TZ) ==="; echo "assign=$ASSIGN log_bytes=$SZ"; echo "$WIN";
      echo "=== DONE_VALIDATE ==="; } > "$OUT"
    exit 0
  fi

  CUR=$(echo "$WIN" | grep -aoE "current_slot=[0-9]+")
  MAT=$(echo "$WIN" | grep -aoE "bankhash_matched=[0-9]+"    | grep -aoE "[0-9]+")
  MIS=$(echo "$WIN" | grep -aoE "bankhash_mismatched=[0-9]+" | grep -aoE "[0-9]+")
  REPL=$(grep -ac "slot replayed" "$LOG" 2>/dev/null || echo 0)
  SKIP=$(grep -aciE "slot replay failed|slot replay panicked" "$LOG" 2>/dev/null || echo 0)

  # SUCCESS: bank hashes now reconcile against cluster votes. 10 matches rules
  # out a coincidental single-slot match — a correct delta matches ~every slot.
  if [ "${MAT:-0}" -ge 10 ]; then
    { echo "=== SUCCESS $(date -u +%FT%TZ) — bank-hash matches cluster ==="
      echo "$CUR matched=$MAT mismatched=${MIS:-?} replayed=$REPL skipped=$SKIP"
      grep -a "bank-hash MATCH (first)" "$LOG" | head -1 | strip
      echo "=== DONE_VALIDATE ==="; } > "$OUT"
    exit 0
  fi

  echo "[$i] $(date -u +%FT%TZ) $CUR replayed=$REPL skipped=$SKIP bankhash matched=${MAT:-?} mismatched=${MIS:-?}" >> "$OUT"

  pgrep -x bm >/dev/null || { { echo "=== BM_DOWN $(date -u +%FT%TZ) $CUR replayed=$REPL skipped=$SKIP ===";
    echo "=== DONE_VALIDATE ==="; } >> "$OUT"; exit 0; }
  sleep 30
done
echo "=== VALIDATE_HEARTBEAT_END ===" >> "$OUT"; echo "=== DONE_VALIDATE ===" >> "$OUT"

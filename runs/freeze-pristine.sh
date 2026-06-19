#!/usr/bin/env bash
# freeze-pristine.sh — attach to an ALREADY-RUNNING bm (in tmux session bm-run),
# wait until it finishes unpacking and reaches phase 5, then C-c it before
# replay advances the store and copy the near-pristine store to db.pristine.
# Use when bm is already unpacking and you want a reusable reset point.
set -uo pipefail
LEDGER=/home/sol/.blockmachine/ledger
LOG="${1:-/home/sol/bm-pristine.log}"

for i in $(seq 1 420); do            # up to 70 min
  grep -q "TVU shred ingest running" "$LOG" 2>/dev/null && { echo "FREEZE_PHASE5 $(date -u +%FT%TZ)" >> "$LOG"; break; }
  pgrep -x bm >/dev/null || { echo "FREEZE_BM_GONE $(date -u +%FT%TZ)" >> "$LOG"; exit 1; }
  sleep 10
done

sleep 3                              # let phase 5 settle; repair hasn't bootstrapped yet
tmux send-keys -t bm-run C-c
for i in $(seq 1 40); do pgrep -x bm >/dev/null || break; sleep 2; done
pkill -x bm 2>/dev/null
sleep 2

rm -rf "$LEDGER/extracted/db.pristine"
echo "FREEZE_COPYING $(date -u +%FT%TZ)" >> "$LOG"
cp -r "$LEDGER/extracted/db" "$LEDGER/extracted/db.pristine" \
  && echo "PRISTINE_DONE $(date -u +%FT%TZ) size=$(du -sh $LEDGER/extracted/db.pristine | cut -f1)" >> "$LOG" \
  || echo "PRISTINE_COPY_FAILED $(date -u +%FT%TZ)" >> "$LOG"

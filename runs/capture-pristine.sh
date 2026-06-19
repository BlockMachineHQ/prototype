#!/usr/bin/env bash
# capture-pristine.sh — unpack a fresh store from the local archive, freeze it
# near-pristine (snapshot slot, before replay advances it), and copy it to
# extracted/db.pristine so later test runs can reset to a deterministic point
# without a 20-min re-unpack.
#
# Run detached:  tmux new-session -d -s pristine 'bash /home/sol/capture-pristine.sh'
# Done marker:   grep PRISTINE_DONE /home/sol/bm-pristine.log
set -uo pipefail

LEDGER=/home/sol/.blockmachine/ledger
LOG=/home/sol/bm-pristine.log
GOSSIP_HOST=152.53.86.48:8001

cd /home/sol/prototype || exit 1
: > "$LOG"
echo "PRISTINE_START $(date -u +%FT%TZ)" >> "$LOG"

tmux kill-session -t bm-run 2>/dev/null
pkill -x bm 2>/dev/null
sleep 2
rm -rf "$LEDGER/extracted/db" "$LEDGER/extracted/db.pristine"

tmux new-session -d -s bm-run -c /home/sol/prototype \
  "env GOSSIP_HOST=$GOSSIP_HOST RUST_LOG=info ./target/release/bm 2>&1 | tee -a $LOG"

# Give bm time to actually exec before the liveness check below — otherwise the
# first pgrep races process startup and falsely reports a death.
for i in $(seq 1 15); do pgrep -x bm >/dev/null && break; sleep 1; done

# Wait up to 60 min for unpack to finish and phase 5 to come up.
for i in $(seq 1 360); do
  grep -q "TVU shred ingest running" "$LOG" 2>/dev/null && { echo "PHASE5_SEEN $(date -u +%FT%TZ)" >> "$LOG"; break; }
  pgrep -x bm >/dev/null || { echo "BM_DIED_DURING_UNPACK $(date -u +%FT%TZ)" >> "$LOG"; exit 1; }
  sleep 10
done

# Freeze immediately — before repair bootstraps and replay advances the store.
sleep 3
tmux send-keys -t bm-run C-c
for i in $(seq 1 40); do pgrep -x bm >/dev/null || break; sleep 2; done
pkill -x bm 2>/dev/null
sleep 2

echo "COPYING $(date -u +%FT%TZ)" >> "$LOG"
cp -r "$LEDGER/extracted/db" "$LEDGER/extracted/db.pristine" \
  && echo "PRISTINE_DONE $(date -u +%FT%TZ) size=$(du -sh $LEDGER/extracted/db.pristine | cut -f1)" >> "$LOG" \
  || echo "PRISTINE_COPY_FAILED $(date -u +%FT%TZ)" >> "$LOG"

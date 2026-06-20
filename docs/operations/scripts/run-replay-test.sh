#!/usr/bin/env bash
# run-replay-test.sh — reset the store to the captured pristine copy and run a
# deterministic replay test, so each run re-hits the same historical slots
# (notably the deploy at 427307308) from the same starting state.
#
# Usage:   bash /home/sol/run-replay-test.sh <log-name>
# Example: bash /home/sol/run-replay-test.sh bm-deploytest
set -uo pipefail

LEDGER=/home/sol/.blockmachine/ledger
NAME="${1:-bm-test}"
LOG="/home/sol/${NAME}.log"
# Quiet the very chatty vote-program replay artifacts ("dropped vote ... failed
# to match hash") — expected noise for a no-consensus replay, ~90% of log volume.
GOSSIP_HOST=152.53.86.48:8001
RUST_LOG="info,solana_metrics=warn,solana_gossip::cluster_info=warn,solana_vote_program=error"

cd /home/sol/prototype || exit 1

if [ ! -d "$LEDGER/extracted/db.pristine" ]; then
  echo "NO_PRISTINE — run capture-pristine.sh first" ; exit 1
fi

tmux kill-session -t bm-run 2>/dev/null
pkill -9 -x bm 2>/dev/null
sleep 2

# Rebuild at HEAD so the test runs the latest pushed fixes.
git fetch origin 2>&1 | tail -1
git reset --hard origin/bankhash-retrofit 2>&1 | tail -1
cargo build -p bm --release 2>&1 | tail -3

rm -rf "$LEDGER/extracted/db"
cp -r "$LEDGER/extracted/db.pristine" "$LEDGER/extracted/db"

: > "$LOG"
echo "TEST_START $(date -u +%FT%TZ) log=$LOG" >> "$LOG"
tmux new-session -d -s bm-run -c /home/sol/prototype \
  "env GOSSIP_HOST=$GOSSIP_HOST RUST_LOG=$RUST_LOG ./target/release/bm 2>&1 | tee -a $LOG"
echo "launched bm-run -> $LOG"

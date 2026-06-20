#!/usr/bin/env bash
# fresh-run.sh — RUN ON THE HOST. True from-scratch run.
#
# Wipes the ENTIRE ~/.blockmachine (snapshots + ledger + shreds + store), rebuilds
# at origin, and cold-starts bm so Phase 1 falls through to gossip → discover →
# download → unpack → replay. This FORCES a full re-download (~109 GB, ~20-30 min
# before replay begins) — that is the point of a fresh run.
#
# Run sync-check.sh on the LOCAL machine FIRST; this script does not (it can't see
# local). It does reset the host repo to origin so the build matches what's pushed.
#
#   tmux new-session -d -s bm-run 'bash /home/sol/fresh-run.sh [branch]'
set -uo pipefail
BM=/home/sol/.blockmachine
LOG=/home/sol/bm-fresh.log
GOSSIP_HOST=152.53.86.48:8001
BRANCH="${1:-bankhash-retrofit}"

cd /home/sol/prototype || exit 1

# stop anything left over (one bm at a time — rocksdb LOCK + TVU sockets)
tmux kill-session -t bm-run 2>/dev/null
pkill -9 -x bm 2>/dev/null
sleep 2

# host repo -> origin so the binary matches what's pushed (sync-check covers local)
git fetch origin 2>&1 | tail -1
git reset --hard "origin/$BRANCH" 2>&1 | tail -1
cargo build -p bm --release 2>&1 | tail -3

# FULL wipe — snapshots/archives included, so Phase 1 re-downloads from scratch.
rm -rf "$BM"

: > "$LOG"
echo "FRESH_START $(date -u +%FT%TZ) branch=$BRANCH" >> "$LOG"
tmux new-session -d -s bm-run -c /home/sol/prototype \
  "env GOSSIP_HOST=$GOSSIP_HOST RUST_LOG=info,solana_metrics=warn,solana_gossip::cluster_info=warn,solana_vote_program=error ./target/release/bm 2>&1 | tee -a $LOG"
echo "FRESH launched -> $LOG (re-downloading ~109 GB; expect ~20-30 min before replay)"

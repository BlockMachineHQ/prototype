#!/usr/bin/env bash
# clean-soak.sh — free disk, rebuild at HEAD, and run a fresh DETERMINISTIC
# replay soak from the snapshot slot (427307197) with the log-hygiene binary
# (vote spam already suppressed in-binary, so the log stays small).
#
#   tmux new-session -d -s soak 'bash /home/sol/clean-soak.sh'
set -uo pipefail
LEDGER=/home/sol/.blockmachine/ledger
LOG=/home/sol/bm-soak.log
GOSSIP_HOST=152.53.86.48:8001

cd /home/sol/prototype || exit 1

# stop anything left over
tmux kill-session -t bm-run 2>/dev/null
pkill -x bm 2>/dev/null
pkill -f grep-head.sh 2>/dev/null
pkill -f "head -c" 2>/dev/null
sleep 2

# free disk: the 291G info-log run and the dirty freeze copy are no longer useful
rm -f /home/sol/bm-pristine.log /home/sol/bm-bench-run.log
rm -rf "$LEDGER/extracted/db.pristine"
rm -rf "$LEDGER/extracted/db"

# build at HEAD (picks up the log-hygiene + deploy-slot fixes)
git fetch origin 2>&1 | tail -1
git reset --hard origin/spike-shred-recv 2>&1 | tail -1
cargo build -p bm --release 2>&1 | tail -3

: > "$LOG"
echo "SOAK_START $(date -u +%FT%TZ)" >> "$LOG"
tmux new-session -d -s bm-run -c /home/sol/prototype \
  "env GOSSIP_HOST=$GOSSIP_HOST RUST_LOG=info ./target/release/bm 2>&1 | tee -a $LOG"
echo "SOAK launched -> $LOG"

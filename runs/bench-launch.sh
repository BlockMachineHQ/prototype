#!/usr/bin/env bash
# Launch the bm benchmark: resource sampler + bm (fresh ingest -> TVU boot).
set -e
cd /home/sol/prototype
tmux kill-session -t bm-bench 2>/dev/null || true
tmux kill-session -t bm-run   2>/dev/null || true
rm -f /home/sol/bm-bench-run.log /home/sol/bm-bench-metrics.csv

# Sampler first so it captures the RSS ramp from process start.
tmux new-session -d -s bm-bench \
  "python3 /home/sol/bm-sampler.py 3 /home/sol/bm-bench-run.log /home/sol/bm-bench-metrics.csv vda"

# bm with a real gossip-host so it boots through phase 5 after the unpack.
tmux new-session -d -s bm-run -c /home/sol/prototype \
  "env GOSSIP_HOST=152.53.86.48:8001 RUST_LOG=info ./target/release/bm 2>&1 | tee /home/sol/bm-bench-run.log"

sleep 6
tmux list-sessions
echo "--- bm proc ---"; pgrep -a bm || echo "bm not up yet"

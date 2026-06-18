#!/usr/bin/env bash
# Rich one-shot status dump for a running `bm`. Parses the bm log for per-stage
# pipeline windows + process/store/shred-disk state. Read-only.
# Usage: bm-status.sh [bm_log] [csv] [shreds_dir] [store_dir]
set -u
LOG="${1:-/home/sol/bm-bench-run.log}"
CSV="${2:-/home/sol/bm-bench-metrics.csv}"
SHREDS="${3:-$HOME/.blockmachine/ledger/shreds}"
STORE="${4:-$HOME/.blockmachine/ledger/extracted}"
strip() { sed -E 's/\x1b\[[0-9;]*m//g'; }
last() { grep -aF "$1" "$LOG" 2>/dev/null | grep -av solana_metrics | tail -1 | strip | cut -c25-200; }

echo "===== bm status @ $(date '+%Y-%m-%d %H:%M:%S %Z') ====="

pid=$(pgrep -x bm | head -1)
if [ -n "${pid:-}" ]; then
  echo "-- process --"
  ps -o pid,%cpu,%mem,rss,etime -p "$pid" | tail -1 | awk '{printf "pid=%s cpu=%s%% mem=%s%% rss=%.1fGB etime=%s\n",$1,$2,$3,$4/1048576,$5}'
else
  echo "-- process -- bm NOT RUNNING"
  grep -aE 'Error:|panicked|shutting down' "$LOG" 2>/dev/null | strip | tail -3
fi

echo "-- phase --"
grep -aE 'phase [0-9A-C]|extract done|merge done|snapshot store ready|TVU shred ingest running' "$LOG" 2>/dev/null | grep -av solana_metrics | tail -1 | strip | cut -c1-130

echo "-- store / schedule --"
grep -aE 'snapshot store ready|SlotPubkeys map ready|leader schedule built|replay driver ready' "$LOG" 2>/dev/null | strip | cut -c25-200 | tail -4

echo "-- pipeline stage windows (latest of each) --"
for k in "shred prefilter window" "shred sigverify window" "shred disk window" "repair window" "replay feed window"; do
  l=$(last "$k"); [ -n "$l" ] && echo "  $l"
done

echo "-- errors / forks (tail) --"
grep -aE 'Error:|panicked|fork detected|FlushFailed|stall' "$LOG" 2>/dev/null | strip | cut -c25-200 | tail -4

if [ -d "$SHREDS" ]; then
  echo "-- shred disk --"
  echo "  du=$(du -sh "$SHREDS" 2>/dev/null | cut -f1)  segments=$(ls "$SHREDS"/segments 2>/dev/null | wc -l | tr -d ' ')"
fi

echo "-- store disk --  du=$(du -sh "$STORE" 2>/dev/null | cut -f1)"

if [ -f "$CSV" ]; then
  echo "-- sampler (last + peaks) --"
  tail -1 "$CSV"
  awk -F, 'NR>1{if($4>rss)rss=$4; if($5>cpu)cpu=$5; if($7>io)io=$7; if($9>w)w=$9; if($8>rd)rd=$8} END{printf "  peak: rss=%dMB proc_cpu=%d%% iowait=%.1f%% diskW=%.0fMB/s diskR=%.0fMB/s\n",rss,cpu,io,w,rd}' "$CSV"
fi
echo "================================================"

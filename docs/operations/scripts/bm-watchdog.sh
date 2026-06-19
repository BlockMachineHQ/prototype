#!/usr/bin/env bash
# Overnight watchdog: poll the remote bm run; exit (re-invoking the agent) if the
# process dies (exit 2) or replay stops progressing for ~9 min (exit 3).
#
# Progress is tracked by the count of "slot replayed" log lines — a plain integer
# (grep -c) with no ANSI/glob pitfalls, unlike scraping current_slot out of the
# colorized log. Fresh short SSH per iteration so an idle middlebox can't kill a
# long session.
SSH="ssh -o ClearAllForwardings=yes -o ConnectTimeout=15"
CHECK='bash -lc "if pgrep -x bm >/dev/null; then grep -ac \"slot replayed\" /home/sol/bm-bench-run.log; else echo DEAD; fi"'
last=-1; same=0
for i in $(seq 1 80); do
  out=$($SSH snapshot "$CHECK" 2>/dev/null | tr -dc 'A-Za-z0-9')
  ts=$(date '+%H:%M:%S')
  if [ "$out" = "DEAD" ]; then
    sleep 10
    out=$($SSH snapshot "$CHECK" 2>/dev/null | tr -dc 'A-Za-z0-9')
    [ "$out" = "DEAD" ] && { echo "[$ts] iter$i: bm PROCESS DEAD"; exit 2; }
  fi
  # Non-numeric (ssh blip / empty) → skip without alarming.
  case "$out" in ''|*[!0-9]*) echo "[$ts] iter$i: transient ($out), skipping"; sleep 175; continue;; esac
  if [ "$out" = "$last" ]; then same=$((same+1)); else same=0; fi
  echo "[$ts] iter$i: slots_replayed_total=$out (unchanged_streak=$same)"
  if [ "$same" -ge 3 ]; then echo "[$ts] iter$i: REPLAY NOT PROGRESSING (stuck at $out)"; exit 3; fi
  last="$out"
  sleep 180
done
echo "watchdog: 80 iterations done (~4h), run kept progressing"

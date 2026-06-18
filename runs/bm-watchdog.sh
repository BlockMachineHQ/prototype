#!/usr/bin/env bash
# Overnight watchdog: poll the remote bm run; exit (re-invoking the agent) if the
# process dies or replay stalls (current_slot unchanged for 3 checks ~ 9 min).
# Fresh short SSH each iteration so the idle middlebox can't kill a long session.
SSH="ssh -o ClearAllForwardings=yes -o ConnectTimeout=15"
# DEAD is emitted ONLY when pgrep fails (process gone). If bm is alive but the
# slot grep finds nothing, output is empty (handled as a transient blip), never
# as death — otherwise a momentary empty grep reads as a crash.
CHECK='bash -lc "if pgrep -x bm >/dev/null; then grep -a \"replay feed window\" /home/sol/bm-bench-run.log | tail -1 | grep -oE current_slot=[0-9]+; else echo DEAD; fi"'
last=""; same=0
for i in $(seq 1 80); do
  out=$($SSH snapshot "$CHECK" 2>/dev/null)
  ts=$(date '+%H:%M:%S')
  if echo "$out" | grep -q DEAD || [ -z "$out" ]; then
    sleep 10
    out=$($SSH snapshot "$CHECK" 2>/dev/null)
    if echo "$out" | grep -q DEAD; then echo "[$ts] iter$i: bm PROCESS DEAD"; exit 2; fi
    if [ -z "$out" ]; then echo "[$ts] iter$i: ssh blip, skipping"; sleep 170; continue; fi
  fi
  cur=$(echo "$out" | grep -oE '[0-9]+')
  if [ "$cur" = "$last" ]; then same=$((same+1)); else same=0; fi
  echo "[$ts] iter$i: current_slot=$cur (unchanged_streak=$same)"
  if [ "$same" -ge 3 ]; then echo "[$ts] iter$i: REPLAY STALLED at $cur"; exit 3; fi
  last="$cur"
  sleep 180
done
echo "watchdog: 80 iterations done (~4h), run stayed healthy"

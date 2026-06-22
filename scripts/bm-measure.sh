#!/usr/bin/env bash
# One-shot metrics snapshot of a running bm soak. Emits a single compact line.
set -u
L="$HOME/bm-run.log"
RPC="https://api.mainnet-beta.solana.com"
strip() { sed 's/\x1b\[[0-9;]*m//g'; }
last_num() { grep -aoE "$1=[0-9]+" | tail -1 | cut -d= -f2; }

ts=$(date +%H:%M:%S)

# coarse phase (these message strings carry no inline ANSI, so raw grep -q works)
phase="discover/spool"
grep -qa ' progress ' "$L" 2>/dev/null && phase="download"
grep -qa 'snapshot pair ready' "$L" 2>/dev/null && phase="unpack"
grep -qa 'snapshot store ready' "$L" 2>/dev/null && phase="init-replay"
grep -qa 'handing the warm spool' "$L" 2>/dev/null && phase="handoff"
grep -qa 'replay feed window' "$L" 2>/dev/null && phase="replay"

# live cluster tip (slot) from public RPC
tip=$(curl -s -m 8 "$RPC" -X POST -H 'content-type: application/json' \
  -d '{"jsonrpc":"2.0","id":1,"method":"getSlot"}' 2>/dev/null \
  | grep -oE '"result":[0-9]+' | cut -d: -f2)
tip=${tip:--}

# download pct: strip ANSI first (raw log wraps kind="full" in escape codes)
dl=$(grep -a ' progress ' "$L" 2>/dev/null | strip | grep 'kind="full"' | tail -1 | grep -oE '[0-9]+\.[0-9]+%' | tail -1); dl=${dl:--}
bank=$(grep -a 'snapshot store ready' "$L" 2>/dev/null | tail -1 | strip | last_num bank_slot); bank=${bank:--}
seed=$(grep -a 'spool seed harvested' "$L" 2>/dev/null | tail -1 | strip | last_num seeded_slots); seed=${seed:--}

# latest replay feed window summary
RF=$(grep -a 'replay feed window' "$L" 2>/dev/null | tail -1 | strip)
cur=$(printf '%s' "$RF" | last_num current_slot); cur=${cur:--}
repiv=$(printf '%s' "$RF" | last_num slots_replayed); repiv=${repiv:--}
txiv=$(printf '%s' "$RF" | last_num transactions_replayed); txiv=${txiv:--}
buf=$(printf '%s' "$RF" | last_num buffered_slots); buf=${buf:--}
ok=$(printf '%s' "$RF" | last_num bankhash_matched); ok=${ok:--}
bad=$(printf '%s' "$RF" | last_num bankhash_mismatched); bad=${bad:--}
clu=$(printf '%s' "$RF" | last_num bankhash_cluster_only); clu=${clu:--}

# derived: lag (slots + seconds), replay rate (slots/s over the 10s window), catch-up ETA
lag="-"; lags="-"; rate="-"; eta="-"
if [[ "$tip" =~ ^[0-9]+$ && "$cur" =~ ^[0-9]+$ ]]; then
  lag=$((tip - cur))
  lags=$(awk "BEGIN{printf \"%.0f\", $lag*0.4}")
fi
if [[ "$repiv" =~ ^[0-9]+$ ]]; then
  rate=$(awk "BEGIN{printf \"%.2f\", $repiv/10.0}")
  if [[ "$lag" != "-" ]]; then
    eta=$(awk "BEGIN{net=$repiv/10.0-2.5; if(net<=0){print \"stalled\"} else {printf \"%.0fs\", $lag/net}}")
  fi
fi

shmb=$(du -sm "$HOME/.blockmachine/ledger/shreds" 2>/dev/null | cut -f1); shmb=${shmb:--}

printf '[%s] phase=%s tip=%s dl=%s bank=%s seed=%s cur=%s lag=%s(%ss) rate=%s sl/s eta=%s tx/iv=%s buf=%s bh_ok=%s bh_bad=%s clu=%s shredsMB=%s\n' \
  "$ts" "$phase" "$tip" "$dl" "$bank" "$seed" "$cur" "$lag" "$lags" "$rate" "$eta" "$txiv" "$buf" "$ok" "$bad" "$clu" "$shmb"
